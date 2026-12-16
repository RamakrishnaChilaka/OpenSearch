/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.storage.indexinput;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.RandomAccessInput;
import org.apache.lucene.util.Version;
import org.apache.lucene.util.WeakIdentityMap;
import org.opensearch.common.Nullable;
import org.opensearch.common.util.io.IOUtils;
import org.opensearch.index.snapshots.blobstore.BlobStoreIndexShardSnapshot;
import org.opensearch.index.store.RemoteSegmentStoreDirectory;
import org.opensearch.index.store.StoreFileMetadata;
import org.opensearch.index.store.remote.file.AbstractBlockIndexInput;
import org.opensearch.index.store.remote.filecache.CachedFullFileIndexInput;
import org.opensearch.index.store.remote.filecache.CachedIndexInput;
import org.opensearch.index.store.remote.filecache.FileCache;
import org.opensearch.index.store.remote.utils.TransferManager;
import org.opensearch.storage.prefetch.TieredStoragePrefetchSettings;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;

/**
 * IndexInput that provides a hook for switching from full file based local index input to block based remote index input
 * Depending upon the constructor param we either initialize the local or remote based index input and make the underlying index input point to it
 *
 * FileCache Interactions with Switchable Index Input:
 * In Directory itself we create a switchable entry when we are writing to the directory
 * E.g, if filename is _0.cfs, after we have written the file locally, we add an entry _0.cfs_switchable which points to the SwitchableIndexInput we create
 * If Switchable Index Input hasn't switched we add one more entry _0.cfs pointing to the full file
 * If Switchable Index Input has switched we add block entries such as _0.cfs_block_0 pointing to the block files
 * Note that the Directory is only concerned about the switchable entry in FileCache while the SwitchableIndexInput handles the full file and block file entries
 *
 * Direct clones and slices of the cached root own the switchable FileCache reference. Callers must close them explicitly
 * or wrap them in {@link SwitchableIndexInputWrapper}, which registers their Cleaner. Descendants share that ownership.
 */
public class SwitchableIndexInput extends IndexInput implements Runnable, RandomAccessInput {
    private static final Logger logger = LogManager.getLogger(SwitchableIndexInput.class);
    private final AtomicReference<IndexInput> underlyingIndexInput = new AtomicReference<>();
    private final AtomicReference<IndexInput> localIndexInput = new AtomicReference<>();
    private final AtomicReference<IndexInput> remoteIndexInput = new AtomicReference<>();
    private final AtomicReference<IndexInput> pendingLocalCleanup = new AtomicReference<>();
    private final ReentrantLock localCleanupLock = new ReentrantLock();
    private final FileCache fileCache;
    private final Path fullFilePath;
    @Nullable
    private final ReentrantLock fullFileLifecycleLock;
    @Nullable
    private final Condition fullFileLifecycleCondition;
    private FullFileState fullFileState;
    private boolean fullFileCreationReferenceHeld;
    private final AtomicBoolean switchableCreationReferenceHeld;
    private final Path switchableFilePath;
    private final String fileName;
    private final long fileLength;
    private final long offset;
    @Nullable
    private final InputFactory inputFactory;
    private final FSDirectory localDirectory;
    private final RemoteSegmentStoreDirectory remoteDirectory;
    private final TransferManager transferManager;
    private final boolean isClone;
    private final boolean ownsSwitchableRef;
    private volatile boolean isClosed;
    private volatile boolean hasSwitchedToRemote;
    private volatile boolean cachedFromRemote;
    private volatile boolean fullFileRemoved;
    private volatile SwitchCleanup pendingFullFileCleanup;
    private final WeakIdentityMap<SwitchableIndexInput, Boolean> clones;
    private final Supplier<TieredStoragePrefetchSettings> tieredStoragePrefetchSettingsSupplier;
    private final ThreadPool threadPool;

    /*
    This lock is shared between the original index input and all of its clones/slices
    This is to ensure that we do not allow cloning/slicing operations for any of the index inputs when switchToRemote is in progress
    Similarly when cloning/slicing is in progress for any of the index inputs, switchToRemote will have to wait, but additional cloning/slicing operations can function
    The reason is that whenever we do a clone/slice operation we update the clone map that we maintain, and in switchToRemote we iterate through the map
    If while switching any entry is cloned/sliced (or vice-versa, while cloning/slicing switch is called), race conditions might occur
    (since we iterate over a copy of the clone map) and the entry won't be switched and will always remain as a full file.
    That is the reason we have used a ReadWriteLock here - we take write lock when we want to perform switchToRemote and read lock for cloning/slicing

    This lock variable has been intentionally not kept final as we are overwriting this in tests
     */
    protected ReadWriteLock sharedLock;

    /*
    Each instance of IndexInput will have its own copy of this lock
    This is to ensure that for an IndexInput we do not allow any two operations to run concurrently
    We have created a separate lock instead of making each function synchronised to maintain ordering of lock acquisition
    and prevent deadlock occurring due to conflicts between the shared lock and object lock

    This lock variable has been intentionally not kept final as we are overwriting this in tests
     */
    protected Lock objectLock;

    private enum FullFileState {
        ACTIVE,
        CLEANING,
        REMOVED
    }

    public SwitchableIndexInput(
        String resourceDescription,
        String fileName,
        Path fullFilePath,
        Path switchableFilePath,
        FileCache fileCache,
        FSDirectory localDirectory,
        RemoteSegmentStoreDirectory remoteDirectory,
        TransferManager transferManager,
        boolean cacheFromRemote,
        ThreadPool threadPool,
        Supplier<TieredStoragePrefetchSettings> tieredStoragePrefetchSettingsSupplier
    ) throws IOException {
        this(
            resourceDescription,
            fileName,
            fullFilePath,
            switchableFilePath,
            fileCache,
            localDirectory,
            remoteDirectory,
            transferManager,
            0,
            cacheFromRemote ? remoteDirectory.fileLength(fileName) : localDirectory.fileLength(fileName),
            cacheFromRemote,
            false,
            false,
            null,
            null,
            null,
            null,
            null,
            threadPool,
            tieredStoragePrefetchSettingsSupplier
        );
    }

    SwitchableIndexInput(
        String resourceDescription,
        String fileName,
        Path fullFilePath,
        Path switchableFilePath,
        FileCache fileCache,
        FSDirectory localDirectory,
        RemoteSegmentStoreDirectory remoteDirectory,
        TransferManager transferManager,
        long fileLength,
        boolean cacheFromRemote,
        ThreadPool threadPool,
        Supplier<TieredStoragePrefetchSettings> tieredStoragePrefetchSettingsSupplier,
        InputFactory inputFactory
    ) throws IOException {
        this(
            resourceDescription,
            fileName,
            fullFilePath,
            switchableFilePath,
            fileCache,
            localDirectory,
            remoteDirectory,
            transferManager,
            0,
            fileLength,
            cacheFromRemote,
            false,
            false,
            inputFactory,
            null,
            null,
            null,
            null,
            threadPool,
            tieredStoragePrefetchSettingsSupplier
        );
    }

    SwitchableIndexInput(
        String resourceDescription,
        String fileName,
        Path fullFilePath,
        Path switchableFilePath,
        FileCache fileCache,
        FSDirectory localDirectory,
        RemoteSegmentStoreDirectory remoteDirectory,
        TransferManager transferManager,
        long offset,
        long fileLength,
        boolean cacheFromRemote,
        boolean isClone,
        boolean ownsSwitchableRef,
        @Nullable InputFactory inputFactory,
        IndexInput clonedLocalIndexInput,
        IndexInput clonedRemoteIndexInput,
        WeakIdentityMap<SwitchableIndexInput, Boolean> clones,
        ReadWriteLock sharedLock,
        ThreadPool threadPool,
        Supplier<TieredStoragePrefetchSettings> tieredStoragePrefetchSettingsSupplier
    ) throws IOException {
        super(resourceDescription);
        this.fileCache = fileCache;
        this.fullFilePath = fullFilePath;
        this.switchableFilePath = switchableFilePath;
        this.localDirectory = localDirectory;
        this.remoteDirectory = remoteDirectory;
        this.fileName = fileName;
        this.offset = offset;
        this.fileLength = fileLength;
        this.inputFactory = inputFactory;
        this.transferManager = transferManager;
        this.isClone = isClone;
        this.ownsSwitchableRef = ownsSwitchableRef;
        this.cachedFromRemote = cacheFromRemote;
        this.hasSwitchedToRemote = cacheFromRemote;
        this.fullFileRemoved = isClone || cacheFromRemote;
        this.fullFileLifecycleLock = isClone ? null : new ReentrantLock();
        this.fullFileLifecycleCondition = fullFileLifecycleLock == null ? null : fullFileLifecycleLock.newCondition();
        this.fullFileState = isClone || cacheFromRemote ? FullFileState.REMOVED : FullFileState.ACTIVE;
        this.fullFileCreationReferenceHeld = isClone == false && cacheFromRemote == false;
        this.switchableCreationReferenceHeld = new AtomicBoolean(isClone == false && cacheFromRemote == false);
        this.isClosed = false;
        this.threadPool = threadPool;
        this.tieredStoragePrefetchSettingsSupplier = tieredStoragePrefetchSettingsSupplier;
        this.objectLock = new ReentrantLock();
        if (!isClone) {
            this.sharedLock = new ReentrantReadWriteLock();
            this.clones = WeakIdentityMap.newConcurrentHashMap();
            if (!cacheFromRemote) {
                CachedIndexInput fullFileEntry = new CachedFullFileIndexInput(
                    fileCache,
                    fullFilePath,
                    inputFactory == null ? localDirectory.openInput(fileName, IOContext.DEFAULT) : inputFactory.openLocal()
                );
                fileCache.put(fullFilePath, fullFileEntry);
                localIndexInput.set(getLocalIndexInput());
                underlyingIndexInput.set(localIndexInput.get());
            } else {
                remoteIndexInput.set(getRemoteIndexInput());
                underlyingIndexInput.set(remoteIndexInput.get());
            }
        } else {
            this.sharedLock = sharedLock;
            this.clones = clones;
            if (!hasSwitchedToRemote) {
                localIndexInput.set(clonedLocalIndexInput);
                underlyingIndexInput.set(localIndexInput.get());
            } else {
                remoteIndexInput.set(clonedRemoteIndexInput);
                underlyingIndexInput.set(remoteIndexInput.get());
            }
        }
    }

    public void switchToRemote() throws IOException, IllegalStateException {
        SwitchCleanup cleanup = new SwitchCleanup();
        Throwable failure = null;
        sharedLock.writeLock().lock();
        try {
            switchToRemote(cleanup);
        } catch (IOException | RuntimeException | Error e) {
            failure = e;
        } finally {
            sharedLock.writeLock().unlock();
        }
        try {
            beforeDeferredCleanup();
        } catch (RuntimeException | Error e) {
            failure = SwitchCleanup.addFailure(failure, e);
        }
        failure = cleanup.run(failure);
        rethrowSwitchFailure(failure);
    }

    private void switchToRemote(SwitchCleanup cleanup) throws IOException, IllegalStateException {
        objectLock.lock();
        try {
            if (hasSwitchedToRemote) {
                if (!isClone) {
                    List<SwitchableIndexInput> liveClones = liveClones();
                    liveClones.sort(Comparator.comparing(SwitchableIndexInput::ownsSwitchableRef));
                    for (SwitchableIndexInput clone : liveClones) {
                        clone.switchToRemote(cleanup);
                    }
                }
                deferLocalCleanup(cleanup);
                if (!isClone && fullFileRemoved == false) {
                    cleanup.removeFullFile(this);
                }
                return;
            }
            if (isClosed) {
                return;
            }
            validateFilePresentInRemote();
            IndexInput previousInput = underlyingIndexInput.get();
            IndexInput previousRemoteInput = remoteIndexInput.get();
            IndexInput newRemoteInput = getRemoteIndexInput();
            try {
                if (isClone) {
                    newRemoteInput.seek(previousInput.getFilePointer());
                }
            } catch (IOException | RuntimeException e) {
                try {
                    newRemoteInput.close();
                } catch (IOException closeException) {
                    e.addSuppressed(closeException);
                }
                throw e;
            }
            remoteIndexInput.set(newRemoteInput);
            underlyingIndexInput.set(newRemoteInput);
            if (previousRemoteInput != null) {
                previousRemoteInput.close();
            }
            if (!isClone) {
                List<SwitchableIndexInput> liveClones = liveClones();
                liveClones.sort(Comparator.comparing(SwitchableIndexInput::ownsSwitchableRef));
                for (SwitchableIndexInput clone : liveClones) {
                    try {
                        beforeSwitchCloneToRemote(clone);
                        clone.switchToRemote(cleanup);
                    } catch (IOException e) {
                        logger.error("Failed to switch IndexInput to remote - " + clone, e);
                        throw e;
                    }
                }
            }
            deferLocalCleanup(cleanup);
            hasSwitchedToRemote = true;
            if (!isClone) {
                cleanup.removeFullFile(this);
            }
        } finally {
            objectLock.unlock();
        }
    }

    protected void beforeSwitchCloneToRemote(SwitchableIndexInput clone) throws IOException {}

    protected void beforeDeferredCleanup() {}

    protected void closeLocalInput(IndexInput input) throws IOException {
        input.close();
    }

    protected void removeFullFileFromCache() {
        if (fullFileLifecycleLock == null) {
            return;
        }
        final boolean releaseReference;
        fullFileLifecycleLock.lock();
        try {
            releaseReference = fullFileCreationReferenceHeld;
            fullFileCreationReferenceHeld = false;
        } finally {
            fullFileLifecycleLock.unlock();
        }
        if (releaseReference) {
            fileCache.decRef(fullFilePath);
        }
        fileCache.remove(fullFilePath);
    }

    private void deferLocalCleanup(SwitchCleanup cleanup) {
        IndexInput localInput = localIndexInput.getAndSet(null);
        if (localInput != null && pendingLocalCleanup.compareAndSet(null, localInput) == false) {
            throw new IllegalStateException("Local input cleanup is already pending for [" + fileName + "]");
        }
        if (pendingLocalCleanup.get() != null) {
            cleanup.closeLocal(this);
        }
    }

    private boolean closePendingLocalInput() throws IOException {
        if (pendingLocalCleanup.get() == null) {
            return true;
        }
        if (localCleanupLock.tryLock() == false) {
            return false;
        }
        try {
            return closePendingLocalInputWhileLocked();
        } finally {
            localCleanupLock.unlock();
        }
    }

    private void closePendingLocalInputBlocking() throws IOException {
        localCleanupLock.lock();
        try {
            closePendingLocalInputWhileLocked();
        } finally {
            localCleanupLock.unlock();
        }
    }

    private boolean closePendingLocalInputWhileLocked() throws IOException {
        IndexInput input = pendingLocalCleanup.get();
        if (input == null) {
            return true;
        }
        closeLocalInput(input);
        pendingLocalCleanup.compareAndSet(input, null);
        return pendingLocalCleanup.get() == null;
    }

    private boolean removeFullFileIfNeeded() {
        if (fullFileRemoved || fullFileLifecycleLock == null) {
            return true;
        }
        fullFileLifecycleLock.lock();
        try {
            if (fullFileState == FullFileState.REMOVED) {
                fullFileRemoved = true;
                return true;
            }
            if (fullFileState == FullFileState.CLEANING) {
                return false;
            }
            fullFileState = FullFileState.CLEANING;
        } finally {
            fullFileLifecycleLock.unlock();
        }
        try {
            removeFullFileFromCache();
            fullFileLifecycleLock.lock();
            try {
                fullFileState = FullFileState.REMOVED;
                fullFileLifecycleCondition.signalAll();
            } finally {
                fullFileLifecycleLock.unlock();
            }
            fullFileRemoved = true;
            return true;
        } catch (RuntimeException | Error e) {
            fullFileLifecycleLock.lock();
            try {
                fullFileState = FullFileState.ACTIVE;
                fullFileLifecycleCondition.signalAll();
            } finally {
                fullFileLifecycleLock.unlock();
            }
            throw e;
        }
    }

    /**
     * Releases this root's switchable creation reference exactly once.
     */
    public void releaseSwitchableCreationReference() {
        if (switchableCreationReferenceHeld.getAndSet(false)) {
            fileCache.decRef(switchableFilePath);
        }
    }

    /** Retires this lifecycle before directory-level path removal. */
    public boolean retireFullFile() throws IOException {
        if (fullFileLifecycleLock == null) {
            return false;
        }
        fullFileLifecycleLock.lock();
        try {
            while (fullFileState == FullFileState.CLEANING) {
                try {
                    fullFileLifecycleCondition.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted while waiting for full file cleanup [" + fileName + "]", e);
                }
            }
            fullFileState = FullFileState.REMOVED;
            boolean releaseReference = fullFileCreationReferenceHeld;
            fullFileCreationReferenceHeld = false;
            return releaseReference;
        } finally {
            fullFileLifecycleLock.unlock();
        }
    }

    @Override
    public void close() throws IOException {
        close(false);
    }

    /**
     * Closes this input on behalf of the {@link FileCache} removal listener, which runs while the segment lock of the
     * switchable entry is held. The pending full file removal takes another segment lock, so it is handed to a
     * background thread instead of running inline.
     */
    void closeFromCacheRemoval() throws IOException {
        close(true);
    }

    private void close(boolean deferPendingFullFileCleanup) throws IOException {
        boolean releaseSwitchableRef = false;
        objectLock.lock();
        try {
            if (!isClosed) {
                IndexInput localInput = localIndexInput.getAndSet(null);
                IndexInput remoteInput = remoteIndexInput.get();
                Throwable failure = null;
                try {
                    if (localInput != null && pendingLocalCleanup.compareAndSet(null, localInput) == false) {
                        throw new IllegalStateException("Local input cleanup is already pending for [" + fileName + "]");
                    }
                    closePendingLocalInputBlocking();
                } catch (IOException | RuntimeException | Error e) {
                    failure = e;
                }
                try {
                    IOUtils.close(remoteInput);
                    remoteIndexInput.compareAndSet(remoteInput, null);
                } catch (IOException | RuntimeException | Error e) {
                    failure = SwitchCleanup.addFailure(failure, e);
                }
                if (failure == null) {
                    if (isClone) {
                        clones.remove(this);
                        releaseSwitchableRef = ownsSwitchableRef;
                    } else {
                        clones.clear();
                    }
                    isClosed = true;
                }
                rethrowSwitchFailure(failure);
            }
        } finally {
            objectLock.unlock();
            if (releaseSwitchableRef) {
                fileCache.decRef(switchableFilePath);
            }
            SwitchCleanup pendingCleanup = pendingFullFileCleanup;
            if (pendingCleanup != null) {
                if (deferPendingFullFileCleanup) {
                    deferFullFileRemoval(pendingCleanup);
                } else {
                    completeFullFileRemoval(pendingCleanup);
                }
            }
        }
    }

    private void completeFullFileRemoval(SwitchCleanup pendingCleanup) {
        try {
            pendingCleanup.completeFullFileRemovalIfDrained();
        } catch (RuntimeException e) {
            logger.warn("Failed to remove the full file entry of [{}] after close finished the local cleanup", fileName, e);
        }
    }

    private void deferFullFileRemoval(SwitchCleanup pendingCleanup) {
        try {
            threadPool.executor(ThreadPool.Names.GENERIC).execute(() -> completeFullFileRemoval(pendingCleanup));
        } catch (RuntimeException e) {
            logger.warn("Failed to schedule the full file entry removal of [{}] after a cache eviction", fileName, e);
        }
    }

    @Override
    public long getFilePointer() {
        final boolean locked = acquireOptionalLock();
        try {
            return underlyingIndexInput.get().getFilePointer();
        } finally {
            releaseOptionalLock(locked);
        }
    }

    @Override
    public void seek(long pos) throws IOException {
        final boolean locked = acquireOptionalLock();
        try {
            underlyingIndexInput.get().seek(pos);
        } finally {
            releaseOptionalLock(locked);
        }
    }

    @Override
    public long length() {
        final boolean locked = acquireOptionalLock();
        try {
            return underlyingIndexInput.get().length();
        } finally {
            releaseOptionalLock(locked);
        }
    }

    @Override
    public byte readByte(long pos) throws IOException {
        final boolean locked = acquireOptionalLock();
        try {
            return ((RandomAccessInput) underlyingIndexInput.get()).readByte(pos);
        } finally {
            releaseOptionalLock(locked);
        }
    }

    @Override
    public short readShort(long pos) throws IOException {
        final boolean locked = acquireOptionalLock();
        try {
            return ((RandomAccessInput) underlyingIndexInput.get()).readShort(pos);
        } finally {
            releaseOptionalLock(locked);
        }
    }

    @Override
    public int readInt(long pos) throws IOException {
        final boolean locked = acquireOptionalLock();
        try {
            return ((RandomAccessInput) underlyingIndexInput.get()).readInt(pos);
        } finally {
            releaseOptionalLock(locked);
        }
    }

    @Override
    public long readLong(long pos) throws IOException {
        final boolean locked = acquireOptionalLock();
        try {
            return ((RandomAccessInput) underlyingIndexInput.get()).readLong(pos);
        } finally {
            releaseOptionalLock(locked);
        }
    }

    @Override
    public SwitchableIndexInput clone() {
        sharedLock.readLock().lock();
        final boolean childOwnsSwitchableRef = isClone == false;
        boolean refAcquired = false;
        IndexInput clonedDelegate = null;
        try {
            ensureOpen();
            if (childOwnsSwitchableRef) {
                fileCache.incRef(switchableFilePath);
                refAcquired = true;
            }
            final boolean switched = hasSwitchedToRemote;
            IndexInput delegate = switched ? remoteIndexInput.get() : localIndexInput.get();
            ensureDelegateOpen(switched, delegate);
            try {
                clonedDelegate = delegate.clone();
            } catch (RuntimeException e) {
                ensureDelegateOpen(switched, delegate);
                throw e;
            }
            final IndexInput childDelegate = clonedDelegate;
            SwitchableIndexInput clonedIndexInput = withOptionalLock(() -> {
                try {
                    SwitchableIndexInput child = new SwitchableIndexInput(
                        "SwitchableIndexInput Clone (path=" + fullFilePath.toString() + ")\"",
                        fileName,
                        fullFilePath,
                        switchableFilePath,
                        fileCache,
                        localDirectory,
                        remoteDirectory,
                        transferManager,
                        this.offset,
                        this.fileLength,
                        switched,
                        true,
                        childOwnsSwitchableRef,
                        inputFactory,
                        switched ? null : childDelegate,
                        switched ? childDelegate : null,
                        clones,
                        sharedLock,
                        threadPool,
                        tieredStoragePrefetchSettingsSupplier
                    );
                    child.seek(getFilePointer());
                    clones.put(child, true);
                    return child;
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
            clonedDelegate = null;
            return clonedIndexInput;
        } catch (RuntimeException | Error e) {
            releaseChildResourcesOnFailure(clonedDelegate, refAcquired, e);
            throw e;
        } finally {
            sharedLock.readLock().unlock();
        }
    }

    @Override
    public SwitchableIndexInput slice(String sliceDescription, long offset, long length) {
        sharedLock.readLock().lock();
        final boolean childOwnsSwitchableRef = isClone == false;
        boolean refAcquired = false;
        IndexInput slicedDelegate = null;
        try {
            ensureOpen();
            if (childOwnsSwitchableRef) {
                fileCache.incRef(switchableFilePath);
                refAcquired = true;
            }
            final boolean switched = hasSwitchedToRemote;
            IndexInput delegate = switched ? remoteIndexInput.get() : localIndexInput.get();
            ensureDelegateOpen(switched, delegate);
            try {
                slicedDelegate = delegate.slice(sliceDescription, offset, length);
            } catch (IOException e) {
                throw new RuntimeException(e);
            } catch (RuntimeException e) {
                ensureDelegateOpen(switched, delegate);
                throw e;
            }
            final IndexInput childDelegate = slicedDelegate;
            SwitchableIndexInput slicedIndexInput = withOptionalLock(() -> {
                try {
                    SwitchableIndexInput child = new SwitchableIndexInput(
                        "SwitchableIndexInput Slice " + sliceDescription + "(path=" + fullFilePath.toString() + ")\"",
                        fileName,
                        fullFilePath,
                        switchableFilePath,
                        fileCache,
                        localDirectory,
                        remoteDirectory,
                        transferManager,
                        this.offset + offset,
                        length,
                        switched,
                        true,
                        childOwnsSwitchableRef,
                        inputFactory,
                        switched ? null : childDelegate,
                        switched ? childDelegate : null,
                        clones,
                        sharedLock,
                        threadPool,
                        tieredStoragePrefetchSettingsSupplier
                    );
                    child.seek(0);
                    clones.put(child, true);
                    return child;
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
            slicedDelegate = null;
            return slicedIndexInput;
        } catch (RuntimeException | Error e) {
            releaseChildResourcesOnFailure(slicedDelegate, refAcquired, e);
            throw e;
        } finally {
            sharedLock.readLock().unlock();
        }
    }

    @Override
    public byte readByte() throws IOException {
        final boolean locked = acquireOptionalLock();
        try {
            return underlyingIndexInput.get().readByte();
        } finally {
            releaseOptionalLock(locked);
        }
    }

    @Override
    public short readShort() throws IOException {
        final boolean locked = acquireOptionalLock();
        try {
            return underlyingIndexInput.get().readShort();
        } finally {
            releaseOptionalLock(locked);
        }
    }

    @Override
    public int readInt() throws IOException {
        final boolean locked = acquireOptionalLock();
        try {
            return underlyingIndexInput.get().readInt();
        } finally {
            releaseOptionalLock(locked);
        }
    }

    @Override
    public long readLong() throws IOException {
        final boolean locked = acquireOptionalLock();
        try {
            return underlyingIndexInput.get().readLong();
        } finally {
            releaseOptionalLock(locked);
        }
    }

    @Override
    public int readVInt() throws IOException {
        final boolean locked = acquireOptionalLock();
        try {
            return underlyingIndexInput.get().readVInt();
        } finally {
            releaseOptionalLock(locked);
        }
    }

    @Override
    public long readVLong() throws IOException {
        final boolean locked = acquireOptionalLock();
        try {
            return underlyingIndexInput.get().readVLong();
        } finally {
            releaseOptionalLock(locked);
        }
    }

    @Override
    public void readBytes(byte[] b, int offset, int len) throws IOException {
        final boolean locked = acquireOptionalLock();
        try {
            underlyingIndexInput.get().readBytes(b, offset, len);
        } finally {
            releaseOptionalLock(locked);
        }
    }

    public boolean hasSwitchedToRemote() {
        return hasSwitchedToRemote;
    }

    public boolean hasCompletedSwitchToRemote() {
        return hasSwitchedToRemote && pendingLocalCleanup.get() == null && (isClone || fullFileRemoved);
    }

    public boolean isCachedFromRemote() {
        return cachedFromRemote;
    }

    public boolean ownsSwitchableRef() {
        return ownsSwitchableRef;
    }

    private List<SwitchableIndexInput> liveClones() {
        List<SwitchableIndexInput> liveClones = new ArrayList<>();
        clones.keyIterator().forEachRemaining(liveClones::add);
        return liveClones;
    }

    private static void rethrowSwitchFailure(Throwable failure) throws IOException {
        if (failure == null) {
            return;
        }
        if (failure instanceof IOException ioException) {
            throw ioException;
        }
        if (failure instanceof RuntimeException runtimeException) {
            throw runtimeException;
        }
        throw (Error) failure;
    }

    private void validateFilePresentInRemote() {
        RemoteSegmentStoreDirectory.UploadedSegmentMetadata uploadedSegmentMetadata = remoteDirectory.getSegmentsUploadedToRemoteStore()
            .get(fileName);
        boolean isFilePresentInRemote = uploadedSegmentMetadata != null
            || (inputFactory != null && remoteDirectory.getExistingRemoteFilename(fileName) != null);
        if (isFilePresentInRemote == false) {
            throw new IllegalStateException("Cannot switch to remote as file " + fileName + " not present in remote");
        }
    }

    protected IndexInput getLocalIndexInput() throws IOException {
        IndexInput indexInput = fileCache.get(fullFilePath).getIndexInput();
        fileCache.decRef(fullFilePath);
        return indexInput;
    }

    protected IndexInput getRemoteIndexInput() throws IOException {
        if (inputFactory != null) {
            IndexInput remoteInput = inputFactory.openRemote(offset, fileLength);
            return remoteInput instanceof AbstractBlockIndexInput
                ? new LazyBlockIndexInput((AbstractBlockIndexInput) remoteInput)
                : remoteInput;
        }
        RemoteSegmentStoreDirectory.UploadedSegmentMetadata uploadedSegmentMetadata = remoteDirectory.getSegmentsUploadedToRemoteStore()
            .get(fileName);
        BlobStoreIndexShardSnapshot.FileInfo fileInfo = new BlobStoreIndexShardSnapshot.FileInfo(
            fileName,
            new StoreFileMetadata(fileName, uploadedSegmentMetadata.getLength(), uploadedSegmentMetadata.getChecksum(), Version.LATEST),
            null
        );
        return new LazyBlockIndexInput(
            new OnDemandPrefetchBlockSnapshotIndexInput(
                "Remote Index Input",
                fileInfo,
                offset,
                fileLength,
                false,
                localDirectory,
                transferManager,
                threadPool,
                fileCache,
                tieredStoragePrefetchSettingsSupplier
            )
        );
    }

    /**
     * Opens local and remote delegates for an alternate storage format.
     */
    public interface InputFactory {
        /**
         * Opens the local full-file input.
         */
        IndexInput openLocal() throws IOException;

        /**
         * Opens a remote input for the requested logical range.
         */
        IndexInput openRemote(long logicalOffset, long logicalLength) throws IOException;
    }

    /**
     * Used only for testing
     *
     * @return returns underlying index input
     */
    public IndexInput getUnderlyingIndexInput() {
        return underlyingIndexInput.get();
    }

    @Override
    public void prefetch(long offset, long length) throws IOException {
        final boolean locked = acquireOptionalLock();
        try {
            underlyingIndexInput.get().prefetch(offset, length);
        } finally {
            releaseOptionalLock(locked);
        }
    }

    @Override
    public void run() {
        try {
            close();
        } catch (Exception e) {
            logger.error("Error while cleaning up Switchable Index Input", e);
        }
    }

    /**
     * Acquires {@link #objectLock} unless this input has already switched to remote. The hot read paths call this
     * directly instead of passing a lambda, so they neither allocate nor box. Read {@link #underlyingIndexInput} only
     * after this method returns, and pass the result to {@link #releaseOptionalLock(boolean)} in a {@code finally} block.
     *
     * @return whether the caller holds {@link #objectLock}
     */
    private boolean acquireOptionalLock() {
        ensureOpen();
        if (hasSwitchedToRemote) {
            return false;
        }
        objectLock.lock();
        try {
            // close may have completed while this thread waited for the lock
            ensureOpen();
        } catch (RuntimeException | Error e) {
            objectLock.unlock();
            throw e;
        }
        return true;
    }

    /**
     * Releases {@link #objectLock} if {@link #acquireOptionalLock()} acquired it. Never re-read {@link #hasSwitchedToRemote}
     * here: a reader that queued behind a switch holds the lock even though the flag is now set.
     */
    private void releaseOptionalLock(boolean locked) {
        if (locked) {
            objectLock.unlock();
        }
    }

    private <T, E extends Exception> T withOptionalLock(ThrowingSupplier<T, E> operation) throws E {
        final boolean locked = acquireOptionalLock();
        try {
            return operation.get();
        } finally {
            releaseOptionalLock(locked);
        }
    }

    private void ensureOpen() {
        if (isClosed) {
            throw new AlreadyClosedException("SwitchableIndexInput is already closed [" + fileName + "]");
        }
    }

    private void ensureDelegateOpen(boolean switched, IndexInput capturedDelegate) {
        if (capturedDelegate == null || isClosed || (switched ? remoteIndexInput : localIndexInput).get() != capturedDelegate) {
            throw new AlreadyClosedException("SwitchableIndexInput is already closed [" + fileName + "]");
        }
    }

    private void releaseChildResourcesOnFailure(IndexInput childDelegate, boolean refAcquired, Throwable failure) {
        if (childDelegate != null) {
            try {
                childDelegate.close();
            } catch (IOException | RuntimeException | Error e) {
                failure.addSuppressed(e);
            }
        }
        if (refAcquired == false) {
            return;
        }
        try {
            fileCache.decRef(switchableFilePath);
        } catch (RuntimeException | Error e) {
            failure.addSuppressed(e);
        }
    }

    private static final class SwitchCleanup {
        private final List<SwitchableIndexInput> localInputs = new ArrayList<>();
        private SwitchableIndexInput fullFileOwner;

        private void closeLocal(SwitchableIndexInput owner) {
            localInputs.add(owner);
        }

        private void removeFullFile(SwitchableIndexInput owner) {
            fullFileOwner = owner;
        }

        private Throwable run(Throwable failure) {
            boolean localCleanupSucceeded = true;
            for (SwitchableIndexInput owner : localInputs) {
                try {
                    if (owner.closePendingLocalInput() == false) {
                        localCleanupSucceeded = false;
                    }
                } catch (IOException | RuntimeException | Error e) {
                    failure = addFailure(failure, e);
                    localCleanupSucceeded = false;
                }
            }
            if (fullFileOwner != null && fullFileOwner.fullFileRemoved == false) {
                if (localCleanupSucceeded == false) {
                    for (SwitchableIndexInput owner : localInputs) {
                        owner.pendingFullFileCleanup = this;
                    }
                    localCleanupSucceeded = allLocalInputsDrained();
                }
                if (localCleanupSucceeded) {
                    try {
                        if (fullFileOwner.removeFullFileIfNeeded() == false) {
                            return failure;
                        }
                        clearHandoff();
                    } catch (RuntimeException | Error e) {
                        failure = addFailure(failure, e);
                    }
                }
            }
            return failure;
        }

        private boolean allLocalInputsDrained() {
            for (SwitchableIndexInput owner : localInputs) {
                if (owner.pendingLocalCleanup.get() != null) {
                    return false;
                }
            }
            return true;
        }

        private void completeFullFileRemovalIfDrained() {
            if (fullFileOwner == null) {
                return;
            }
            if (fullFileOwner.fullFileRemoved) {
                clearHandoff();
                return;
            }
            if (allLocalInputsDrained() == false) {
                return;
            }
            if (fullFileOwner.removeFullFileIfNeeded()) {
                clearHandoff();
            }
        }

        private void clearHandoff() {
            for (SwitchableIndexInput owner : localInputs) {
                SwitchCleanup pendingCleanup = owner.pendingFullFileCleanup;
                if (pendingCleanup != null && pendingCleanup.fullFileOwner == fullFileOwner) {
                    owner.pendingFullFileCleanup = null;
                }
            }
        }

        private static Throwable addFailure(Throwable failure, Throwable next) {
            if (failure == null) {
                return next;
            }
            failure.addSuppressed(next);
            return failure;
        }
    }

    @FunctionalInterface
    private interface ThrowingSupplier<T, E extends Exception> {
        T get() throws E;
    }
}
