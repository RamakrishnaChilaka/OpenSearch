/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.storage.directory;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.opensearch.ExceptionsHelper;
import org.opensearch.common.CheckedSupplier;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.util.concurrent.KeyedLock;
import org.opensearch.index.store.CompositeDirectory;
import org.opensearch.index.store.RemoteSegmentStoreDirectory;
import org.opensearch.index.store.remote.filecache.CachedIndexInput;
import org.opensearch.index.store.remote.filecache.FileCache;
import org.opensearch.index.store.remote.utils.FileTypeUtils;
import org.opensearch.storage.demotion.FileCacheDemotionController;
import org.opensearch.storage.indexinput.CachedSwitchableIndexInput;
import org.opensearch.storage.indexinput.SwitchableIndexInput;
import org.opensearch.storage.indexinput.SwitchableIndexInputWrapper;
import org.opensearch.storage.prefetch.TieredStoragePrefetchSettings;
import org.opensearch.storage.utils.DirectoryUtils;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.lang.ref.WeakReference;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.opensearch.index.store.remote.utils.FileTypeUtils.BLOCK_FILE_IDENTIFIER;
import static org.opensearch.storage.utils.DirectoryUtils.getFilePathSwitchable;
import static org.apache.lucene.index.IndexFileNames.SEGMENTS;

/**
 * Extension of Composite directory to support writable warm and other related features
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public class TieredDirectory extends CompositeDirectory {

    private static final Logger logger = LogManager.getLogger(TieredDirectory.class);
    private static final Predicate<String> NO_MERGING_SEGMENTS = segmentName -> false;

    protected final Supplier<TieredStoragePrefetchSettings> tieredStoragePrefetchSettingsSupplier;
    private final FileCacheDemotionController demotionController;
    private final Path localDirectoryPath;
    private final ConcurrentMap<String, FileCacheDemotionController.Registration> demotionRegistrations = new ConcurrentHashMap<>();
    // Keep keys for close cleanup even after the weak owner is cleared or an entry is evicted.
    private final ConcurrentMap<String, WeakReference<SwitchableIndexInput>> fullFileOwners = new ConcurrentHashMap<>();
    // Acquire locks in this order: lifecycleGate, file lock, FileCacheDemotionController.Candidate.operationLock
    // (sweeper uses tryLock and never acquires directory locks while holding it), SwitchableIndexInput locks, full-file
    // lifecycle/cleanup locks, then FileCache/LRU segment locks. Do not wait for lifecycleGate while holding a filename lock;
    // rename -> super.rename -> cacheFile is safe because the same thread reenters the lifecycle read lock without waiting.
    // closeFromCacheRemoval runs under the switchable entry's FileCache segment lock and acquires objectLock/localCleanupLock
    // on the root input, which is safe because root inputs hold no block cache entries and defer full-file cache removal onto
    // a background thread.
    private final KeyedLock<String> fileLocks = new KeyedLock<>();
    private final ReadWriteLock lifecycleGate = new ReentrantReadWriteLock(true);
    private volatile boolean closing;
    private volatile Object mergingSegmentsOwner;
    private volatile Predicate<String> mergingSegmentPredicate = NO_MERGING_SEGMENTS;

    public TieredDirectory(
        Directory localDirectory,
        Directory remoteDirectory,
        FileCache fileCache,
        ThreadPool threadPool,
        Supplier<TieredStoragePrefetchSettings> tieredStoragePrefetchSettingsSupplier
    ) {
        this(localDirectory, remoteDirectory, fileCache, threadPool, tieredStoragePrefetchSettingsSupplier, null);
    }

    public TieredDirectory(
        Directory localDirectory,
        Directory remoteDirectory,
        FileCache fileCache,
        ThreadPool threadPool,
        Supplier<TieredStoragePrefetchSettings> tieredStoragePrefetchSettingsSupplier,
        FileCacheDemotionController demotionController
    ) {
        super(localDirectory, remoteDirectory, fileCache, threadPool);
        this.tieredStoragePrefetchSettingsSupplier = tieredStoragePrefetchSettingsSupplier;
        this.demotionController = demotionController;
        this.localDirectoryPath = DirectoryUtils.unwrapFSDirectory(this.localDirectory).getDirectory();
    }

    public synchronized void setMergingSegmentPredicate(Object owner, Predicate<String> predicate) {
        mergingSegmentsOwner = Objects.requireNonNull(owner);
        mergingSegmentPredicate = Objects.requireNonNull(predicate);
    }

    public synchronized void clearMergingSegmentPredicate(Object owner) {
        if (mergingSegmentsOwner == owner) {
            mergingSegmentsOwner = null;
            mergingSegmentPredicate = NO_MERGING_SEGMENTS;
        }
    }

    /**
     * Whether an active engine currently owns the merging-segment predicate.
     * @return true if an engine has registered a merging-segment predicate
     */
    public synchronized boolean hasMergingSegmentPredicate() {
        return mergingSegmentsOwner != null;
    }

    public void onMergeFinished() {
        if (demotionController != null && demotionRegistrations.isEmpty() == false) {
            demotionController.requestEvaluation();
        }
    }

    /**
     * Whether this directory has a startup-configured pressure controller.
     * @return true if a controller was provided at construction
     */
    public boolean hasDemotionController() {
        return demotionController != null;
    }

    @Override
    public String[] listAll() throws IOException {
        ensureOpen();
        String[] localFiles = localDirectory.listAll();
        String[] remoteFiles;

        boolean hasLocalSegments = Arrays.stream(localFiles).anyMatch(fileName -> fileName.startsWith(IndexFileNames.SEGMENTS));

        try {
            if (hasLocalSegments) {
                remoteFiles = Arrays.stream(remoteDirectory.listAll())
                    .filter(fileName -> !fileName.startsWith(IndexFileNames.SEGMENTS))
                    .toArray(String[]::new);
            } else {
                remoteFiles = remoteDirectory.listAll();
            }
        } catch (NullPointerException e) {
            remoteFiles = new String[] {};
        }

        return Stream.concat(Arrays.stream(localFiles), Arrays.stream(remoteFiles))
            .map(s -> s.contains(BLOCK_FILE_IDENTIFIER) ? s.substring(0, s.indexOf(BLOCK_FILE_IDENTIFIER)) : s)
            .distinct()
            .sorted()
            .toArray(String[]::new);
    }

    @Override
    public void deleteFile(String name) throws IOException {
        lifecycleGate.readLock().lock();
        try {
            ensureLifecycleOpen("delete file [" + name + "]");
            try (Releasable ignored = fileLocks.acquire(name)) {
                unregisterDemotionCandidate(name);
                super.deleteFile(name);
                retireFullFile(name);
                fullFileOwners.remove(name);
                fileCache.remove(getFilePathSwitchable(localDirectory, name));
            }
        } finally {
            lifecycleGate.readLock().unlock();
        }
    }

    @Override
    public void rename(String source, String dest) throws IOException {
        lifecycleGate.readLock().lock();
        try {
            ensureLifecycleOpen("rename [" + source + "] to [" + dest + "]");
            try (Releasable ignored = acquireFileLocks(source, dest)) {
                if (source.equals(dest)) {
                    throw new IOException("Cannot rename file to itself [" + source + "]");
                }
                ensureNoCurrentFileOwner(dest, "rename destination");
                unregisterDemotionCandidate(source);
                super.rename(source, dest);
                retireFullFile(source);
                fullFileOwners.remove(source);
                fileCache.remove(getFilePathSwitchable(localDirectory, source));
                for (String file : listBlockFiles(source)) {
                    fileCache.remove(getFilePath(file));
                }
            }
        } finally {
            lifecycleGate.readLock().unlock();
        }
    }

    @Override
    public IndexOutput createOutput(String name, IOContext context) throws IOException {
        return createOutputWithFileLock(name, () -> super.createOutput(name, context));
    }

    protected IndexOutput createOutputWithFileLock(String name, CheckedSupplier<IndexOutput, IOException> outputFactory)
        throws IOException {
        try (Releasable ignored = fileLocks.acquire(name)) {
            if (currentFullFileOwner(name) != null) {
                throw new FileAlreadyExistsException(name);
            }
            return outputFactory.get();
        }
    }

    /**
     * Whenever we write a file to the directory we add a switchable entry in the FileCache (logic in cacheFile method below)
     *
     * But for replicas where we download the file from remote, this entry would be missing hence we first check if file is present in remote or not
     * and then depending upon if it is present, we add the switchable entry to the FileCache.
     *
     * For reading any file (that is not .tmp) we rely on this switchable entry in the FileCache
     *
     * Detailed step wise flow below:
     *
     * 1. Check if file is .tmp file - read it from the local directory
     * 2. Check if the file cache contains switchable entry of the file (we create an entry when writing the file to the directory) - clone the entry and read it
     * 3. If 2 is false, then check if file exists in remote or not - if not throw NoSuchFileException since file doesn't exist in directory
     * 4. If file is present in remote, then add a corresponding switchable entry in the file cache. Now once file cache has the entry we can follow step 2
     *
     */
    @Override
    public IndexInput openInput(String name, IOContext context) throws IOException {
        ensureOpen();
        if (FileTypeUtils.isTempFile(name) || FileTypeUtils.isCorruptedFile(name)) {
            return localDirectory.openInput(name, context);
        }
        Path key = getFilePathSwitchable(localDirectory, name);
        CachedIndexInput indexInput = fileCache.get(key);
        if (indexInput == null) {
            if (isFilePresentInRemote(name) == false) {
                throw new NoSuchFileException("File " + name + " not found in directory");
            }
            cacheFile(name, true);
            indexInput = fileCache.get(key);
            fileCache.decRef(key);
        }
        try {
            return new SwitchableIndexInputWrapper(
                "SwitchableIndexInput (path=" + getFilePath(name) + ")",
                (SwitchableIndexInput) indexInput.getIndexInput().clone()
            );
        } finally {
            fileCache.decRef(key);
        }
    }

    protected boolean isFilePresentInRemote(String name) {
        return remoteDirectory.getSegmentsUploadedToRemoteStore().get(name) != null;
    }

    @Override
    public void afterSyncToRemote(String file) {
        lifecycleGate.readLock().lock();
        try {
            if (closing) {
                return;
            }
            try (Releasable ignored = fileLocks.acquire(file)) {
                SwitchableIndexInput uploadedOwner = currentUploadedIncarnation(file);
                if (uploadedOwner == null) {
                    logger.debug("Ignoring remote sync callback for stale file incarnation [{}]", file);
                    return;
                }
                super.afterSyncToRemote(file);
                if (isDemotionCandidate(file)
                    && demotionController != null
                    && demotionController.isPressureDemotionActive()
                    && tryRegisterDemotionCandidate(file)) {
                    return;
                }
                switchFileToRemoteAndReleaseCreationReference(file, uploadedOwner);
            }
        } finally {
            lifecycleGate.readLock().unlock();
        }
    }

    @Override
    public void sync(Collection<String> names) {
        logger.trace("Tiered Directory[{}]: sync() called {}; Skipping sync.", this::toString, () -> names);
    }

    /**
     * Switch the file from local based full-file to remote based blocked-file
     * @param file
     */
    public void switchFileToRemote(String file) {
        Path filePath = closedSafeSwitchablePath(file);
        CachedIndexInput cachedInput = null;
        try {
            cachedInput = fileCache.get(filePath);
            if (cachedInput == null) {
                logger.warn("Failed to switch full file to blocked because the switchable entry is missing - " + file);
                return;
            }
            ((SwitchableIndexInput) cachedInput.getIndexInput()).switchToRemote();
        } catch (IOException | IllegalStateException e) {
            logger.error("Failed to switch full file to blocked - " + file, e);
        } finally {
            if (cachedInput != null) {
                fileCache.decRef(filePath);
            }
        }
    }

    @Override
    public void close() throws IOException {
        lifecycleGate.writeLock().lock();
        try {
            closing = true;
            logger.trace("Tiered Directory[{}]: close() called", this::toString);
            Set<String> retainedFiles = new HashSet<>();
            Exception failure = null;
            for (Map.Entry<String, FileCacheDemotionController.Registration> entry : demotionRegistrations.entrySet()) {
                if (demotionRegistrations.remove(entry.getKey(), entry.getValue())) {
                    retainedFiles.add(entry.getKey());
                    try {
                        entry.getValue().close();
                    } catch (RuntimeException e) {
                        failure = ExceptionsHelper.useOrSuppress(failure, e);
                    }
                }
            }
            mergingSegmentsOwner = null;
            mergingSegmentPredicate = NO_MERGING_SEGMENTS;

            boolean open = true;
            try {
                ensureOpen();
            } catch (RuntimeException e) {
                failure = ExceptionsHelper.useOrSuppress(failure, e);
                open = false;
            }
            for (String retainedFile : retainedFiles) {
                try {
                    removeSwitchableAndFullFileEntries(retainedFile);
                } catch (IOException | RuntimeException e) {
                    failure = ExceptionsHelper.useOrSuppress(failure, e);
                }
            }
            for (String cachedFile : fullFileOwners.keySet()) {
                if (retainedFiles.contains(cachedFile)) {
                    continue;
                }
                try {
                    SwitchableIndexInput owner = currentFullFileOwner(cachedFile);
                    boolean removeFullFile = shouldRemoveUploadedFullFile(cachedFile);
                    boolean releaseFullFileReference = owner == null || owner.retireFullFile();
                    fileCache.remove(closedSafeSwitchablePath(cachedFile));
                    if (removeFullFile) {
                        if (releaseFullFileReference) {
                            fileCache.decRef(closedSafeFilePath(cachedFile));
                        }
                        fileCache.remove(closedSafeFilePath(cachedFile));
                    }
                } catch (IOException | RuntimeException e) {
                    failure = ExceptionsHelper.useOrSuppress(failure, e);
                }
            }
            if (open) {
                String[] localFiles = new String[0];
                try {
                    localFiles = listLocalFiles();
                } catch (IOException | RuntimeException e) {
                    failure = ExceptionsHelper.useOrSuppress(failure, e);
                }
                for (String localFile : localFiles) {
                    if (localFile.startsWith(SEGMENTS)) {
                        try {
                            fileCache.remove(getFilePath(localFile));
                        } catch (RuntimeException e) {
                            failure = ExceptionsHelper.useOrSuppress(failure, e);
                        }
                    }
                }
            }
            try {
                localDirectory.close();
            } catch (IOException | RuntimeException e) {
                failure = ExceptionsHelper.useOrSuppress(failure, e);
            }
            if (failure == null) {
                fullFileOwners.clear();
            }
            rethrowCloseFailure(failure);
        } finally {
            lifecycleGate.writeLock().unlock();
        }
    }

    private boolean shouldRemoveUploadedFullFile(String file) {
        if (file.startsWith(SEGMENTS)) {
            return false;
        }
        RemoteSegmentStoreDirectory.UploadedSegmentMetadata uploaded = remoteDirectory.getSegmentsUploadedToRemoteStore().get(file);
        if (uploaded == null) {
            return false;
        }
        Path fullFilePath = closedSafeFilePath(file);
        if (Files.exists(fullFilePath) == false) {
            return false;
        }
        try {
            return isCurrentUploadedIncarnation(file, uploaded);
        } catch (IOException | RuntimeException e) {
            logger.warn("Failed to verify the uploaded incarnation of [" + file + "], keeping it", e);
            return false;
        }
    }

    private String getChecksumOfLocalFile(String file) throws IOException {
        try (IndexInput indexInput = localDirectory.openInput(file, IOContext.READONCE)) {
            return Long.toString(CodecUtil.retrieveChecksum(indexInput));
        }
    }

    public String[] listLocalFiles() throws IOException {
        ensureOpen();
        logger.trace("Tiered Directory[{}]: listLocalOnly() called", this::toString);
        return localDirectory.listAll();
    }

    @Override
    protected void cacheFile(String fileName) throws IOException {
        cacheFile(fileName, false);
    }

    protected void cacheFile(String fileName, boolean cacheFromRemote) throws IOException {
        lifecycleGate.readLock().lock();
        try {
            ensureLifecycleOpen("cache file [" + fileName + "]");
            try (Releasable ignored = fileLocks.acquire(fileName)) {
                Path switchableFilePath = getFilePathSwitchable(localDirectory, fileName);
                if (cacheFromRemote) {
                    CachedIndexInput current = fileCache.getIfPresentAndIncRef(switchableFilePath);
                    if (current != null) {
                        // Keep this temporary reference until openInput acquires and releases its lookup reference.
                        return;
                    }
                } else {
                    ensureNoCurrentFileOwner(fileName, "publish local file");
                }
                unregisterDemotionCandidate(fileName);
                CachedSwitchableIndexInput cachedReplacement = newCachedSwitchableIndexInput(fileName, switchableFilePath, cacheFromRemote);
                SwitchableIndexInput replacement = (SwitchableIndexInput) cachedReplacement.getIndexInput();
                fileCache.put(switchableFilePath, cachedReplacement);
                fullFileOwners.put(fileName, new WeakReference<>(replacement));
            }
        } finally {
            lifecycleGate.readLock().unlock();
        }
    }

    protected CachedSwitchableIndexInput newCachedSwitchableIndexInput(String fileName, Path switchableFilePath, boolean cacheFromRemote)
        throws IOException {
        return new CachedSwitchableIndexInput(
            new SwitchableIndexInput(
                "SwitchableIndexInput (path=" + closedSafeFilePath(fileName) + ")",
                fileName,
                closedSafeFilePath(fileName),
                switchableFilePath,
                fileCache,
                DirectoryUtils.unwrapFSDirectory(localDirectory),
                remoteDirectory,
                transferManager,
                cacheFromRemote,
                threadPool,
                tieredStoragePrefetchSettingsSupplier
            )
        );
    }

    private SwitchableIndexInput currentUploadedIncarnation(String file) {
        final SwitchableIndexInput owner;
        try {
            owner = currentFullFileOwner(file);
        } catch (IOException | RuntimeException e) {
            logger.warn("Failed to resolve the current full-file owner for [{}], keeping it local", file, e);
            return null;
        }
        if (owner == null || owner.hasSwitchedToRemote()) {
            return null;
        }
        RemoteSegmentStoreDirectory.UploadedSegmentMetadata uploaded = remoteDirectory.getSegmentsUploadedToRemoteStore().get(file);
        if (uploaded == null) {
            return null;
        }
        try {
            return isCurrentUploadedIncarnation(file, uploaded) ? owner : null;
        } catch (IOException | RuntimeException e) {
            logger.warn("Failed to verify the uploaded incarnation of [{}], keeping it local", file, e);
            return null;
        }
    }

    protected boolean isCurrentUploadedIncarnation(String file, RemoteSegmentStoreDirectory.UploadedSegmentMetadata uploaded)
        throws IOException {
        return uploaded.getChecksum().equals(getChecksumOfLocalFile(file));
    }

    private boolean tryRegisterDemotionCandidate(String file) {
        if (demotionRegistrations.containsKey(file)) {
            return true;
        }
        Path switchablePath = getFilePathSwitchable(localDirectory, file);
        CachedIndexInput cachedInput = fileCache.getIfPresentAndIncRef(switchablePath);
        if (cachedInput == null) {
            logger.warn("Failed to register full file for demotion because the switchable entry is missing [{}]", file);
            return false;
        }
        FileCacheDemotionController.Registration registration = null;
        try {
            IndexInput indexInput = cachedInput.getIndexInput();
            if (indexInput instanceof SwitchableIndexInput && ((SwitchableIndexInput) indexInput).hasSwitchedToRemote()) {
                return false;
            }
            AtomicReference<FileCacheDemotionController.Registration> registrationRef = new AtomicReference<>();
            registration = demotionController.register(
                switchablePath,
                cachedInput,
                () -> isMergeInProgress(file),
                () -> demotionRegistrations.remove(file, registrationRef.get())
            );
            registrationRef.set(registration);
            demotionRegistrations.put(file, registration);
            registration.activate();
            return true;
        } catch (IOException | RuntimeException e) {
            if (registration != null) {
                registration.close();
                logger.warn("Failed to finish registering full file for demotion [" + file + "]", e);
                return true;
            }
            logger.warn("Failed to register full file for demotion [" + file + "]", e);
            return false;
        } finally {
            fileCache.decRef(switchablePath);
        }
    }

    private void switchFileToRemoteAndReleaseCreationReference(String file, SwitchableIndexInput owner) {
        try {
            switchFileToRemote(file);
        } finally {
            owner.releaseSwitchableCreationReference();
        }
    }

    private void removeSwitchableAndFullFileEntries(String file) throws IOException {
        SwitchableIndexInput owner = currentFullFileOwner(file);
        boolean releaseFullFileReference = owner == null || owner.retireFullFile();
        RuntimeException failure = null;
        try {
            releaseAndRemove(closedSafeSwitchablePath(file));
        } catch (RuntimeException e) {
            failure = e;
        }
        try {
            if (releaseFullFileReference) {
                fileCache.decRef(closedSafeFilePath(file));
            }
            fileCache.remove(closedSafeFilePath(file));
        } catch (RuntimeException e) {
            failure = ExceptionsHelper.useOrSuppress(failure, e);
        }
        if (failure != null) {
            throw failure;
        }
    }

    private void releaseAndRemove(Path path) {
        fileCache.decRef(path);
        fileCache.remove(path);
    }

    private Releasable acquireFileLocks(String firstFile, String secondFile) {
        if (firstFile.equals(secondFile)) {
            return fileLocks.acquire(firstFile);
        }
        String lowerFile = firstFile.compareTo(secondFile) < 0 ? firstFile : secondFile;
        String higherFile = firstFile.compareTo(secondFile) < 0 ? secondFile : firstFile;
        Releasable lowerLock = fileLocks.acquire(lowerFile);
        final Releasable higherLock;
        try {
            higherLock = fileLocks.acquire(higherFile);
        } catch (RuntimeException | Error e) {
            lowerLock.close();
            throw e;
        }
        return () -> {
            try {
                higherLock.close();
            } finally {
                lowerLock.close();
            }
        };
    }

    private SwitchableIndexInput currentFullFileOwner(String file) throws IOException {
        WeakReference<SwitchableIndexInput> ownerReference = fullFileOwners.get(file);
        SwitchableIndexInput owner = ownerReference == null ? null : ownerReference.get();
        if (owner != null) {
            return owner;
        }
        Path path = closedSafeSwitchablePath(file);
        CachedIndexInput cachedInput = fileCache.getIfPresentAndIncRef(path);
        if (cachedInput == null) {
            return null;
        }
        try {
            return (SwitchableIndexInput) cachedInput.getIndexInput();
        } finally {
            fileCache.decRef(path);
        }
    }

    private void ensureNoCurrentFileOwner(String file, String operation) throws IOException {
        if (currentFullFileOwner(file) != null) {
            throw new IOException("Cannot " + operation + " while a live file owner exists for [" + file + "]");
        }
    }

    private void retireFullFile(String file) throws IOException {
        SwitchableIndexInput owner = currentFullFileOwner(file);
        if (owner != null) {
            owner.retireFullFile();
        }
    }

    private Path closedSafeFilePath(String file) {
        return localDirectoryPath.resolve(file);
    }

    private Path closedSafeSwitchablePath(String file) {
        return localDirectoryPath.resolve(file + DirectoryUtils.SWITCHABLE_PREFIX);
    }

    private void unregisterDemotionCandidate(String file) {
        FileCacheDemotionController.Registration registration = demotionRegistrations.remove(file);
        if (registration != null) {
            registration.close();
        }
    }

    private void ensureLifecycleOpen(String operation) {
        if (closing) {
            throw new AlreadyClosedException("Directory is closed, cannot " + operation);
        }
    }

    private boolean isDemotionCandidate(String file) {
        return file.startsWith(SEGMENTS) == false
            && FileTypeUtils.isTempFile(file) == false
            && FileTypeUtils.isCorruptedFile(file) == false;
    }

    private boolean isMergeInProgress(String file) {
        try {
            return mergingSegmentPredicate.test(IndexFileNames.parseSegmentName(file));
        } catch (RuntimeException e) {
            logger.warn("Failed to check active merge state for [{}]; retaining the full file", file, e);
            return true;
        }
    }

    private static void rethrowCloseFailure(Exception failure) throws IOException {
        if (failure instanceof IOException ioException) {
            throw ioException;
        }
        if (failure instanceof RuntimeException runtimeException) {
            throw runtimeException;
        }
        if (failure != null) {
            throw new IOException(failure);
        }
    }

    /**
     * Unwraps {@link FilterDirectory} layers to find a {@link TieredDirectory}, or returns {@code null}.
     */
    public static TieredDirectory tryUnwrap(Directory directory) {
        Directory current = directory;
        while (current != null) {
            if (current instanceof TieredDirectory tieredDirectory) {
                return tieredDirectory;
            }
            if (current instanceof FilterDirectory filterDirectory) {
                current = filterDirectory.getDelegate();
            } else {
                return null;
            }
        }
        return null;
    }
}
