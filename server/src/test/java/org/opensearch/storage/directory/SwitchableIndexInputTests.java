/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.storage.directory;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.FilterIndexInput;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.opensearch.common.lucene.store.InputStreamIndexInput;
import org.opensearch.common.util.concurrent.OpenSearchExecutors;
import org.opensearch.index.store.remote.file.CleanerDaemonThreadLeakFilter;
import org.opensearch.index.store.remote.filecache.CachedIndexInput;
import org.opensearch.index.store.remote.filecache.FileCache;
import org.opensearch.index.store.remote.filecache.FileCacheFactory;
import org.opensearch.index.store.remote.filecache.FullFileCachedIndexInput;
import org.opensearch.index.store.remote.utils.TransferManager;
import org.opensearch.storage.indexinput.CachedSwitchableIndexInput;
import org.opensearch.storage.indexinput.SwitchableIndexInput;
import org.opensearch.storage.indexinput.SwitchableIndexInputWrapper;
import org.opensearch.storage.prefetch.TieredStoragePrefetchSettings;
import org.opensearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.opensearch.index.store.remote.utils.FileTypeUtils.BLOCK_FILE_IDENTIFIER;
import static org.opensearch.storage.utils.DirectoryUtils.getFilePath;
import static org.opensearch.storage.utils.DirectoryUtils.getFilePathSwitchable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/**
 * Tests for {@link SwitchableIndexInput}.
 */
@ThreadLeakFilters(filters = CleanerDaemonThreadLeakFilter.class)
public class SwitchableIndexInputTests extends TieredStorageBaseTestCase {

    FSDirectory localDirectory;
    FileCache fileCache;
    TransferManager transferManager;
    private static final String FILE_NAME = "_0.si";
    private static final String FILE_NAME_BLOCK = "_0.si_block_0";

    private static final Supplier<TieredStoragePrefetchSettings> MOCK_PREFETCH_SETTINGS_SUPPLIER = () -> {
        TieredStoragePrefetchSettings settings = mock(TieredStoragePrefetchSettings.class);
        when(settings.getReadAheadBlockCount()).thenReturn(TieredStoragePrefetchSettings.DEFAULT_READ_AHEAD_BLOCK_COUNT);
        when(settings.getReadAheadEnableFileFormats()).thenReturn(TieredStoragePrefetchSettings.READ_AHEAD_ENABLE_FILE_FORMATS);
        when(settings.isStoredFieldsPrefetchEnabled()).thenReturn(true);
        return settings;
    };

    @Before
    public void setup() throws IOException {
        setupRemoteSegmentStoreDirectory();
        populateMetadata();
        remoteSegmentStoreDirectory.init();
        populateData();
        localDirectory = FSDirectory.open(createTempDir());
        syncLocalAndRemoteForFile(localDirectory, FILE_NAME);
        int concurrencyLevel = randomIntBetween(1, 2);
        fileCache = FileCacheFactory.createConcurrentLRUFileCache(FILE_CACHE_CAPACITY, concurrencyLevel);
        when(threadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(OpenSearchExecutors.newDirectExecutorService());
        transferManager = new TransferManager(
            (name, position, length) -> new InputStreamIndexInput(
                this.remoteSegmentStoreDirectory.openBlockInput(name, position, length, IOContext.DEFAULT),
                length
            ),
            fileCache,
            threadPool
        );
    }

    @After
    public void tearDown() throws Exception {
        if (fileCache != null) {
            fileCache.clear();
        }
        if (localDirectory != null) {
            localDirectory.close();
        }
        super.tearDown();
    }

    public void testSwitchableIndexInputLocal() throws IOException {
        assertNull(getFileCacheEntry(FILE_NAME));

        SwitchableIndexInput switchableIndexInput = new TestSwitchableIndexInput();

        CachedIndexInput cachedIndexInput = getFileCacheEntry(FILE_NAME);
        assertNotNull(cachedIndexInput);

        IndexInput indexInput = cachedIndexInput.getIndexInput();
        assertTrue(indexInput instanceof FullFileCachedIndexInput);
        assertFalse(switchableIndexInput.isCachedFromRemote());

        IndexInput localIndexInput = localDirectory.openInput(FILE_NAME, IOContext.DEFAULT);
        assertEquals(switchableIndexInput.length(), localIndexInput.length());
        assertEquals(switchableIndexInput.getFilePointer(), localIndexInput.getFilePointer());
        assertEquals(switchableIndexInput.readByte(), localIndexInput.readByte());
        localIndexInput.close();

        testCloneSliceRefCounting(switchableIndexInput, FILE_NAME);
    }

    public void testSwitchableIndexInputRemote() throws IOException {
        populateData();

        assertNull(getFileCacheEntry(FILE_NAME_BLOCK));

        SwitchableIndexInput switchableIndexInput = new TestSwitchableIndexInput(fileCache, transferManager, true);

        CachedIndexInput cachedIndexInput = getFileCacheEntry(FILE_NAME_BLOCK);
        assertNull(cachedIndexInput);

        SwitchableIndexInput switchableIndexInput1 = switchableIndexInput.clone();
        byte b0 = switchableIndexInput1.readByte();

        cachedIndexInput = getFileCacheEntry(FILE_NAME_BLOCK);
        assertNotNull(cachedIndexInput);

        assertTrue(switchableIndexInput.isCachedFromRemote());

        IndexInput remoteIndexInput = remoteSegmentStoreDirectory.openInput(FILE_NAME, IOContext.DEFAULT);
        byte b1 = remoteIndexInput.readByte();
        assertEquals(switchableIndexInput1.length(), remoteIndexInput.length());
        assertEquals(switchableIndexInput1.getFilePointer(), remoteIndexInput.getFilePointer());
        assertEquals(b0, b1);
        remoteIndexInput.close();

        switchableIndexInput1.close();

        testCloneSliceRefCounting(switchableIndexInput, FILE_NAME_BLOCK);
    }

    public void testCleanerRemainsRegisteredAfterCloseFailure() throws IOException {
        Path switchablePath = getFilePathSwitchable(localDirectory, FILE_NAME);
        CachedIndexInput cachedInput = mock(CachedIndexInput.class);
        when(cachedInput.length()).thenReturn(0L);
        fileCache.put(switchablePath, cachedInput);

        SwitchableIndexInput root = new TestSwitchableIndexInput();
        SwitchableIndexInput owner = spy(root.clone());
        fileCache.decRef(switchablePath);
        assertEquals(1, (int) fileCache.getRef(switchablePath));

        AtomicInteger closeAttempts = new AtomicInteger();
        doAnswer(invocation -> {
            if (closeAttempts.incrementAndGet() <= 2) {
                throw new IOException("simulated close failure");
            }
            return invocation.callRealMethod();
        }).when(owner).close();
        SwitchableIndexInputWrapper wrapper = new SwitchableIndexInputWrapper("wrapper", owner);

        expectThrows(IOException.class, wrapper::close);
        assertEquals(1, closeAttempts.get());
        assertEquals(1, (int) fileCache.getRef(switchablePath));
        expectThrows(IOException.class, wrapper::close);
        assertEquals(2, closeAttempts.get());
        assertEquals(1, (int) fileCache.getRef(switchablePath));

        wrapper.close();
        assertEquals(4, closeAttempts.get());
        assertEquals(0, (int) fileCache.getRef(switchablePath));
        root.close();
    }

    public void testSwitchToRemote() throws IOException {
        SwitchableIndexInput switchableIndexInput = new TestSwitchableIndexInput();

        SwitchableIndexInput clonedIndexInput = switchableIndexInput.clone();
        SwitchableIndexInput slicedIndexInput = switchableIndexInput.slice("slice", 0, switchableIndexInput.length());

        assertFalse(switchableIndexInput.hasSwitchedToRemote());
        assertFalse(clonedIndexInput.hasSwitchedToRemote());
        assertFalse(slicedIndexInput.hasSwitchedToRemote());
        assertNotNull(getFileCacheEntry(FILE_NAME));
        assertNull(getFileCacheEntry(FILE_NAME_BLOCK));

        long filePointerBeforeSwitching = switchableIndexInput.getFilePointer();
        clonedIndexInput.seek(100L);
        slicedIndexInput.seek(200L);
        switchableIndexInput.switchToRemote();
        long filePointerAfterSwitching = switchableIndexInput.getFilePointer();

        assertTrue(switchableIndexInput.hasSwitchedToRemote());
        assertTrue(clonedIndexInput.hasSwitchedToRemote());
        assertTrue(slicedIndexInput.hasSwitchedToRemote());
        assertNull(getFileCacheEntry(FILE_NAME));
        assertNull("Switching must not fetch a remote block", getFileCacheEntry(FILE_NAME_BLOCK));
        assertEquals(100L, clonedIndexInput.getFilePointer());
        assertEquals(200L, slicedIndexInput.getFilePointer());

        clonedIndexInput.readByte();
        assertNotNull(getFileCacheEntry(FILE_NAME_BLOCK));

        assertEquals(filePointerAfterSwitching, filePointerBeforeSwitching);
        assertEquals(101L, clonedIndexInput.getFilePointer());
    }

    public void testPartialSwitchFailureCanRetry() throws IOException {
        FailingSwitchableIndexInput switchableIndexInput = new FailingSwitchableIndexInput();
        SwitchableIndexInput firstOwner = switchableIndexInput.clone();
        SwitchableIndexInput descendant = firstOwner.clone();
        SwitchableIndexInput secondOwner = switchableIndexInput.clone();

        expectThrows(IOException.class, switchableIndexInput::switchToRemote);

        assertFalse(switchableIndexInput.hasSwitchedToRemote());
        assertTrue("non-owning descendants must switch before an owner can close their local delegate", descendant.hasSwitchedToRemote());
        assertFalse(firstOwner.hasSwitchedToRemote());
        assertFalse(secondOwner.hasSwitchedToRemote());
        assertNotNull(getFileCacheEntry(FILE_NAME));

        switchableIndexInput.switchToRemote();

        assertTrue(switchableIndexInput.hasSwitchedToRemote());
        assertTrue(firstOwner.hasSwitchedToRemote());
        assertTrue(descendant.hasSwitchedToRemote());
        assertTrue(secondOwner.hasSwitchedToRemote());
        assertNull(getFileCacheEntry(FILE_NAME));

        descendant.close();
        firstOwner.close();
        secondOwner.close();
        switchableIndexInput.close();
    }

    public void testRemoteFetchFailureOccursOnFirstCloneReadAfterLazySwitch() throws IOException {
        TransferManager unavailableTransferManager = new TransferManager((name, position, length) -> {
            throw new IOException("simulated remote fetch failure");
        }, fileCache, threadPool);
        SwitchableIndexInput switchableIndexInput = new TestSwitchableIndexInput(fileCache, unavailableTransferManager, false);

        SwitchableIndexInput clone = switchableIndexInput.clone();
        clone.seek(10L);
        switchableIndexInput.switchToRemote();

        assertTrue(switchableIndexInput.hasCompletedSwitchToRemote());
        assertTrue(clone.hasSwitchedToRemote());
        assertEquals(10L, clone.getFilePointer());
        assertNull(getFileCacheEntry(FILE_NAME));
        expectThrows(IOException.class, clone::readByte);
        clone.close();
        switchableIndexInput.close();
    }

    public void testSwitchCleanupRunsOutsideReaderLocks() throws IOException {
        CleanupTrackingSwitchableIndexInput switchableIndexInput = new CleanupTrackingSwitchableIndexInput();

        switchableIndexInput.switchToRemote();

        assertTrue(switchableIndexInput.localCloseOutsideLocks.get());
        assertTrue(switchableIndexInput.fullRemoveOutsideLocks.get());
        assertNull(getFileCacheEntry(FILE_NAME));
        switchableIndexInput.close();
    }

    public void testDeferredLocalCloseFailureRetriesCleanup() throws IOException {
        FailingCleanupSwitchableIndexInput switchableIndexInput = new FailingCleanupSwitchableIndexInput(true);

        expectThrows(IOException.class, switchableIndexInput::switchToRemote);
        assertTrue(switchableIndexInput.hasSwitchedToRemote());
        assertNotNull(getFileCacheEntry(FILE_NAME));

        switchableIndexInput.switchToRemote();

        assertNull(getFileCacheEntry(FILE_NAME));
        switchableIndexInput.close();
    }

    public void testCloseFailureRetriesCleanup() throws IOException {
        FailingCleanupSwitchableIndexInput switchableIndexInput = new FailingCleanupSwitchableIndexInput(true);

        expectThrows(IOException.class, switchableIndexInput::close);
        assertEquals(1, switchableIndexInput.localCloseAttempts.get());

        switchableIndexInput.close();
        assertEquals(2, switchableIndexInput.localCloseAttempts.get());

        switchableIndexInput.close();
        assertEquals(2, switchableIndexInput.localCloseAttempts.get());
    }

    public void testCachedSwitchableCloseFailureRetriesCleanup() throws Exception {
        FailingCleanupSwitchableIndexInput switchableIndexInput = new FailingCleanupSwitchableIndexInput(true);
        CachedSwitchableIndexInput cachedInput = new CachedSwitchableIndexInput(switchableIndexInput);
        expectThrows(IOException.class, cachedInput::close);
        assertFalse(cachedInput.isClosed());
        cachedInput.close();
        assertTrue(cachedInput.isClosed());
    }

    public void testConcurrentCloseReleasesSwitchableReferenceOnce() throws Exception {
        Path switchablePath = getFilePathSwitchable(localDirectory, FILE_NAME);
        CachedIndexInput cachedInput = mock(CachedIndexInput.class);
        when(cachedInput.length()).thenReturn(0L);
        fileCache.put(switchablePath, cachedInput);

        SwitchableIndexInput root = new TestSwitchableIndexInput();
        SwitchableIndexInput owner = root.clone();
        fileCache.decRef(switchablePath);
        root.switchToRemote();
        assertEquals(1, (int) fileCache.getRef(switchablePath));

        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            var first = executor.submit(() -> {
                start.await();
                owner.close();
                return null;
            });
            var second = executor.submit(() -> {
                start.await();
                owner.close();
                return null;
            });
            start.countDown();
            first.get(5, TimeUnit.SECONDS);
            second.get(5, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }

        assertEquals(0, (int) fileCache.getRef(switchablePath));
        root.close();
    }

    public void testCloneAndSliceAcquireReferenceOutsideObjectLock() throws IOException {
        FileCache trackedFileCache = spy(fileCache);
        Path switchablePath = getFilePathSwitchable(localDirectory, FILE_NAME);
        Path fullFilePath = getFilePath(localDirectory, FILE_NAME);
        CachedIndexInput cachedInput = mock(CachedIndexInput.class);
        when(cachedInput.length()).thenReturn(0L);
        trackedFileCache.put(switchablePath, cachedInput);

        MockSwitchableIndexInput switchableIndexInput = new MockSwitchableIndexInput(trackedFileCache, false);
        List<Path> incRefPaths = Collections.synchronizedList(new ArrayList<>());
        doAnswer(invocation -> {
            assertFalse(switchableIndexInput.getObjectLock().isHeldByCurrentThread());
            incRefPaths.add(invocation.getArgument(0));
            return invocation.callRealMethod();
        }).when(trackedFileCache).incRef(any(Path.class));

        IndexInput clone = switchableIndexInput.clone();
        clone.close();
        IndexInput slice = switchableIndexInput.slice("slice", 0L, switchableIndexInput.length());
        slice.close();
        switchableIndexInput.close();

        assertTrue(incRefPaths.contains(switchablePath));
        assertTrue(incRefPaths.contains(fullFilePath));
    }

    public void testConcurrentCreationReferenceReleasePreservesReaderReference() throws Exception {
        Path switchablePath = getFilePathSwitchable(localDirectory, FILE_NAME);
        SwitchableIndexInput root = new TestSwitchableIndexInput();
        fileCache.put(switchablePath, new CachedSwitchableIndexInput(root));
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        try (IndexInput reader = root.clone()) {
            assertEquals(2, (int) fileCache.getRef(switchablePath));
            var first = executor.submit(() -> {
                start.await();
                root.releaseSwitchableCreationReference();
                return null;
            });
            var second = executor.submit(() -> {
                start.await();
                root.releaseSwitchableCreationReference();
                return null;
            });
            start.countDown();
            first.get(5, TimeUnit.SECONDS);
            second.get(5, TimeUnit.SECONDS);
            assertEquals(1, (int) fileCache.getRef(switchablePath));
            reader.readByte();
        } finally {
            executor.shutdownNow();
            root.close();
        }
        assertEquals(0, (int) fileCache.getRef(switchablePath));
    }

    public void testCloneRollsBackReferencesWhenCloseWinsObjectLock() throws IOException {
        assertChildCreationRollsBackReferencesOnClose(SwitchableIndexInput::clone);
    }

    public void testSliceRollsBackReferencesWhenCloseWinsObjectLock() throws IOException {
        assertChildCreationRollsBackReferencesOnClose(input -> input.slice("slice", 0L, 1L));
    }

    private void assertChildCreationRollsBackReferencesOnClose(Function<SwitchableIndexInput, IndexInput> childOperation)
        throws IOException {
        Path switchablePath = getFilePathSwitchable(localDirectory, FILE_NAME);
        Path fullFilePath = getFilePath(localDirectory, FILE_NAME);
        CachedIndexInput cachedInput = mock(CachedIndexInput.class);
        when(cachedInput.length()).thenReturn(0L);
        fileCache.put(switchablePath, cachedInput);

        MockSwitchableIndexInput switchableIndexInput = new MockSwitchableIndexInput();
        int switchableRefs = fileCache.getRef(switchablePath);
        int fullFileRefs = fileCache.getRef(fullFilePath);
        switchableIndexInput.getObjectLock().runOnceBeforeLock(() -> {
            try {
                switchableIndexInput.close();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });

        expectThrows(AlreadyClosedException.class, () -> childOperation.apply(switchableIndexInput));

        assertEquals(switchableRefs, (int) fileCache.getRef(switchablePath));
        assertEquals(fullFileRefs, (int) fileCache.getRef(fullFilePath));
    }

    public void testCloneReportsCloseOfCapturedLocalDelegate() throws IOException {
        assertChildCreationAfterDelegateCloseThrowsAlreadyClosed(SwitchableIndexInput::clone);
    }

    public void testSliceReportsCloseOfCapturedLocalDelegate() throws IOException {
        assertChildCreationAfterDelegateCloseThrowsAlreadyClosed(input -> input.slice("slice", 0L, 1L));
    }

    public void testCloneRollbackSuppressesChildCloseFailure() throws IOException {
        assertChildCreationRollbackSuppressesChildCloseFailure(SwitchableIndexInput::clone);
    }

    public void testSliceRollbackSuppressesChildCloseFailure() throws IOException {
        assertChildCreationRollbackSuppressesChildCloseFailure(input -> input.slice("slice", 0L, 1L));
    }

    private void assertChildCreationRollbackSuppressesChildCloseFailure(Function<SwitchableIndexInput, IndexInput> childOperation)
        throws IOException {
        Path switchablePath = getFilePathSwitchable(localDirectory, FILE_NAME);
        CachedIndexInput cachedInput = mock(CachedIndexInput.class);
        when(cachedInput.length()).thenReturn(0L);
        fileCache.put(switchablePath, cachedInput);

        FailingChildCloseSwitchableIndexInput switchableIndexInput = new FailingChildCloseSwitchableIndexInput();
        int switchableRefs = fileCache.getRef(switchablePath);

        AlreadyClosedException failure = expectThrows(AlreadyClosedException.class, () -> childOperation.apply(switchableIndexInput));

        assertEquals(1, failure.getSuppressed().length);
        assertEquals("simulated child close failure", failure.getSuppressed()[0].getMessage());
        assertEquals(switchableRefs, (int) fileCache.getRef(switchablePath));
    }

    private void assertChildCreationAfterDelegateCloseThrowsAlreadyClosed(Function<SwitchableIndexInput, IndexInput> childOperation)
        throws IOException {
        Path switchablePath = getFilePathSwitchable(localDirectory, FILE_NAME);
        Path fullFilePath = getFilePath(localDirectory, FILE_NAME);
        CachedIndexInput cachedInput = mock(CachedIndexInput.class);
        when(cachedInput.length()).thenReturn(0L);
        fileCache.put(switchablePath, cachedInput);

        CloseDuringChildCreationSwitchableIndexInput switchableIndexInput = new CloseDuringChildCreationSwitchableIndexInput();
        int switchableRefs = fileCache.getRef(switchablePath);
        int fullFileRefs = fileCache.getRef(fullFilePath);

        expectThrows(AlreadyClosedException.class, () -> childOperation.apply(switchableIndexInput));

        assertTrue(switchableIndexInput.closedDuringChildCreation());
        assertEquals(switchableRefs, (int) fileCache.getRef(switchablePath));
        assertEquals(fullFileRefs, (int) fileCache.getRef(fullFilePath));
    }

    public void testCloneRollbackSuppressesReferenceReleaseFailure() throws IOException {
        FileCache trackedFileCache = spy(fileCache);
        Path switchablePath = getFilePathSwitchable(localDirectory, FILE_NAME);
        CachedIndexInput cachedInput = mock(CachedIndexInput.class);
        when(cachedInput.length()).thenReturn(0L);
        trackedFileCache.put(switchablePath, cachedInput);

        MockSwitchableIndexInput switchableIndexInput = new MockSwitchableIndexInput(trackedFileCache, false);
        AtomicBoolean failReferenceRelease = new AtomicBoolean();
        doAnswer(invocation -> {
            if (failReferenceRelease.get() && switchablePath.equals(invocation.getArgument(0))) {
                throw new IllegalStateException("simulated reference release failure");
            }
            return invocation.callRealMethod();
        }).when(trackedFileCache).decRef(any(Path.class));

        switchableIndexInput.getObjectLock().runOnceBeforeLock(() -> {
            failReferenceRelease.set(true);
            try {
                switchableIndexInput.close();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });

        AlreadyClosedException failure = expectThrows(AlreadyClosedException.class, switchableIndexInput::clone);

        assertEquals(1, failure.getSuppressed().length);
        assertEquals("simulated reference release failure", failure.getSuppressed()[0].getMessage());
    }

    public void testReadAndPrefetchAfterCloseThrowAlreadyClosedException() throws IOException {
        SwitchableIndexInput switchableIndexInput = new TestSwitchableIndexInput();
        switchableIndexInput.switchToRemote();
        switchableIndexInput.close();

        expectThrows(AlreadyClosedException.class, switchableIndexInput::readByte);
        expectThrows(AlreadyClosedException.class, () -> switchableIndexInput.prefetch(0L, 1L));
    }

    public void testDeferredFullFileRemovalFailureRetriesCleanup() throws IOException {
        FailingCleanupSwitchableIndexInput switchableIndexInput = new FailingCleanupSwitchableIndexInput(false);

        expectThrows(IllegalStateException.class, switchableIndexInput::switchToRemote);
        assertTrue(switchableIndexInput.hasSwitchedToRemote());
        assertNotNull(getFileCacheEntry(FILE_NAME));

        switchableIndexInput.switchToRemote();

        assertNull(getFileCacheEntry(FILE_NAME));
        switchableIndexInput.close();
    }

    public void testCloseAfterCleanupFailureCompletesFullFileRemoval() throws IOException {
        FailingCleanupSwitchableIndexInput switchableIndexInput = new FailingCleanupSwitchableIndexInput(true);

        expectThrows(IOException.class, switchableIndexInput::switchToRemote);
        assertNotNull(getFileCacheEntry(FILE_NAME));

        switchableIndexInput.close();

        assertNull(getFileCacheEntry(FILE_NAME));
        assertTrue(switchableIndexInput.hasCompletedSwitchToRemote());
    }

    public void testCloseRacingDeferredCleanupClosesLocalInputOnce() throws Exception {
        BlockingCleanupSwitchableIndexInput switchableIndexInput = new BlockingCleanupSwitchableIndexInput();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            var switchFuture = executor.submit(() -> {
                switchableIndexInput.switchToRemote();
                return null;
            });
            assertTrue(switchableIndexInput.closeStarted.await(5, TimeUnit.SECONDS));

            AtomicReference<Thread> closeThread = new AtomicReference<>();
            AtomicBoolean closeReturned = new AtomicBoolean();
            CountDownLatch closeInvoked = new CountDownLatch(1);
            var closeFuture = executor.submit(() -> {
                closeThread.set(Thread.currentThread());
                closeInvoked.countDown();
                switchableIndexInput.close();
                closeReturned.set(true);
                return null;
            });
            assertTrue(closeInvoked.await(5, TimeUnit.SECONDS));
            assertBusy(() -> assertEquals(Thread.State.WAITING, closeThread.get().getState()));
            assertFalse(closeReturned.get());
            switchableIndexInput.allowClose.countDown();
            switchFuture.get(5, TimeUnit.SECONDS);
            closeFuture.get(5, TimeUnit.SECONDS);

            assertEquals(1, switchableIndexInput.closeCalls.get());
            assertNull(getFileCacheEntry(FILE_NAME));
        } finally {
            switchableIndexInput.allowClose.countDown();
            executor.shutdownNow();
        }
    }

    public void testCloseCanWinDeferredCleanupClaim() throws Exception {
        CloseWinningCleanupSwitchableIndexInput switchableIndexInput = new CloseWinningCleanupSwitchableIndexInput();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            var switchFuture = executor.submit(() -> {
                switchableIndexInput.switchToRemote();
                return null;
            });
            assertTrue(switchableIndexInput.beforeCleanup.await(5, TimeUnit.SECONDS));

            switchableIndexInput.close();
            switchableIndexInput.allowCleanup.countDown();
            switchFuture.get(5, TimeUnit.SECONDS);

            assertEquals(1, switchableIndexInput.closeCalls.get());
            assertTrue(switchableIndexInput.hasCompletedSwitchToRemote());
            assertNull(getFileCacheEntry(FILE_NAME));
        } finally {
            switchableIndexInput.allowCleanup.countDown();
            executor.shutdownNow();
        }
    }

    public void testCloseCompletesFullFileRemovalAfterLostCleanupClaim() throws Exception {
        LostClaimCleanupSwitchableIndexInput switchableIndexInput = new LostClaimCleanupSwitchableIndexInput();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            var switchFuture = executor.submit(() -> {
                switchableIndexInput.switchToRemote();
                return null;
            });
            assertTrue(switchableIndexInput.deferredCleanupReached.await(5, TimeUnit.SECONDS));

            var closeFuture = executor.submit(() -> {
                switchableIndexInput.close();
                return null;
            });
            assertTrue(switchableIndexInput.closeHoldsCleanupLock.await(5, TimeUnit.SECONDS));
            switchFuture.get(5, TimeUnit.SECONDS);

            assertFalse(switchableIndexInput.hasCompletedSwitchToRemote());
            assertNotNull(getFileCacheEntry(FILE_NAME));

            switchableIndexInput.allowCloseToFinish.countDown();
            closeFuture.get(5, TimeUnit.SECONDS);

            assertNull(getFileCacheEntry(FILE_NAME));
            assertTrue(switchableIndexInput.hasCompletedSwitchToRemote());
        } finally {
            switchableIndexInput.allowCloseToFinish.countDown();
            executor.shutdownNow();
        }
    }

    public void testCacheRemovalOfSwitchableEntryRunsFullFileCleanupAfterTheListenerReturns() throws Exception {
        FileCache singleSegmentCache = FileCacheFactory.createConcurrentLRUFileCache(FILE_CACHE_CAPACITY, 1);
        ExecutorService cleanupExecutor = Executors.newSingleThreadExecutor();
        when(threadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(cleanupExecutor);
        ListenerCleanupSwitchableIndexInput switchableIndexInput = new ListenerCleanupSwitchableIndexInput(singleSegmentCache);
        Path switchablePath = getFilePathSwitchable(localDirectory, FILE_NAME);
        Path fullFilePath = getFilePath(localDirectory, FILE_NAME);
        try {
            singleSegmentCache.put(switchablePath, new CachedSwitchableIndexInput(switchableIndexInput));
            expectThrows(IOException.class, switchableIndexInput::switchToRemote);

            Thread listenerThread = Thread.currentThread();
            singleSegmentCache.remove(switchablePath);
            switchableIndexInput.removalReturned.countDown();

            assertTrue(switchableIndexInput.removalCompleted.await(10, TimeUnit.SECONDS));
            assertTrue("The full file cleanup must not run inside the removal listener", switchableIndexInput.removalHadReturned);
            assertNotSame(listenerThread, switchableIndexInput.fullFileRemovalThread);
            assertNull(singleSegmentCache.get(fullFilePath));
        } finally {
            switchableIndexInput.removalReturned.countDown();
            cleanupExecutor.shutdownNow();
            singleSegmentCache.clear();
            when(threadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(OpenSearchExecutors.newDirectExecutorService());
        }
    }

    public void testRejectedDeferredCleanupKeepsTheFullFileEntryReclaimable() throws Exception {
        FileCache singleSegmentCache = FileCacheFactory.createConcurrentLRUFileCache(FILE_CACHE_CAPACITY, 1);
        doThrow(new RejectedExecutionException("simulated shutdown")).when(threadPool).executor(ThreadPool.Names.GENERIC);
        ListenerCleanupSwitchableIndexInput switchableIndexInput = new ListenerCleanupSwitchableIndexInput(singleSegmentCache);
        Path switchablePath = getFilePathSwitchable(localDirectory, FILE_NAME);
        Path fullFilePath = getFilePath(localDirectory, FILE_NAME);
        try {
            switchableIndexInput.removalReturned.countDown();
            CachedSwitchableIndexInput cachedSwitchable = new CachedSwitchableIndexInput(switchableIndexInput);
            singleSegmentCache.put(switchablePath, cachedSwitchable);
            expectThrows(IOException.class, switchableIndexInput::switchToRemote);

            cachedSwitchable.close();
            singleSegmentCache.remove(switchablePath);

            assertNull(switchableIndexInput.fullFileRemovalThread);
            assertNotNull(singleSegmentCache.get(fullFilePath));
            singleSegmentCache.decRef(fullFilePath);
            assertEquals(1, (int) singleSegmentCache.getRef(fullFilePath));

            singleSegmentCache.decRef(fullFilePath);
            singleSegmentCache.remove(fullFilePath);
            assertNull(singleSegmentCache.get(fullFilePath));
        } finally {
            singleSegmentCache.clear();
            doReturn(OpenSearchExecutors.newDirectExecutorService()).when(threadPool).executor(ThreadPool.Names.GENERIC);
        }
    }

    public void testCloneLosingCleanupClaimDefersFullFileRemovalUntilCloneCloses() throws Exception {
        BlockingCloneCleanupSwitchableIndexInput switchableIndexInput = new BlockingCloneCleanupSwitchableIndexInput();
        SwitchableIndexInput clone = switchableIndexInput.clone();
        Path fullFilePath = getFilePath(localDirectory, FILE_NAME);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            var closeFuture = executor.submit(() -> {
                awaitLatch(switchableIndexInput.deferredCleanupReached);
                clone.close();
                return null;
            });

            switchableIndexInput.switchToRemote();

            CachedIndexInput deferredEntry = getFileCacheEntry(FILE_NAME);
            assertNotNull(deferredEntry);
            assertFalse(switchableIndexInput.hasCompletedSwitchToRemote());

            switchableIndexInput.allowCloneClose.countDown();
            closeFuture.get(30, TimeUnit.SECONDS);

            assertTrue(switchableIndexInput.hasCompletedSwitchToRemote());
            assertNull(getFileCacheEntry(FILE_NAME));
            assertFalse(Files.exists(fullFilePath));
            switchableIndexInput.switchToRemote();
            assertTrue(switchableIndexInput.hasCompletedSwitchToRemote());
        } finally {
            switchableIndexInput.allowCloneClose.countDown();
            executor.shutdownNow();
            switchableIndexInput.close();
        }
    }

    public void testPrefetch() throws IOException {
        SwitchableIndexInput switchableIndexInput = new TestSwitchableIndexInput();

        switchableIndexInput.prefetch(0, 10);
        IndexInput indexInput = switchableIndexInput.getUnderlyingIndexInput();
        assertTrue(indexInput instanceof FullFileCachedIndexInput);
        switchableIndexInput.switchToRemote();
        assertTrue(switchableIndexInput.hasSwitchedToRemote());
        switchableIndexInput.prefetch(0, 10);
        indexInput = switchableIndexInput.getUnderlyingIndexInput();
        assertEquals("LazyBlockIndexInput", indexInput.getClass().getSimpleName());
    }

    public void testConcurrencySingleIndexInput() throws IOException, InterruptedException {
        MockSwitchableIndexInput switchableIndexInput = getMockSwitchableIndexInput();
        List<SwitchableIndexInput> indexInputs = new ArrayList<>();
        indexInputs.add(switchableIndexInput);
        final ExecutorService testRunner = Executors.newFixedThreadPool(8);
        try {
            InjectableLock objectLock = switchableIndexInput.getObjectLock();
            List<Consumer<SwitchableIndexInput>> operations = getOperationsToExecute();
            runOperationsConcurrently(testRunner, operations, indexInputs, 10, true);
            objectLock.setDelayEnabled(true);
            runOperationsConcurrently(testRunner, operations, indexInputs, 10, false);
            objectLock.setDelayEnabled(false);
        } finally {
            assertTrue(terminate(testRunner));
        }
    }

    public void testConcurrencyMultipleIndexInput() throws IOException, InterruptedException {
        MockSwitchableIndexInput switchableIndexInput = getMockSwitchableIndexInput();
        SwitchableIndexInput clone1 = switchableIndexInput.clone();
        SwitchableIndexInput clone2 = clone1.clone();
        List<SwitchableIndexInput> indexInputs = new ArrayList<>();
        indexInputs.add(clone1);
        indexInputs.add(clone2);
        final ExecutorService testRunner = Executors.newFixedThreadPool(8);
        try {
            InjectableReadWriteLock sharedLock = switchableIndexInput.getSharedLock();
            List<Consumer<SwitchableIndexInput>> operations = getOperationsToExecute();
            runOperationsConcurrently(testRunner, operations, indexInputs, 10, true);
            sharedLock.setWriteDelayEnabled(true);
            runOperationsConcurrently(testRunner, operations, indexInputs, 10, false);
            sharedLock.setWriteDelayEnabled(false);
        } finally {
            assertTrue(terminate(testRunner));
        }
    }

    private void testCloneSliceRefCounting(SwitchableIndexInput switchableIndexInput, String fileName) throws IOException {
        IndexInput clonedIndexInput = switchableIndexInput.clone();
        IndexInput slicedIndexInput = switchableIndexInput.slice("slice", 0, switchableIndexInput.length());
        boolean isBlockFile = fileName.contains(BLOCK_FILE_IDENTIFIER);
        if (isBlockFile == false) {
            fileCache.prune();
        }
        long parentPointer = switchableIndexInput.getFilePointer();

        assertEquals(switchableIndexInput.getFilePointer(), clonedIndexInput.getFilePointer());
        assertEquals(slicedIndexInput.getFilePointer(), 0);

        if (isBlockFile) {
            clonedIndexInput.readByte();
            slicedIndexInput.readByte();
            fileCache.prune();
        } else {
            clonedIndexInput.seek(clonedIndexInput.getFilePointer() + 1);
            slicedIndexInput.seek(slicedIndexInput.getFilePointer() + 2);
        }

        assertNotEquals(switchableIndexInput.getFilePointer(), clonedIndexInput.getFilePointer());
        assertNotEquals(switchableIndexInput.getFilePointer(), slicedIndexInput.getFilePointer());
        assertEquals(switchableIndexInput.getFilePointer(), parentPointer);

        CachedIndexInput cachedIndexInput = getFileCacheEntry(fileName);
        assertNotNull(cachedIndexInput);

        clonedIndexInput.close();
        slicedIndexInput.close();

        cachedIndexInput = getFileCacheEntry(fileName);
        assertNotNull(cachedIndexInput);

        if (isBlockFile == false) {
            uploadToRemote(fileName);
        }

        fileCache.prune();

        cachedIndexInput = getFileCacheEntry(fileName);
        assertNull(cachedIndexInput);
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertTrue(latch.await(30, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static boolean awaitLatchQuietly(CountDownLatch latch) {
        try {
            return latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private CachedIndexInput getFileCacheEntry(String name) {
        Path path = getFilePath(localDirectory, name);
        CachedIndexInput cachedIndexInput = fileCache.get(path);
        fileCache.decRef(path);
        return cachedIndexInput;
    }

    private void uploadToRemote(String file) {
        fileCache.decRef(getFilePath(localDirectory, file));
        fileCache.decRef(getFilePathSwitchable(localDirectory, file));
    }

    private MockSwitchableIndexInput getMockSwitchableIndexInput() throws IOException {
        return new MockSwitchableIndexInput();
    }

    private Runnable createOperationRunner(
        CountDownLatch startTogether,
        Consumer<SwitchableIndexInput> operation,
        SwitchableIndexInput switchableIndexInput,
        CountDownLatch latch
    ) {
        return () -> {
            try {
                startTogether.await();
                operation.accept(switchableIndexInput);
            } catch (Exception e) {
                throw new AssertionError(e);
            } finally {
                latch.countDown();
            }
        };
    }

    private List<Consumer<SwitchableIndexInput>> getOperationsToExecute() {
        List<Consumer<SwitchableIndexInput>> operations = new ArrayList<>();
        operations.add(SwitchableIndexInput::getFilePointer);
        operations.add(SwitchableIndexInput::clone);
        operations.add(SwitchableIndexInput::length);
        operations.add(indexInput -> {
            try {
                indexInput.switchToRemote();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
        operations.add(indexInput -> {
            try {
                indexInput.readByte();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
        return operations;
    }

    private void runOperationsConcurrently(
        ExecutorService testRunner,
        List<Consumer<SwitchableIndexInput>> operations,
        List<SwitchableIndexInput> indexInputs,
        int numTimesToExecute,
        boolean shouldComplete
    ) throws InterruptedException {
        for (int i = 0; i <= numTimesToExecute; i++) {
            CountDownLatch latch = new CountDownLatch(indexInputs.size() * operations.size());
            CountDownLatch startTogether = new CountDownLatch(1);
            for (Consumer<SwitchableIndexInput> operation : operations) {
                for (SwitchableIndexInput indexInput : indexInputs) {
                    testRunner.submit(createOperationRunner(startTogether, operation, indexInput, latch));
                }
            }
            startTogether.countDown();
            assertEquals(shouldComplete, latch.await(5, TimeUnit.SECONDS));
        }
    }

    private class TestSwitchableIndexInput extends SwitchableIndexInput {

        private TestSwitchableIndexInput() throws IOException {
            this(fileCache, transferManager, false);
        }

        private TestSwitchableIndexInput(FileCache cache, TransferManager transfers, boolean cacheFromRemote) throws IOException {
            super(
                "switchable",
                FILE_NAME,
                getFilePath(localDirectory, FILE_NAME),
                getFilePathSwitchable(localDirectory, FILE_NAME),
                cache,
                localDirectory,
                remoteSegmentStoreDirectory,
                transfers,
                cacheFromRemote,
                threadPool,
                MOCK_PREFETCH_SETTINGS_SUPPLIER
            );
        }
    }

    private class MockSwitchableIndexInput extends TestSwitchableIndexInput {

        private MockSwitchableIndexInput() throws IOException {
            this(fileCache, false);
        }

        private MockSwitchableIndexInput(FileCache cache, boolean cacheFromRemote) throws IOException {
            super(cache, transferManager, cacheFromRemote);
            sharedLock = new InjectableReadWriteLock(sharedLock);
            objectLock = new InjectableLock(objectLock);
        }

        InjectableReadWriteLock getSharedLock() {
            return (InjectableReadWriteLock) sharedLock;
        }

        InjectableLock getObjectLock() {
            return (InjectableLock) objectLock;
        }
    }

    private class CloseDuringChildCreationSwitchableIndexInput extends MockSwitchableIndexInput {
        private final AtomicBoolean closedDuringChildCreation = new AtomicBoolean();

        private CloseDuringChildCreationSwitchableIndexInput() throws IOException {}

        @Override
        protected IndexInput getLocalIndexInput() throws IOException {
            return new FilterIndexInput("close during child creation", super.getLocalIndexInput()) {
                @Override
                public IndexInput clone() {
                    closeReader();
                    return in.clone();
                }

                @Override
                public IndexInput slice(String sliceDescription, long offset, long length) throws IOException {
                    closeReader();
                    return in.slice(sliceDescription, offset, length);
                }
            };
        }

        private void closeReader() {
            if (closedDuringChildCreation.compareAndSet(false, true)) {
                try {
                    close();
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }

        private boolean closedDuringChildCreation() {
            return closedDuringChildCreation.get();
        }
    }

    private class FailingChildCloseSwitchableIndexInput extends MockSwitchableIndexInput {
        private final AtomicBoolean closedDuringChildCreation = new AtomicBoolean();

        private FailingChildCloseSwitchableIndexInput() throws IOException {}

        @Override
        protected IndexInput getLocalIndexInput() throws IOException {
            return new FilterIndexInput("failing child close", super.getLocalIndexInput()) {
                @Override
                public IndexInput clone() {
                    return closeReaderAfterChildCreation(failingCloseInput(in.clone()));
                }

                @Override
                public IndexInput slice(String sliceDescription, long offset, long length) throws IOException {
                    return closeReaderAfterChildCreation(failingCloseInput(in.slice(sliceDescription, offset, length)));
                }
            };
        }

        private IndexInput closeReaderAfterChildCreation(IndexInput child) {
            if (closedDuringChildCreation.compareAndSet(false, true)) {
                try {
                    close();
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
            return child;
        }

        private static IndexInput failingCloseInput(IndexInput child) {
            return new FilterIndexInput("failing close child", child) {
                @Override
                public void close() throws IOException {
                    throw new IOException("simulated child close failure");
                }
            };
        }
    }

    private class FailingSwitchableIndexInput extends TestSwitchableIndexInput {
        private boolean failOnce = true;

        private FailingSwitchableIndexInput() throws IOException {}

        @Override
        protected void beforeSwitchCloneToRemote(SwitchableIndexInput clone) throws IOException {
            if (failOnce && clone.ownsSwitchableRef()) {
                failOnce = false;
                throw new IOException("simulated first-generation owner switch failure");
            }
        }
    }

    private class ListenerCleanupSwitchableIndexInput extends TestSwitchableIndexInput {
        private final AtomicBoolean failLocalClose = new AtomicBoolean(true);
        private final CountDownLatch removalReturned = new CountDownLatch(1);
        private final CountDownLatch removalCompleted = new CountDownLatch(1);
        private volatile Thread fullFileRemovalThread;
        private volatile boolean removalHadReturned;

        private ListenerCleanupSwitchableIndexInput(FileCache cache) throws IOException {
            super(cache, transferManager, false);
        }

        @Override
        protected void closeLocalInput(IndexInput input) throws IOException {
            if (failLocalClose.compareAndSet(true, false)) {
                throw new IOException("simulated local close failure");
            }
            super.closeLocalInput(input);
        }

        @Override
        protected void removeFullFileFromCache() {
            fullFileRemovalThread = Thread.currentThread();
            removalHadReturned = awaitLatchQuietly(removalReturned);
            try {
                super.removeFullFileFromCache();
            } finally {
                removalCompleted.countDown();
            }
        }
    }

    private class CleanupTrackingSwitchableIndexInput extends TestSwitchableIndexInput {
        private final AtomicBoolean localCloseOutsideLocks = new AtomicBoolean();
        private final AtomicBoolean fullRemoveOutsideLocks = new AtomicBoolean();

        private CleanupTrackingSwitchableIndexInput() throws IOException {}

        @Override
        protected void closeLocalInput(IndexInput input) throws IOException {
            assertFalse(((ReentrantReadWriteLock) sharedLock).isWriteLockedByCurrentThread());
            assertFalse(((ReentrantLock) objectLock).isHeldByCurrentThread());
            localCloseOutsideLocks.set(true);
            super.closeLocalInput(input);
        }

        @Override
        protected void removeFullFileFromCache() {
            assertFalse(((ReentrantReadWriteLock) sharedLock).isWriteLockedByCurrentThread());
            assertFalse(((ReentrantLock) objectLock).isHeldByCurrentThread());
            fullRemoveOutsideLocks.set(true);
            super.removeFullFileFromCache();
        }
    }

    private class FailingCleanupSwitchableIndexInput extends TestSwitchableIndexInput {
        private final AtomicBoolean failLocalClose;
        private final AtomicBoolean failFullRemove;
        private final AtomicInteger localCloseAttempts = new AtomicInteger();

        private FailingCleanupSwitchableIndexInput(boolean failLocalClose) throws IOException {
            this.failLocalClose = new AtomicBoolean(failLocalClose);
            this.failFullRemove = new AtomicBoolean(failLocalClose == false);
        }

        @Override
        protected void closeLocalInput(IndexInput input) throws IOException {
            localCloseAttempts.incrementAndGet();
            if (failLocalClose.compareAndSet(true, false)) {
                throw new IOException("simulated local close failure");
            }
            super.closeLocalInput(input);
        }

        @Override
        protected void removeFullFileFromCache() {
            if (failFullRemove.compareAndSet(true, false)) {
                throw new IllegalStateException("simulated full-file removal failure");
            }
            super.removeFullFileFromCache();
        }
    }

    private class BlockingCleanupSwitchableIndexInput extends TestSwitchableIndexInput {
        private final CountDownLatch closeStarted = new CountDownLatch(1);
        private final CountDownLatch allowClose = new CountDownLatch(1);
        private final AtomicInteger closeCalls = new AtomicInteger();

        private BlockingCleanupSwitchableIndexInput() throws IOException {}

        @Override
        protected void closeLocalInput(IndexInput input) throws IOException {
            closeCalls.incrementAndGet();
            closeStarted.countDown();
            try {
                assertTrue(allowClose.await(30, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while waiting to close local input", e);
            }
            super.closeLocalInput(input);
        }
    }

    private class CloseWinningCleanupSwitchableIndexInput extends TestSwitchableIndexInput {
        private final CountDownLatch beforeCleanup = new CountDownLatch(1);
        private final CountDownLatch allowCleanup = new CountDownLatch(1);
        private final AtomicInteger closeCalls = new AtomicInteger();

        private CloseWinningCleanupSwitchableIndexInput() throws IOException {}

        @Override
        protected void beforeDeferredCleanup() {
            beforeCleanup.countDown();
            try {
                assertTrue(allowCleanup.await(5, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }

        @Override
        protected void closeLocalInput(IndexInput input) throws IOException {
            closeCalls.incrementAndGet();
            super.closeLocalInput(input);
        }
    }

    private class LostClaimCleanupSwitchableIndexInput extends TestSwitchableIndexInput {
        private final CountDownLatch deferredCleanupReached = new CountDownLatch(1);
        private final CountDownLatch closeHoldsCleanupLock = new CountDownLatch(1);
        private final CountDownLatch allowCloseToFinish = new CountDownLatch(1);

        private LostClaimCleanupSwitchableIndexInput() throws IOException {
            this(fileCache);
        }

        private LostClaimCleanupSwitchableIndexInput(FileCache cache) throws IOException {
            super(cache, transferManager, false);
        }

        @Override
        protected void beforeDeferredCleanup() {
            deferredCleanupReached.countDown();
            awaitLatch(closeHoldsCleanupLock);
        }

        @Override
        protected void closeLocalInput(IndexInput input) throws IOException {
            closeHoldsCleanupLock.countDown();
            awaitLatch(allowCloseToFinish);
            super.closeLocalInput(input);
        }
    }

    private class BlockingCloneCleanupSwitchableIndexInput extends TestSwitchableIndexInput {
        private final CountDownLatch deferredCleanupReached = new CountDownLatch(1);
        private final CountDownLatch cloneCloseStarted = new CountDownLatch(1);
        private final CountDownLatch allowCloneClose = new CountDownLatch(1);

        private BlockingCloneCleanupSwitchableIndexInput() throws IOException {}

        @Override
        protected IndexInput getLocalIndexInput() throws IOException {
            return new FilterIndexInput("blocking clone cleanup", super.getLocalIndexInput()) {
                @Override
                public IndexInput clone() {
                    return new FilterIndexInput("blocking clone cleanup child", in.clone()) {
                        @Override
                        public void close() throws IOException {
                            cloneCloseStarted.countDown();
                            awaitLatch(allowCloneClose);
                            super.close();
                        }
                    };
                }
            };
        }

        @Override
        protected void beforeDeferredCleanup() {
            deferredCleanupReached.countDown();
            awaitLatch(cloneCloseStarted);
        }
    }

    private static class InjectableLock implements Lock {
        private final Lock delegate;
        private final Object delayMonitor = new Object();
        private volatile boolean delayEnabled = false;
        private final AtomicReference<Runnable> beforeLock = new AtomicReference<>();

        public InjectableLock(Lock delegate) {
            this.delegate = delegate;
        }

        public void runOnceBeforeLock(Runnable action) {
            beforeLock.set(action);
        }

        public void setDelayEnabled(boolean enabled) {
            synchronized (delayMonitor) {
                delayEnabled = enabled;
                if (!enabled) {
                    delayMonitor.notifyAll();
                }
            }
        }

        private void maybeDelay() {
            synchronized (delayMonitor) {
                while (delayEnabled) {
                    try {
                        delayMonitor.wait();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException("Interrupted during delay", e);
                    }
                }
            }
        }

        @Override
        public void lock() {
            Runnable action = beforeLock.getAndSet(null);
            if (action != null) {
                action.run();
            }
            delegate.lock();
            maybeDelay();
        }

        @Override
        public void lockInterruptibly() throws InterruptedException {
            delegate.lockInterruptibly();
        }

        @Override
        public boolean tryLock() {
            return delegate.tryLock();
        }

        @Override
        public boolean tryLock(long time, java.util.concurrent.TimeUnit unit) throws InterruptedException {
            return delegate.tryLock(time, unit);
        }

        @Override
        public void unlock() {
            delegate.unlock();
        }

        @Override
        public Condition newCondition() {
            return delegate.newCondition();
        }

        private boolean isHeldByCurrentThread() {
            return delegate instanceof ReentrantLock && ((ReentrantLock) delegate).isHeldByCurrentThread();
        }
    }

    private static class InjectableReadWriteLock implements ReadWriteLock {
        private final InjectableLock readLockWrapper;
        private final InjectableLock writeLockWrapper;

        public InjectableReadWriteLock(ReadWriteLock delegate) {
            this.readLockWrapper = new InjectableLock(delegate.readLock());
            this.writeLockWrapper = new InjectableLock(delegate.writeLock());
        }

        public void setWriteDelayEnabled(boolean enabled) {
            writeLockWrapper.setDelayEnabled(enabled);
        }

        @Override
        public Lock readLock() {
            return readLockWrapper;
        }

        @Override
        public Lock writeLock() {
            return writeLockWrapper;
        }
    }
}
