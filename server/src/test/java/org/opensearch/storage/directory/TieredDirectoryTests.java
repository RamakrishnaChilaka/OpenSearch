/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.storage.directory;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.FilterIndexInput;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.SuppressForbidden;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.lucene.store.ByteArrayIndexInput;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.KeyedLock;
import org.opensearch.common.util.concurrent.OpenSearchExecutors;
import org.opensearch.index.IndexModule;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.store.RemoteDirectory;
import org.opensearch.index.store.Store;
import org.opensearch.index.store.remote.file.CleanerDaemonThreadLeakFilter;
import org.opensearch.index.store.remote.filecache.CachedIndexInput;
import org.opensearch.index.store.remote.filecache.FileCache;
import org.opensearch.index.store.remote.filecache.FileCacheFactory;
import org.opensearch.index.store.remote.utils.FileTypeUtils;
import org.opensearch.index.store.remote.utils.cache.SegmentedCache;
import org.opensearch.indices.replication.common.ReplicationType;
import org.opensearch.plugins.IndexStorePlugin;
import org.opensearch.storage.common.tiering.TieringUtils;
import org.opensearch.storage.demotion.FileCacheDemotionController;
import org.opensearch.storage.demotion.FullFileDemotionSettings;
import org.opensearch.storage.indexinput.SwitchableIndexInput;
import org.opensearch.storage.indexinput.SwitchableIndexInputWrapper;
import org.opensearch.storage.prefetch.TieredStoragePrefetchSettings;
import org.opensearch.test.DummyShardLock;
import org.opensearch.test.IndexSettingsModule;
import org.opensearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.ref.Reference;
import java.lang.reflect.Field;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;

import static org.opensearch.storage.utils.DirectoryUtils.getFilePath;
import static org.opensearch.storage.utils.DirectoryUtils.getFilePathSwitchable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/**
 * Tests for {@link TieredDirectory}.
 */
@ThreadLeakFilters(filters = CleanerDaemonThreadLeakFilter.class)
public class TieredDirectoryTests extends TieredStorageBaseTestCase {

    private FileCache fileCache;
    private FSDirectory localDirectory;
    private TieredDirectory tieredDirectory;

    private static final String[] LOCAL_FILES = new String[] {
        "_1.cfe",
        "_1.cfe_block_0",
        "_1.cfe_block_1",
        "_2.cfe",
        "_0.cfe_block_7",
        "_0.cfs_block_7",
        "_x.abc_block_0",
        "temp_file.tmp" };
    private static final String FILE_PRESENT_LOCALLY = "_1.cfe";
    private static final String FILE_RENAMED = "_1_new.cfe";
    private static final String FILE_PRESENT_IN_REMOTE_ONLY = "_0.si";
    private static final String NON_EXISTENT_FILE = "non_existent_file";
    private static final String TEMP_FILE = "temp_file.tmp";

    @Before
    public void setup() throws IOException {
        setupRemoteSegmentStoreDirectory();
        populateMetadata();
        remoteSegmentStoreDirectory.init();
        localDirectory = FSDirectory.open(createTempDir());
        removeExtraFSFiles();
        int concurrencyLevel = randomIntBetween(1, 2);
        fileCache = FileCacheFactory.createConcurrentLRUFileCache(FILE_CACHE_CAPACITY, concurrencyLevel);
        when(threadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(OpenSearchExecutors.newDirectExecutorService());
        tieredDirectory = new TieredDirectory(
            localDirectory,
            remoteSegmentStoreDirectory,
            fileCache,
            threadPool,
            getMockPrefetchSettingsSupplier(),
            null
        );
        addFilesToDirectory(LOCAL_FILES);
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

    private Supplier<TieredStoragePrefetchSettings> getMockPrefetchSettingsSupplier() {
        return () -> {
            TieredStoragePrefetchSettings settings = mock(TieredStoragePrefetchSettings.class);
            when(settings.getReadAheadBlockCount()).thenReturn(TieredStoragePrefetchSettings.DEFAULT_READ_AHEAD_BLOCK_COUNT);
            when(settings.getReadAheadEnableFileFormats()).thenReturn(TieredStoragePrefetchSettings.READ_AHEAD_ENABLE_FILE_FORMATS);
            when(settings.isStoredFieldsPrefetchEnabled()).thenReturn(true);
            return settings;
        };
    }

    public void testListAll() throws IOException {
        String[] actualFileNames = tieredDirectory.listAll();
        String[] expectedFileNames = new String[] {
            "_0.cfe",
            "_0.cfs",
            "_0.si",
            "_1.cfe",
            "_2.cfe",
            "_x.abc",
            "segments_1",
            "temp_file.tmp" };
        assertArrayEquals(expectedFileNames, actualFileNames);
    }

    public void testDeleteFile() throws IOException {
        assertTrue(existsInTieredDirectory(TEMP_FILE));
        tieredDirectory.deleteFile(TEMP_FILE);
        assertFalse(existsInTieredDirectory(TEMP_FILE));

        assertFalse(existsInTieredDirectory(NON_EXISTENT_FILE));
        Exception exception = null;
        try {
            tieredDirectory.deleteFile(NON_EXISTENT_FILE);
        } catch (Exception e) {
            exception = e;
        }
        assertNull(exception);

        assertTrue(existsInTieredDirectory(FILE_PRESENT_LOCALLY));
        assertTrue(existsInLocalDirectory(FILE_PRESENT_LOCALLY));
        assertTrue(existsInFileCache(getFilePathSwitchable(localDirectory, FILE_PRESENT_LOCALLY)));
        assertTrue(existsInFileCache(getFilePath(localDirectory, FILE_PRESENT_LOCALLY)));
        tieredDirectory.deleteFile(FILE_PRESENT_LOCALLY);
        assertFalse(existsInTieredDirectory(FILE_PRESENT_LOCALLY));
        assertFalse(existsInLocalDirectory(FILE_PRESENT_LOCALLY));
        assertFalse(existsInFileCache(getFilePathSwitchable(localDirectory, FILE_PRESENT_LOCALLY)));
        assertFalse(existsInFileCache(getFilePath(localDirectory, FILE_PRESENT_LOCALLY)));

        assertTrue(existsInTieredDirectory(FILE_PRESENT_IN_REMOTE_ONLY));
        assertTrue(existsInRemoteDirectory(FILE_PRESENT_IN_REMOTE_ONLY));
        tieredDirectory.deleteFile(FILE_PRESENT_IN_REMOTE_ONLY);
        assertTrue(existsInTieredDirectory(FILE_PRESENT_IN_REMOTE_ONLY));
        assertTrue(existsInRemoteDirectory(FILE_PRESENT_IN_REMOTE_ONLY));
    }

    public void testRename() throws IOException {
        assertThrows(NoSuchFileException.class, () -> tieredDirectory.rename(NON_EXISTENT_FILE, FILE_RENAMED));

        assertTrue(existsInTieredDirectory(FILE_PRESENT_LOCALLY));
        assertTrue(existsInFileCache(getFilePathSwitchable(localDirectory, FILE_PRESENT_LOCALLY)));
        assertFalse(existsInFileCache(getFilePathSwitchable(localDirectory, FILE_RENAMED)));
        tieredDirectory.rename(FILE_PRESENT_LOCALLY, FILE_RENAMED);
        assertFalse(existsInTieredDirectory(FILE_PRESENT_LOCALLY));
        assertFalse(existsInFileCache(getFilePathSwitchable(localDirectory, FILE_PRESENT_LOCALLY)));
        assertTrue(existsInFileCache(getFilePathSwitchable(localDirectory, FILE_RENAMED)));
    }

    public void testRenameAcquiresFileLocksInLexicalOrder() throws Exception {
        String lowerFile = "_a.si";
        String higherFile = "_b.si";
        writeLuceneFile(tieredDirectory, higherFile, 1);
        KeyedLock<String> locks = fileLocks(tieredDirectory);
        Releasable heldLowerLock = locks.acquire(lowerFile);
        AtomicReference<Throwable> renameFailure = new AtomicReference<>();
        Thread renameThread = new Thread(() -> {
            try {
                tieredDirectory.rename(higherFile, lowerFile);
            } catch (Throwable t) {
                renameFailure.set(t);
            }
        });

        try {
            renameThread.start();
            awaitQueued(keyedLock(locks, lowerFile), renameThread);

            Releasable higherLock = locks.tryAcquire(higherFile);
            assertNotNull("rename must wait for the lower key before acquiring the higher key", higherLock);
            higherLock.close();
        } finally {
            heldLowerLock.close();
            renameThread.join(10_000L);
        }

        assertFalse(renameThread.isAlive());
        assertNull(renameFailure.get());
        assertFalse(Files.exists(getFilePath(localDirectory, higherFile)));
        assertTrue(Files.exists(getFilePath(localDirectory, lowerFile)));
        assertFalse(locks.hasLockedKeys());
    }

    public void testRenameWithEqualSourceAndDestinationReleasesFileLock() throws Exception {
        String fileName = "_same.si";
        writeLuceneFile(tieredDirectory, fileName, 1);
        KeyedLock<String> locks = fileLocks(tieredDirectory);

        IOException failure = expectThrows(IOException.class, () -> tieredDirectory.rename(fileName, fileName));

        assertEquals("Cannot rename file to itself [_same.si]", failure.getMessage());
        assertTrue(Files.exists(getFilePath(localDirectory, fileName)));
        assertFalse(locks.hasLockedKeys());
    }

    public void testDeleteDoesNotBlockDifferentFileUploadCallback() throws Exception {
        String deletedFile = "_delete.si";
        String callbackFile = "_callback.si";
        try (LifecycleTestContext context = newLifecycleTestContext(deletedFile, callbackFile)) {
            CountDownLatch deleteBlocked = new CountDownLatch(1);
            CountDownLatch releaseDelete = new CountDownLatch(1);
            blockFileCacheRemoval(context.fileCache, getFilePath(context.localDirectory, deletedFile), deleteBlocked, releaseDelete);

            AtomicReference<Throwable> deleteFailure = new AtomicReference<>();
            Thread deleteThread = operationThread("delete-" + deletedFile, deleteFailure, () -> context.directory.deleteFile(deletedFile));
            AtomicReference<Throwable> callbackFailure = new AtomicReference<>();
            Thread callbackThread = operationThread(
                "callback-" + callbackFile,
                callbackFailure,
                () -> context.directory.afterSyncToRemote(callbackFile)
            );
            boolean callbackCompleted;
            try {
                deleteThread.start();
                assertTrue(deleteBlocked.await(10, TimeUnit.SECONDS));

                callbackThread.start();
                callbackCompleted = awaitThreadCompletion(callbackThread);
            } finally {
                releaseDelete.countDown();
                joinThread(deleteThread);
                joinThread(callbackThread);
            }

            assertTrue("different-file upload callback waited for delete", callbackCompleted);
            assertNull(deleteFailure.get());
            assertNull(callbackFailure.get());
            assertFalse(Files.exists(getFilePath(context.localDirectory, deletedFile)));
            assertFalse(Files.exists(getFilePath(context.localDirectory, callbackFile)));
        }
    }

    public void testDeleteDoesNotBlockDifferentFileCachePublication() throws Exception {
        String deletedFile = "_delete.si";
        String publishedFile = "_published.si";
        try (LifecycleTestContext context = newLifecycleTestContext(deletedFile)) {
            IndexOutput output = context.directory.createOutput(publishedFile, IOContext.DEFAULT);
            output.writeByte((byte) 1);
            CountDownLatch deleteBlocked = new CountDownLatch(1);
            CountDownLatch releaseDelete = new CountDownLatch(1);
            blockFileCacheRemoval(context.fileCache, getFilePath(context.localDirectory, deletedFile), deleteBlocked, releaseDelete);

            AtomicReference<Throwable> deleteFailure = new AtomicReference<>();
            Thread deleteThread = operationThread("delete-" + deletedFile, deleteFailure, () -> context.directory.deleteFile(deletedFile));
            AtomicReference<Throwable> publicationFailure = new AtomicReference<>();
            Thread publicationThread = operationThread("publish-" + publishedFile, publicationFailure, output::close);
            boolean publicationCompleted;
            try {
                deleteThread.start();
                assertTrue(deleteBlocked.await(10, TimeUnit.SECONDS));

                publicationThread.start();
                publicationCompleted = awaitThreadCompletion(publicationThread);
            } finally {
                releaseDelete.countDown();
                joinThread(deleteThread);
                joinThread(publicationThread);
            }

            assertTrue("different-file cache publication waited for delete", publicationCompleted);
            assertNull(deleteFailure.get());
            assertNull(publicationFailure.get());
            assertEquals(1, (int) context.fileCache.getRef(getFilePath(context.localDirectory, publishedFile)));
            assertEquals(1, (int) context.fileCache.getRef(getFilePathSwitchable(context.localDirectory, publishedFile)));
        }
    }

    public void testDeleteSerializesSameFileCallbackAndPublication() throws Exception {
        String fileName = "_same-delete.si";
        try (LifecycleTestContext context = newLifecycleTestContext(fileName)) {
            CountDownLatch deleteBlocked = new CountDownLatch(1);
            CountDownLatch releaseDelete = new CountDownLatch(1);
            Path fullPath = getFilePath(context.localDirectory, fileName);
            Path switchablePath = getFilePathSwitchable(context.localDirectory, fileName);
            blockFileCacheRemoval(context.fileCache, fullPath, deleteBlocked, releaseDelete);

            AtomicReference<Throwable> deleteFailure = new AtomicReference<>();
            Thread deleteThread = operationThread("delete-" + fileName, deleteFailure, () -> context.directory.deleteFile(fileName));
            AtomicReference<Throwable> callbackFailure = new AtomicReference<>();
            Thread callbackThread = operationThread(
                "callback-" + fileName,
                callbackFailure,
                () -> context.directory.afterSyncToRemote(fileName)
            );
            AtomicReference<Throwable> publicationFailure = new AtomicReference<>();
            Thread publicationThread = operationThread(
                "publish-" + fileName,
                publicationFailure,
                () -> writeLuceneFile(context.directory, fileName, 8, (byte) 7)
            );

            try {
                deleteThread.start();
                assertTrue(deleteBlocked.await(10, TimeUnit.SECONDS));
                ReentrantLock filenameLock = keyedLock(fileLocks(context.directory), fileName);

                callbackThread.start();
                publicationThread.start();
                awaitQueued(filenameLock, callbackThread);
                awaitQueued(filenameLock, publicationThread);
            } finally {
                releaseDelete.countDown();
                joinThread(deleteThread);
                joinThread(callbackThread);
                joinThread(publicationThread);
            }

            assertNull(deleteFailure.get());
            assertNull(callbackFailure.get());
            assertNull(publicationFailure.get());
            assertTrue(Files.exists(fullPath));
            assertEquals(1, (int) context.fileCache.getRef(fullPath));
            assertEquals(1, (int) context.fileCache.getRef(switchablePath));
        }
    }

    public void testRenameDoesNotBlockDifferentFileUploadCallback() throws Exception {
        String source = "_rename-source.si";
        String destination = "_rename-destination.si";
        String callbackFile = "_callback.si";
        try (LifecycleTestContext context = newLifecycleTestContext(source, callbackFile)) {
            CountDownLatch renameBlocked = new CountDownLatch(1);
            CountDownLatch releaseRename = new CountDownLatch(1);
            blockFileCacheRemoval(context.fileCache, getFilePath(context.localDirectory, source), renameBlocked, releaseRename);

            AtomicReference<Throwable> renameFailure = new AtomicReference<>();
            Thread renameThread = operationThread("rename-" + source, renameFailure, () -> context.directory.rename(source, destination));
            AtomicReference<Throwable> callbackFailure = new AtomicReference<>();
            Thread callbackThread = operationThread(
                "callback-" + callbackFile,
                callbackFailure,
                () -> context.directory.afterSyncToRemote(callbackFile)
            );
            boolean callbackCompleted;
            try {
                renameThread.start();
                assertTrue(renameBlocked.await(10, TimeUnit.SECONDS));

                callbackThread.start();
                callbackCompleted = awaitThreadCompletion(callbackThread);
            } finally {
                releaseRename.countDown();
                joinThread(renameThread);
                joinThread(callbackThread);
            }

            assertTrue("different-file upload callback waited for rename", callbackCompleted);
            assertNull(renameFailure.get());
            assertNull(callbackFailure.get());
            assertTrue(Files.exists(getFilePath(context.localDirectory, destination)));
            assertFalse(Files.exists(getFilePath(context.localDirectory, callbackFile)));
        }
    }

    public void testRenameDoesNotBlockDifferentFileCachePublication() throws Exception {
        String source = "_rename-source.si";
        String destination = "_rename-destination.si";
        String publishedFile = "_published.si";
        try (LifecycleTestContext context = newLifecycleTestContext(source)) {
            IndexOutput output = context.directory.createOutput(publishedFile, IOContext.DEFAULT);
            output.writeByte((byte) 1);
            CountDownLatch renameBlocked = new CountDownLatch(1);
            CountDownLatch releaseRename = new CountDownLatch(1);
            blockFileCacheRemoval(context.fileCache, getFilePath(context.localDirectory, source), renameBlocked, releaseRename);

            AtomicReference<Throwable> renameFailure = new AtomicReference<>();
            Thread renameThread = operationThread("rename-" + source, renameFailure, () -> context.directory.rename(source, destination));
            AtomicReference<Throwable> publicationFailure = new AtomicReference<>();
            Thread publicationThread = operationThread("publish-" + publishedFile, publicationFailure, output::close);
            boolean publicationCompleted;
            try {
                renameThread.start();
                assertTrue(renameBlocked.await(10, TimeUnit.SECONDS));

                publicationThread.start();
                publicationCompleted = awaitThreadCompletion(publicationThread);
            } finally {
                releaseRename.countDown();
                joinThread(renameThread);
                joinThread(publicationThread);
            }

            assertTrue("different-file cache publication waited for rename", publicationCompleted);
            assertNull(renameFailure.get());
            assertNull(publicationFailure.get());
            assertEquals(1, (int) context.fileCache.getRef(getFilePath(context.localDirectory, publishedFile)));
            assertEquals(1, (int) context.fileCache.getRef(getFilePathSwitchable(context.localDirectory, publishedFile)));
        }
    }

    public void testRenameSerializesSourceAndDestinationOperations() throws Exception {
        String source = "_rename-source.si";
        String destination = "_rename-destination.si";
        try (LifecycleTestContext context = newLifecycleTestContext(source)) {
            CountDownLatch renameBlocked = new CountDownLatch(1);
            CountDownLatch releaseRename = new CountDownLatch(1);
            blockFileCacheRemoval(context.fileCache, getFilePath(context.localDirectory, source), renameBlocked, releaseRename);

            AtomicReference<Throwable> renameFailure = new AtomicReference<>();
            Thread renameThread = operationThread("rename-" + source, renameFailure, () -> context.directory.rename(source, destination));
            AtomicReference<Throwable> sourceFailure = new AtomicReference<>();
            Thread sourceThread = operationThread(
                "recreate-" + source,
                sourceFailure,
                () -> writeLuceneFile(context.directory, source, 8, (byte) 3)
            );
            AtomicReference<Throwable> destinationFailure = new AtomicReference<>();
            Thread destinationThread = operationThread("replace-" + destination, destinationFailure, () -> {
                context.directory.deleteFile(destination);
                writeLuceneFile(context.directory, destination, 8, (byte) 5);
            });

            try {
                renameThread.start();
                assertTrue(renameBlocked.await(10, TimeUnit.SECONDS));
                KeyedLock<String> locks = fileLocks(context.directory);
                ReentrantLock sourceLock = keyedLock(locks, source);
                ReentrantLock destinationLock = keyedLock(locks, destination);

                sourceThread.start();
                destinationThread.start();
                awaitQueued(sourceLock, sourceThread);
                awaitQueued(destinationLock, destinationThread);
            } finally {
                releaseRename.countDown();
                joinThread(renameThread);
                joinThread(sourceThread);
                joinThread(destinationThread);
            }

            assertNull(renameFailure.get());
            assertNull(sourceFailure.get());
            assertNull(destinationFailure.get());
            assertEquals(1, (int) context.fileCache.getRef(getFilePath(context.localDirectory, source)));
            assertEquals(1, (int) context.fileCache.getRef(getFilePathSwitchable(context.localDirectory, source)));
            assertEquals(1, (int) context.fileCache.getRef(getFilePath(context.localDirectory, destination)));
            assertEquals(1, (int) context.fileCache.getRef(getFilePathSwitchable(context.localDirectory, destination)));
        }
    }

    public void testDisjointRenamesProceedConcurrently() throws Exception {
        String firstSource = "_first-source.si";
        String firstDestination = "_first-destination.si";
        String secondSource = "_second-source.si";
        String secondDestination = "_second-destination.si";
        try (LifecycleTestContext context = newLifecycleTestContext(firstSource, secondSource)) {
            CountDownLatch firstRenameBlocked = new CountDownLatch(1);
            CountDownLatch releaseFirstRename = new CountDownLatch(1);
            blockFileCacheRemoval(
                context.fileCache,
                getFilePath(context.localDirectory, firstSource),
                firstRenameBlocked,
                releaseFirstRename
            );

            AtomicReference<Throwable> firstFailure = new AtomicReference<>();
            Thread firstThread = operationThread(
                "rename-" + firstSource,
                firstFailure,
                () -> context.directory.rename(firstSource, firstDestination)
            );
            AtomicReference<Throwable> secondFailure = new AtomicReference<>();
            Thread secondThread = operationThread(
                "rename-" + secondSource,
                secondFailure,
                () -> context.directory.rename(secondSource, secondDestination)
            );
            boolean secondCompleted;
            try {
                firstThread.start();
                assertTrue(firstRenameBlocked.await(10, TimeUnit.SECONDS));

                secondThread.start();
                secondCompleted = awaitThreadCompletion(secondThread);
            } finally {
                releaseFirstRename.countDown();
                joinThread(firstThread);
                joinThread(secondThread);
            }

            assertTrue("disjoint rename waited for unrelated rename", secondCompleted);
            assertNull(firstFailure.get());
            assertNull(secondFailure.get());
            assertTrue(Files.exists(getFilePath(context.localDirectory, firstDestination)));
            assertTrue(Files.exists(getFilePath(context.localDirectory, secondDestination)));
        }
    }

    public void testOverlappingRenamesDoNotDeadlock() throws Exception {
        String firstSource = "_c.si";
        String firstDestination = "_b.si";
        String secondSource = "_a.si";
        String secondDestination = firstSource;
        try (LifecycleTestContext context = newLifecycleTestContext(firstSource, secondSource)) {
            CountDownLatch firstRenameBlocked = new CountDownLatch(1);
            CountDownLatch releaseFirstRename = new CountDownLatch(1);
            blockFileCacheRemoval(
                context.fileCache,
                getFilePath(context.localDirectory, firstSource),
                firstRenameBlocked,
                releaseFirstRename
            );

            AtomicReference<Throwable> firstFailure = new AtomicReference<>();
            Thread firstThread = operationThread(
                "rename-" + firstSource,
                firstFailure,
                () -> context.directory.rename(firstSource, firstDestination)
            );
            AtomicReference<Throwable> secondFailure = new AtomicReference<>();
            Thread secondThread = operationThread(
                "rename-" + secondSource,
                secondFailure,
                () -> context.directory.rename(secondSource, secondDestination)
            );
            try {
                firstThread.start();
                assertTrue(firstRenameBlocked.await(10, TimeUnit.SECONDS));
                ReentrantLock overlapLock = keyedLock(fileLocks(context.directory), firstSource);

                secondThread.start();
                awaitQueued(overlapLock, secondThread);
            } finally {
                releaseFirstRename.countDown();
                joinThread(firstThread);
                joinThread(secondThread);
            }

            assertNull(firstFailure.get());
            assertNull(secondFailure.get());
            assertTrue(Files.exists(getFilePath(context.localDirectory, firstDestination)));
            assertTrue(Files.exists(getFilePath(context.localDirectory, secondDestination)));
            assertFalse(fileLocks(context.directory).hasLockedKeys());
        }
    }

    public void testDeleteUnregistersActivePressureCandidateAndDrainsStaleToken() throws Exception {
        populateData();
        String fileName = "_0.si";
        try (DemotionTestContext context = newDemotionTestContext(fileName, getPressureDemotionSettings(), true)) {
            Path fullPath = getFilePath(context.localDirectory, fileName);
            Path switchablePath = getFilePathSwitchable(context.localDirectory, fileName);
            SwitchableIndexInput owner = cachedSwitchableInput(context.fileCache, switchablePath);
            context.directory.afterSyncToRemote(fileName);

            assertTrue(demotionRegistrations(context.directory).containsKey(fileName));
            assertEquals(1, controllerCandidates(context.controller).size());
            assertEquals(1, controllerRotation(context.controller).size());
            assertEquals(1, (int) context.fileCache.getRef(fullPath));
            assertEquals(1, (int) context.fileCache.getRef(switchablePath));
            clearInvocations(context.fileCache);

            context.directory.deleteFile(fileName);

            assertTrue(demotionRegistrations(context.directory).isEmpty());
            assertTrue(controllerCandidates(context.controller).isEmpty());
            assertFalse(controllerRotation(context.controller).isEmpty());
            assertNull(context.fileCache.getRef(fullPath));
            assertNull(context.fileCache.getRef(switchablePath));
            assertFalse(Files.exists(fullPath));
            assertFalse(owner.hasSwitchedToRemote());

            context.fileCache.put(
                context.localDirectory.getDirectory().resolve("delete-filler"),
                new TestCachedIndexInput(context.fileLength * 2L)
            );
            context.controller.requestEvaluation();

            assertControllerHasNoQueuedCandidates(context.controller);
            assertFalse(owner.hasSwitchedToRemote());
            verify(context.fileCache).decRef(switchablePath);
        }
    }

    public void testRenameUnregistersActivePressureCandidateAndPreservesDestination() throws Exception {
        populateData();
        String source = "_0.si";
        String destination = "_0_renamed.si";
        try (DemotionTestContext context = newDemotionTestContext(source, getPressureDemotionSettings(), true)) {
            Path sourceFullPath = getFilePath(context.localDirectory, source);
            Path sourceSwitchablePath = getFilePathSwitchable(context.localDirectory, source);
            Path destinationFullPath = getFilePath(context.localDirectory, destination);
            Path destinationSwitchablePath = getFilePathSwitchable(context.localDirectory, destination);
            SwitchableIndexInput sourceOwner = cachedSwitchableInput(context.fileCache, sourceSwitchablePath);
            context.directory.afterSyncToRemote(source);

            assertTrue(demotionRegistrations(context.directory).containsKey(source));
            assertEquals(1, controllerCandidates(context.controller).size());
            assertEquals(1, controllerRotation(context.controller).size());
            clearInvocations(context.fileCache);

            context.directory.rename(source, destination);

            assertTrue(demotionRegistrations(context.directory).isEmpty());
            assertTrue(controllerCandidates(context.controller).isEmpty());
            assertFalse(controllerRotation(context.controller).isEmpty());
            assertNull(context.fileCache.getRef(sourceFullPath));
            assertNull(context.fileCache.getRef(sourceSwitchablePath));
            assertFalse(Files.exists(sourceFullPath));
            assertEquals(1, (int) context.fileCache.getRef(destinationFullPath));
            assertEquals(1, (int) context.fileCache.getRef(destinationSwitchablePath));
            assertTrue(Files.exists(destinationFullPath));
            assertFalse(sourceOwner.hasSwitchedToRemote());

            context.fileCache.put(
                context.localDirectory.getDirectory().resolve("rename-filler"),
                new TestCachedIndexInput(context.fileLength)
            );
            context.controller.requestEvaluation();

            assertControllerHasNoQueuedCandidates(context.controller);
            assertFalse(sourceOwner.hasSwitchedToRemote());
            assertEquals(1, (int) context.fileCache.getRef(destinationFullPath));
            assertEquals(1, (int) context.fileCache.getRef(destinationSwitchablePath));
            SwitchableIndexInput destinationOwner = cachedSwitchableInput(context.fileCache, destinationSwitchablePath);
            assertNotSame(sourceOwner, destinationOwner);
            assertFalse(destinationOwner.hasSwitchedToRemote());
            try (
                IndexInput actual = context.directory.openInput(destination, IOContext.DEFAULT);
                IndexInput expected = context.localDirectory.openInput(destination, IOContext.DEFAULT)
            ) {
                assertEquals(expected.readByte(), actual.readByte());
            }
            verify(context.fileCache).decRef(sourceSwitchablePath);
        }
    }

    public void testOpenInput() throws IOException {
        populateData();

        assertFalse(existsInTieredDirectory(NON_EXISTENT_FILE));
        assertThrows(NoSuchFileException.class, () -> tieredDirectory.openInput(NON_EXISTENT_FILE, IOContext.DEFAULT));

        assertTrue(existsInLocalDirectory(TEMP_FILE) && FileTypeUtils.isTempFile(TEMP_FILE));

        try (
            IndexInput tieredTempInput = tieredDirectory.openInput(TEMP_FILE, IOContext.DEFAULT);
            IndexInput localTempInput = localDirectory.openInput(TEMP_FILE, IOContext.DEFAULT)
        ) {
            assertEquals(tieredTempInput.toString(), localTempInput.toString());
        }

        assertNotNull(fileCache.get(getFilePathSwitchable(localDirectory, FILE_PRESENT_LOCALLY)));
        IndexInput indexInput = tieredDirectory.openInput(FILE_PRESENT_LOCALLY, IOContext.DEFAULT);
        assertNotNull(indexInput);
        assertTrue(indexInput instanceof SwitchableIndexInputWrapper);
        assertFalse(getSwitchableIndexInputFromWrapper(indexInput).isCachedFromRemote());
        indexInput.close();

        assertNull(fileCache.get(getFilePathSwitchable(localDirectory, FILE_PRESENT_IN_REMOTE_ONLY)));
        indexInput = tieredDirectory.openInput(FILE_PRESENT_IN_REMOTE_ONLY, IOContext.DEFAULT);
        assertNotNull(indexInput);
        assertTrue(indexInput instanceof SwitchableIndexInputWrapper);
        assertTrue(getSwitchableIndexInputFromWrapper(indexInput).isCachedFromRemote());
        indexInput.close();
    }

    public void testOpenInputRejectsPendingMergedSegmentWithoutUploadedMetadata() {
        String fileName = "_pending.si";
        String remoteFileName = fileName + "__remote";
        assertNull(remoteSegmentStoreDirectory.getSegmentsUploadedToRemoteStore().get(fileName));
        remoteSegmentStoreDirectory.markMergedSegmentsPendingDownload(Map.of(fileName, remoteFileName));

        try {
            assertThrows(NoSuchFileException.class, () -> tieredDirectory.openInput(fileName, IOContext.DEFAULT));
        } finally {
            remoteSegmentStoreDirectory.unmarkMergedSegmentsPendingDownload(Set.of(fileName));
        }
    }

    public void testIndexInputCleanup() throws IOException {
        populateData();
        Path path = getFilePathSwitchable(localDirectory, FILE_PRESENT_LOCALLY);
        assertEquals(1, (int) fileCache.getRef(path));
        decRefToZero(path);
        createUnclosedOwnerAndDescendants(path);
        triggerGarbageCollectionAndAssertClonesClosed(path);
    }

    public void testNestedInputsShareFirstGenerationReference() throws IOException {
        assertNestedInputsShareFirstGenerationReference((input, description) -> input.clone());
        assertNestedInputsShareFirstGenerationReference((input, description) -> input.slice(description, 0, input.length()));
    }

    public void testDescendantsKeepFirstGenerationOwnerAlive() throws Exception {
        assertDescendantKeepsFirstGenerationOwnerAlive((input, description) -> input.clone());
        assertDescendantKeepsFirstGenerationOwnerAlive((input, description) -> input.slice(description, 0, input.length()));
    }

    public void testNestedLiveDescendantsReadAfterSwitch() throws Exception {
        populateData();
        String fileName = "_0.si";
        writeLuceneFile(tieredDirectory, fileName, 1, (byte) 1);
        remoteSegmentStoreDirectory.copyFrom(localDirectory, fileName, fileName, IOContext.DEFAULT);
        Path switchablePath = getFilePathSwitchable(localDirectory, fileName);
        int creationRefCount = fileCache.getRef(switchablePath);
        when(((RemoteDirectory) remoteDataDirectory).openBlockInput(anyString(), anyLong(), anyLong(), anyLong(), any())).thenAnswer(
            invocation -> new ByteArrayIndexInput("remote", new byte[] { 42 })
        );

        IndexInput owner = tieredDirectory.openInput(fileName, IOContext.DEFAULT);
        IndexInput child = owner.clone();
        IndexInput grandchild = child.clone();
        assertEquals(creationRefCount + 1, (int) fileCache.getRef(switchablePath));

        tieredDirectory.afterSyncToRemote(fileName);

        assertEquals(1, (int) fileCache.getRef(switchablePath));
        assertTrue(getSwitchableIndexInputFromWrapper(owner).hasSwitchedToRemote());
        assertTrue(getSwitchableIndexInputFromWrapper(child).hasSwitchedToRemote());
        assertTrue(getSwitchableIndexInputFromWrapper(grandchild).hasSwitchedToRemote());
        assertFalse(existsInLocalDirectory(fileName));
        assertEquals((byte) 42, grandchild.readByte());

        grandchild.close();
        child.close();
        owner.close();
        assertEquals(0, (int) fileCache.getRef(switchablePath));
    }

    public void testAfterSyncToRemote() throws IOException {
        populateData();
        String fileName = "_0.si";
        String fileNameBlock = "_0.si_block_0";
        writeLuceneFile(tieredDirectory, fileName, 1, (byte) 1);
        remoteSegmentStoreDirectory.copyFrom(localDirectory, fileName, fileName, IOContext.DEFAULT);

        assertTrue(existsInLocalDirectory(fileName));
        assertEquals(1, (int) fileCache.getRef(getFilePathSwitchable(localDirectory, fileName)));
        assertEquals(1, (int) fileCache.getRef(getFilePath(localDirectory, fileName)));
        assertNull(fileCache.getRef(getFilePath(localDirectory, fileNameBlock)));

        IndexInput indexInput = tieredDirectory.openInput(fileName, IOContext.DEFAULT);

        assertTrue(indexInput instanceof SwitchableIndexInputWrapper);
        assertEquals(2, (int) fileCache.getRef(getFilePathSwitchable(localDirectory, fileName)));
        assertEquals(2, (int) fileCache.getRef(getFilePath(localDirectory, fileName)));
        assertFalse(getSwitchableIndexInputFromWrapper(indexInput).isCachedFromRemote());

        indexInput.close();

        assertEquals(1, (int) fileCache.getRef(getFilePathSwitchable(localDirectory, fileName)));
        assertEquals(1, (int) fileCache.getRef(getFilePath(localDirectory, fileName)));

        tieredDirectory.afterSyncToRemote(fileName);

        assertFalse(existsInLocalDirectory(fileName));
        assertTrue(existsInRemoteDirectory(fileName));
        assertEquals(0, (int) fileCache.getRef(getFilePathSwitchable(localDirectory, fileName)));
        assertNull(fileCache.getRef(getFilePath(localDirectory, fileName)));
        assertNull(fileCache.getRef(getFilePath(localDirectory, fileNameBlock)));

        indexInput = tieredDirectory.openInput(fileName, IOContext.DEFAULT);

        assertEquals(1, (int) fileCache.getRef(getFilePathSwitchable(localDirectory, fileName)));
        assertNull(fileCache.getRef(getFilePath(localDirectory, fileNameBlock)));

        indexInput.readByte();
        assertEquals(1, (int) fileCache.getRef(getFilePath(localDirectory, fileNameBlock)));

        indexInput.close();

        assertEquals(0, (int) fileCache.getRef(getFilePathSwitchable(localDirectory, fileName)));
        assertEquals(0, (int) fileCache.getRef(getFilePath(localDirectory, fileNameBlock)));

        fileCache.prune();
        assertNull(fileCache.getRef(getFilePathSwitchable(localDirectory, fileName)));
        assertNull(fileCache.getRef(getFilePath(localDirectory, fileNameBlock)));
    }

    public void testAfterSyncToRemoteProtectsSwitchableUntilSwitchCompletes() throws Exception {
        populateData();
        String fileName = "_0.si";
        FSDirectory evictingLocalDirectory = FSDirectory.open(createTempDir());
        long fileLength = remoteSegmentStoreDirectory.fileLength(fileName);
        FileCache evictingFileCache = spy(FileCacheFactory.createConcurrentLRUFileCache(fileLength * 2L, 1));
        TieredDirectory evictingDirectory = new TieredDirectory(
            evictingLocalDirectory,
            remoteSegmentStoreDirectory,
            evictingFileCache,
            threadPool,
            getMockPrefetchSettingsSupplier(),
            null
        );

        try {
            writeLuceneFile(evictingLocalDirectory, fileName, (int) fileLength - CodecUtil.footerLength());
            remoteSegmentStoreDirectory.copyFrom(evictingLocalDirectory, fileName, fileName, IOContext.DEFAULT);
            evictingDirectory.cacheFile(fileName);

            Path fullPath = getFilePath(evictingLocalDirectory, fileName);
            Path switchablePath = getFilePathSwitchable(evictingLocalDirectory, fileName);
            assertEquals(1, (int) evictingFileCache.getRef(switchablePath));
            evictingFileCache.prune();
            assertEquals(1, (int) evictingFileCache.getRef(switchablePath));
            doAnswer(invocation -> {
                evictingFileCache.prune();
                return invocation.callRealMethod();
            }).when(evictingFileCache).get(switchablePath);

            evictingDirectory.afterSyncToRemote(fileName);

            assertFalse(Files.exists(fullPath));
            assertNull(evictingFileCache.getRef(fullPath));
            assertEquals(0, (int) evictingFileCache.getRef(switchablePath));
            evictingFileCache.prune();
            assertNull(evictingFileCache.getRef(switchablePath));
        } finally {
            evictingDirectory.close();
            evictingFileCache.clear();
        }
    }

    public void testCloseWaitsForActiveUploadCallback() throws Exception {
        populateData();
        String fileName = "_0.si";
        try (DemotionTestContext context = newDemotionTestContext(fileName, Settings.EMPTY, true)) {
            Path switchablePath = getFilePathSwitchable(context.localDirectory, fileName);
            Path fullPath = getFilePath(context.localDirectory, fileName);
            CountDownLatch callbackReachedSwitch = new CountDownLatch(1);
            CountDownLatch finishCallback = new CountDownLatch(1);
            doAnswer(invocation -> {
                callbackReachedSwitch.countDown();
                assertTrue(finishCallback.await(10, TimeUnit.SECONDS));
                return invocation.callRealMethod();
            }).when(context.fileCache).get(switchablePath);

            Thread uploadThread = new Thread(() -> context.directory.afterSyncToRemote(fileName));
            uploadThread.start();
            assertTrue(callbackReachedSwitch.await(10, TimeUnit.SECONDS));

            AtomicReference<Throwable> closeFailure = new AtomicReference<>();
            Thread closeThread = new Thread(() -> {
                try {
                    context.directory.close();
                } catch (Throwable t) {
                    closeFailure.set(t);
                }
            });
            closeThread.start();
            awaitQueued(lifecycleGate(context.directory), closeThread);
            assertEquals(1, (int) context.fileCache.getRef(switchablePath));

            finishCallback.countDown();
            uploadThread.join(10_000L);
            closeThread.join(10_000L);
            assertFalse(closeThread.isAlive());
            context.directoryClosed = true;
            assertNull(closeFailure.get());
            assertNull(context.fileCache.getRef(switchablePath));
            assertNull(context.fileCache.getRef(fullPath));
            assertFalse(Files.exists(fullPath));
        }
    }

    public void testCloseWaitsForActiveDelete() throws Exception {
        String fileName = "_delete.si";
        try (LifecycleTestContext context = newLifecycleTestContext(fileName)) {
            Path fullPath = getFilePath(context.localDirectory, fileName);
            Path switchablePath = getFilePathSwitchable(context.localDirectory, fileName);
            CountDownLatch deleteBlocked = new CountDownLatch(1);
            CountDownLatch releaseDelete = new CountDownLatch(1);
            blockFileCacheRemoval(context.fileCache, fullPath, deleteBlocked, releaseDelete);

            AtomicReference<Throwable> deleteFailure = new AtomicReference<>();
            Thread deleteThread = operationThread("delete-" + fileName, deleteFailure, () -> context.directory.deleteFile(fileName));
            AtomicReference<Throwable> closeFailure = new AtomicReference<>();
            Thread closeThread = operationThread("close-after-delete", closeFailure, context.directory::close);
            try {
                deleteThread.start();
                assertTrue(deleteBlocked.await(10, TimeUnit.SECONDS));

                closeThread.start();
                awaitQueued(lifecycleGate(context.directory), closeThread);
            } finally {
                releaseDelete.countDown();
                joinThread(deleteThread);
                joinThread(closeThread);
            }

            context.directoryClosed = true;
            assertNull(deleteFailure.get());
            assertNull(closeFailure.get());
            assertNull(context.fileCache.getRef(fullPath));
            assertNull(context.fileCache.getRef(switchablePath));
        }
    }

    public void testCloseWaitsForActiveRename() throws Exception {
        String source = "_rename-source.si";
        String destination = "_rename-destination.si";
        try (LifecycleTestContext context = newLifecycleTestContext(source)) {
            Path sourceFullPath = getFilePath(context.localDirectory, source);
            Path sourceSwitchablePath = getFilePathSwitchable(context.localDirectory, source);
            Path destinationSwitchablePath = getFilePathSwitchable(context.localDirectory, destination);
            CountDownLatch renameBlocked = new CountDownLatch(1);
            CountDownLatch releaseRename = new CountDownLatch(1);
            blockFileCacheRemoval(context.fileCache, sourceFullPath, renameBlocked, releaseRename);

            AtomicReference<Throwable> renameFailure = new AtomicReference<>();
            Thread renameThread = operationThread("rename-" + source, renameFailure, () -> context.directory.rename(source, destination));
            AtomicReference<Throwable> closeFailure = new AtomicReference<>();
            Thread closeThread = operationThread("close-after-rename", closeFailure, context.directory::close);
            try {
                renameThread.start();
                assertTrue(renameBlocked.await(10, TimeUnit.SECONDS));

                closeThread.start();
                awaitQueued(lifecycleGate(context.directory), closeThread);
            } finally {
                releaseRename.countDown();
                joinThread(renameThread);
                joinThread(closeThread);
            }

            context.directoryClosed = true;
            assertNull(renameFailure.get());
            assertNull(closeFailure.get());
            assertNull(context.fileCache.getRef(sourceFullPath));
            assertNull(context.fileCache.getRef(sourceSwitchablePath));
            assertNull(context.fileCache.getRef(destinationSwitchablePath));
        }
    }

    public void testCloseContinuesDrainingRegistrationsAfterFailure() throws Exception {
        try (RegistrationTestContext context = new RegistrationTestContext()) {
            FileCacheDemotionController.Registration first = context.addRegistration("first");
            FileCacheDemotionController.Registration second = context.addRegistration("second");
            Map<String, FileCacheDemotionController.Registration> registrations = demotionRegistrations(tieredDirectory);
            registrations.put("first", first);
            registrations.put("second", second);

            AtomicReference<Boolean> failOnce = new AtomicReference<>(true);
            doAnswer(invocation -> {
                Object result = invocation.callRealMethod();
                if (failOnce.compareAndSet(true, false)) {
                    throw new IllegalStateException("simulated registration close failure");
                }
                return result;
            }).when(context.fileCache).decRef(any(Path.class));

            IllegalStateException failure = expectThrows(IllegalStateException.class, tieredDirectory::close);

            assertEquals("simulated registration close failure", failure.getMessage());
            assertTrue(registrations.isEmpty());
            assertEquals(0, (int) context.fileCache.getRef(context.firstPath));
            assertEquals(0, (int) context.fileCache.getRef(context.secondPath));
            expectThrows(AlreadyClosedException.class, localDirectory::listAll);
        }
    }

    public void testCloseRemovesRetainedEntriesWhenLocalDirectoryAlreadyClosed() throws Exception {
        populateData();
        String fileName = "_0.si";
        try (DemotionTestContext context = newDemotionTestContext(fileName, getPressureDemotionSettings())) {
            Path switchablePath = getFilePathSwitchable(context.localDirectory, fileName);
            Path fullPath = getFilePath(context.localDirectory, fileName);
            context.directory.afterSyncToRemote(fileName);
            assertFalse(demotionRegistrations(context.directory).isEmpty());
            context.localDirectory.close();

            expectThrows(AlreadyClosedException.class, context::closeDirectory);

            assertTrue(demotionRegistrations(context.directory).isEmpty());
            assertNull(context.fileCache.getRef(switchablePath));
            assertNull(context.fileCache.getRef(fullPath));
            assertFalse(Files.exists(fullPath));
        }
    }

    public void testRetainedEntryCleanupReportsTheFirstFailureAndStillRemovesTheFullFile() throws Exception {
        populateData();
        String fileName = "_0.si";
        try (DemotionTestContext context = newDemotionTestContext(fileName, getPressureDemotionSettings(), true)) {
            Path switchablePath = getFilePathSwitchable(context.localDirectory, fileName);
            Path fullPath = getFilePath(context.localDirectory, fileName);
            context.directory.afterSyncToRemote(fileName);
            assertFalse(demotionRegistrations(context.directory).isEmpty());
            doAnswer(invocation -> { throw new IllegalStateException("switchable removal failed"); }).when(context.fileCache)
                .remove(switchablePath);
            doAnswer(invocation -> { throw new IllegalStateException("full file removal failed"); }).when(context.fileCache)
                .remove(fullPath);

            IllegalStateException failure = expectThrows(IllegalStateException.class, context::closeDirectory);

            assertEquals("switchable removal failed", failure.getMessage());
            assertTrue(
                Arrays.stream(failure.getSuppressed()).anyMatch(suppressed -> "full file removal failed".equals(suppressed.getMessage()))
            );
        }
    }

    public void testActiveMergeInputSwitchesWhenControllerIsUnavailable() throws Exception {
        populateData();
        String fileName = "_0.si";
        writeLuceneFile(tieredDirectory, fileName, 1);
        remoteSegmentStoreDirectory.copyFrom(localDirectory, fileName, fileName, IOContext.DEFAULT);
        Object mergeOwner = new Object();
        tieredDirectory.setMergingSegmentPredicate(mergeOwner, Set.of("_0")::contains);
        try {
            tieredDirectory.afterSyncToRemote(fileName);

            assertFalse(existsInLocalDirectory(fileName));
            assertNull(fileCache.getRef(getFilePath(localDirectory, fileName)));
        } finally {
            tieredDirectory.clearMergingSegmentPredicate(mergeOwner);
        }
    }

    public void testPressureModeFallsBackToImmediateSwitchWhenControllerIsUnavailable() throws Exception {
        populateData();
        String fileName = "_0.si";
        try (DemotionTestContext context = newDemotionTestContext(fileName, getPressureDemotionSettings())) {
            Path fullFile = getFilePath(context.localDirectory, fileName);
            context.controller.stop();

            context.directory.afterSyncToRemote(fileName);

            assertFalse(Files.exists(fullFile));
            assertNull(context.fileCache.getRef(fullFile));
        }
    }

    public void testCloseRemovesEntriesOfCallbackThatNeverRan() throws Exception {
        populateData();
        String fileName = "_0.si";
        try (DemotionTestContext context = newDemotionTestContext(fileName, Settings.EMPTY, true)) {
            Path fullFile = getFilePath(context.localDirectory, fileName);
            Path switchable = getFilePathSwitchable(context.localDirectory, fileName);
            context.closeDirectory();

            assertNull(context.fileCache.getRef(switchable));
            assertNull(context.fileCache.getRef(fullFile));
            assertFalse(Files.exists(fullFile));

            clearInvocations(context.fileCache);
            context.directory.afterSyncToRemote(fileName);

            verifyNoMoreInteractions(context.fileCache);
        }
    }

    public void testCloseDrainsSwitchableEntryOfFileWithoutLocalCopy() throws Exception {
        populateData();
        String fileName = "_0.si";
        writeLuceneFile(tieredDirectory, fileName, 1, (byte) 1);
        remoteSegmentStoreDirectory.copyFrom(localDirectory, fileName, fileName, IOContext.DEFAULT);
        Path directoryPath = localDirectory.getDirectory();
        Path switchablePath = getFilePathSwitchable(localDirectory, fileName);

        tieredDirectory.afterSyncToRemote(fileName);

        assertFalse(existsInLocalDirectory(fileName));
        assertEquals(0, (int) fileCache.getRef(switchablePath));

        tieredDirectory.close();

        assertNull(fileCache.getRef(switchablePath));

        FSDirectory reopenedLocalDirectory = FSDirectory.open(directoryPath);
        TieredDirectory reopenedDirectory = new TieredDirectory(
            reopenedLocalDirectory,
            remoteSegmentStoreDirectory,
            fileCache,
            threadPool,
            getMockPrefetchSettingsSupplier(),
            null
        );
        try {
            try (IndexInput indexInput = reopenedDirectory.openInput(fileName, IOContext.DEFAULT)) {
                assertTrue(getSwitchableIndexInputFromWrapper(indexInput).isCachedFromRemote());
                indexInput.readByte();
            }
        } finally {
            reopenedDirectory.close();
        }
    }

    public void testCloseRemovesOnlyTheFullFileThatMatchesTheUploadedChecksum() throws Exception {
        String uploadedFile = "_0.si";
        String staleFile = "_0.cfe";
        writeLuceneFile(tieredDirectory, uploadedFile, 8);
        writeLuceneFile(tieredDirectory, staleFile, 8);
        remoteSegmentStoreDirectory.copyFrom(localDirectory, uploadedFile, uploadedFile, IOContext.DEFAULT);
        assertTrue(remoteSegmentStoreDirectory.getSegmentsUploadedToRemoteStore().containsKey(staleFile));
        Path uploadedFullPath = getFilePath(localDirectory, uploadedFile);
        Path staleFullPath = getFilePath(localDirectory, staleFile);

        tieredDirectory.close();

        assertNull(fileCache.getRef(uploadedFullPath));
        assertBusy(() -> {
            // Windows may transiently deny deletion; FileCache retains the LRU node so prune can retry it.
            fileCache.prune(path -> path.equals(uploadedFullPath));
            assertFalse(Files.exists(uploadedFullPath));
        });
        assertNotNull(fileCache.getRef(staleFullPath));
        assertTrue(Files.exists(staleFullPath));
    }

    public void testCloseWaitsForCacheFilePublicationAndDrainsTheEntry() throws Exception {
        populateData();
        String fileName = "_0.si";
        try (DemotionTestContext context = newDemotionTestContext(fileName, Settings.EMPTY, true)) {
            String publishedFile = "_published.si";
            Path switchablePath = getFilePathSwitchable(context.localDirectory, publishedFile);
            IndexOutput output = context.directory.createOutput(publishedFile, IOContext.DEFAULT);
            output.writeByte((byte) 1);
            CountDownLatch entryPublished = new CountDownLatch(1);
            CountDownLatch finishPublication = new CountDownLatch(1);
            doAnswer(invocation -> {
                Object result = invocation.callRealMethod();
                entryPublished.countDown();
                assertTrue(finishPublication.await(10, TimeUnit.SECONDS));
                return result;
            }).when(context.fileCache).put(eq(switchablePath), any());

            AtomicReference<Throwable> publishFailure = new AtomicReference<>();
            Thread publishThread = new Thread(() -> {
                try {
                    output.close();
                } catch (Throwable t) {
                    publishFailure.set(t);
                }
            });
            publishThread.start();
            assertTrue(entryPublished.await(10, TimeUnit.SECONDS));
            assertNotNull(context.fileCache.getRef(switchablePath));

            AtomicReference<Throwable> closeFailure = new AtomicReference<>();
            Thread closeThread = new Thread(() -> {
                try {
                    context.directory.close();
                } catch (Throwable t) {
                    closeFailure.set(t);
                }
            });
            closeThread.start();
            awaitQueued(lifecycleGate(context.directory), closeThread);

            finishPublication.countDown();
            publishThread.join(10_000L);
            closeThread.join(10_000L);
            assertFalse(closeThread.isAlive());
            context.directoryClosed = true;
            assertNull(publishFailure.get());
            assertNull(closeFailure.get());
            assertNull(context.fileCache.getRef(switchablePath));

            clearInvocations(context.fileCache);
            expectThrows(AlreadyClosedException.class, () -> context.directory.cacheFile(publishedFile));
            verify(context.fileCache, never()).put(any(), any());
        }
    }

    public void testCloseTracksFilesAfterWeakOwnerIsCleared() throws Exception {
        populateData();
        String fileName = "_0.si";
        try (DemotionTestContext context = newDemotionTestContext(fileName, Settings.EMPTY)) {
            Map<String, ?> owners = fullFileOwners(context.directory);
            ((Reference<?>) owners.get(fileName)).clear();

            context.directory.afterSyncToRemote(fileName);

            assertFalse(Files.exists(getFilePath(context.localDirectory, fileName)));
            assertTrue(owners.containsKey(fileName));
            Path switchablePath = getFilePathSwitchable(context.localDirectory, fileName);
            assertNotNull(context.fileCache.getRef(switchablePath));

            context.closeDirectory();

            assertNull(context.fileCache.getRef(switchablePath));
            assertTrue(owners.isEmpty());
        }
    }

    public void testFailedClosePreservesCleanupInventory() throws Exception {
        populateData();
        String fileName = "_0.si";
        try (DemotionTestContext context = newDemotionTestContext(fileName, Settings.EMPTY, true)) {
            Path fullPath = getFilePath(context.localDirectory, fileName);
            doThrow(new IllegalStateException("removal failed")).when(context.fileCache).remove(fullPath);

            expectThrows(IllegalStateException.class, context::closeDirectory);

            assertTrue(fullFileOwners(context.directory).containsKey(fileName));
            doCallRealMethod().when(context.fileCache).remove(fullPath);
        }
    }

    public void testOperationsQueuedAfterCloseBeginsAreRejected() throws Exception {
        String activeCallbackFile = "_active-callback.si";
        String deletedFile = "_delete-after-close.si";
        String renamedFile = "_rename-after-close.si";
        String renameDestination = "_renamed-after-close.si";
        String lateCallbackFile = "_late-callback.si";
        String publishedFile = "_publish-after-close.si";
        try (LifecycleTestContext context = newLifecycleTestContext(activeCallbackFile, deletedFile, renamedFile, lateCallbackFile)) {
            IndexOutput output = context.directory.createOutput(publishedFile, IOContext.DEFAULT);
            output.writeByte((byte) 1);
            Path activeSwitchablePath = getFilePathSwitchable(context.localDirectory, activeCallbackFile);
            Path lateSwitchablePath = getFilePathSwitchable(context.localDirectory, lateCallbackFile);
            CountDownLatch activeCallbackBlocked = new CountDownLatch(1);
            CountDownLatch releaseActiveCallback = new CountDownLatch(1);
            doAnswer(invocation -> {
                activeCallbackBlocked.countDown();
                assertTrue(releaseActiveCallback.await(10, TimeUnit.SECONDS));
                return invocation.callRealMethod();
            }).when(context.fileCache).get(activeSwitchablePath);
            clearInvocations(context.fileCache);

            AtomicReference<Throwable> activeCallbackFailure = new AtomicReference<>();
            Thread activeCallbackThread = operationThread(
                "active-callback",
                activeCallbackFailure,
                () -> context.directory.afterSyncToRemote(activeCallbackFile)
            );
            AtomicReference<Throwable> closeFailure = new AtomicReference<>();
            Thread closeThread = operationThread("close", closeFailure, context.directory::close);
            AtomicReference<Throwable> deleteFailure = new AtomicReference<>();
            Thread deleteThread = operationThread("delete-after-close", deleteFailure, () -> context.directory.deleteFile(deletedFile));
            AtomicReference<Throwable> renameFailure = new AtomicReference<>();
            Thread renameThread = operationThread(
                "rename-after-close",
                renameFailure,
                () -> context.directory.rename(renamedFile, renameDestination)
            );
            AtomicReference<Throwable> publicationFailure = new AtomicReference<>();
            Thread publicationThread = operationThread("publish-after-close", publicationFailure, output::close);
            AtomicReference<Throwable> lateCallbackFailure = new AtomicReference<>();
            Thread lateCallbackThread = operationThread(
                "callback-after-close",
                lateCallbackFailure,
                () -> context.directory.afterSyncToRemote(lateCallbackFile)
            );

            try {
                activeCallbackThread.start();
                assertTrue(activeCallbackBlocked.await(10, TimeUnit.SECONDS));
                ReentrantReadWriteLock lifecycleGate = lifecycleGate(context.directory);

                closeThread.start();
                awaitQueued(lifecycleGate, closeThread);

                deleteThread.start();
                renameThread.start();
                publicationThread.start();
                lateCallbackThread.start();
                awaitQueued(lifecycleGate, deleteThread);
                awaitQueued(lifecycleGate, renameThread);
                awaitQueued(lifecycleGate, publicationThread);
                awaitQueued(lifecycleGate, lateCallbackThread);
            } finally {
                releaseActiveCallback.countDown();
                joinThread(activeCallbackThread);
                joinThread(closeThread);
                joinThread(deleteThread);
                joinThread(renameThread);
                joinThread(publicationThread);
                joinThread(lateCallbackThread);
            }

            context.directoryClosed = true;
            assertNull(activeCallbackFailure.get());
            assertNull(closeFailure.get());
            assertAlreadyClosed(deleteFailure.get(), "Directory is closed, cannot delete file [" + deletedFile + "]");
            assertAlreadyClosed(
                renameFailure.get(),
                "Directory is closed, cannot rename [" + renamedFile + "] to [" + renameDestination + "]"
            );
            assertAlreadyClosed(publicationFailure.get(), "Directory is closed, cannot cache file [" + publishedFile + "]");
            assertNull(lateCallbackFailure.get());
            verify(context.fileCache, never()).get(lateSwitchablePath);
        }
    }

    public void testFailedSwitchReleasesCreationReferenceAndLeavesFullFileReclaimable() throws Exception {
        populateData();
        String fileName = "_0.si";
        try (DemotionTestContext context = newDemotionTestContext(fileName, Settings.EMPTY, true)) {
            Path switchablePath = getFilePathSwitchable(context.localDirectory, fileName);
            Path fullPath = getFilePath(context.localDirectory, fileName);
            doThrow(new IllegalStateException("removal failed")).when(context.fileCache).remove(fullPath);

            context.directory.afterSyncToRemote(fileName);

            assertEquals(0, (int) context.fileCache.getRef(switchablePath));
            assertTrue(Files.exists(fullPath));
            assertEquals(0, (int) context.fileCache.getRef(fullPath));

            expectThrows(IllegalStateException.class, context::closeDirectory);
            doCallRealMethod().when(context.fileCache).remove(fullPath);
            context.fileCache.prune();
            assertNull(context.fileCache.getRef(fullPath));
            assertFalse(Files.exists(fullPath));
        }
    }

    public void testDelayedCallbackDoesNotTouchNewGenerationEntries() throws Exception {
        populateData();
        String fileName = "_0.si";
        try (DemotionTestContext context = newDemotionTestContext(fileName, Settings.EMPTY, true)) {
            Path directoryPath = context.localDirectory.getDirectory();
            Path switchablePath = getFilePathSwitchable(context.localDirectory, fileName);
            Path fullPath = getFilePath(context.localDirectory, fileName);
            context.closeDirectory();

            FSDirectory reopenedLocalDirectory = FSDirectory.open(directoryPath);
            TieredDirectory reopened = new TieredDirectory(
                reopenedLocalDirectory,
                remoteSegmentStoreDirectory,
                context.fileCache,
                threadPool,
                getMockPrefetchSettingsSupplier(),
                null
            );
            try {
                populateData();
                syncLocalAndRemoteForFile(reopenedLocalDirectory, fileName);
                reopened.cacheFile(fileName);
                CachedIndexInput published = context.fileCache.get(switchablePath);
                IndexInput reopenedInput = published.getIndexInput();
                byte firstByte = reopenedInput.readByte();
                context.fileCache.decRef(switchablePath);
                assertEquals(1, (int) context.fileCache.getRef(switchablePath));
                assertEquals(1, (int) context.fileCache.getRef(fullPath));
                clearInvocations(context.fileCache);
                context.directory.afterSyncToRemote(fileName);
                verify(context.fileCache, never()).remove(any(Path.class));
                verify(context.fileCache, never()).decRef(any(Path.class));
                assertEquals(1, (int) context.fileCache.getRef(switchablePath));
                assertEquals(1, (int) context.fileCache.getRef(fullPath));
                assertSame(published, context.fileCache.get(switchablePath));
                context.fileCache.decRef(switchablePath);
                reopenedInput.seek(0L);
                assertEquals(firstByte, reopenedInput.readByte());
            } finally {
                reopened.close();
            }
        }
    }

    public void testCompatibilityModeIgnoresDelayedCallbackAfterExplicitDeleteAndRecreate() throws Exception {
        assertDelayedCallbackDoesNotTouchExplicitReplacement(Settings.EMPTY);
    }

    public void testPressureModeIgnoresDelayedCallbackAfterExplicitDeleteAndRecreate() throws Exception {
        assertDelayedCallbackDoesNotTouchExplicitReplacement(getPressureDemotionSettings());
    }

    public void testDifferentFileOutputDoesNotWaitForCallbackIncarnationCheck() throws Exception {
        populateData();
        String callbackFile = "_0.si";
        String outputFile = "_different.si";
        try (DemotionTestContext context = newDemotionTestContext(callbackFile, Settings.EMPTY, true)) {
            Path callbackSwitchablePath = getFilePathSwitchable(context.localDirectory, callbackFile);
            CountDownLatch callbackValidated = new CountDownLatch(1);
            CountDownLatch finishCallback = new CountDownLatch(1);
            doAnswer(invocation -> {
                callbackValidated.countDown();
                assertTrue(finishCallback.await(10, TimeUnit.SECONDS));
                return invocation.callRealMethod();
            }).when(context.fileCache).get(callbackSwitchablePath);
            IndexOutput output = mock(IndexOutput.class);

            AtomicReference<Throwable> callbackFailure = new AtomicReference<>();
            Thread callbackThread = new Thread(() -> {
                try {
                    context.directory.afterSyncToRemote(callbackFile);
                } catch (Throwable t) {
                    callbackFailure.set(t);
                }
            });
            AtomicReference<Throwable> outputFailure = new AtomicReference<>();
            Thread outputThread = new Thread(() -> {
                try (IndexOutput ignored = context.directory.createOutputWithFileLock(outputFile, () -> output)) {
                    // Entering this block proves the different filename acquired its file lock.
                } catch (Throwable t) {
                    outputFailure.set(t);
                }
            });

            try {
                callbackThread.start();
                assertTrue(callbackValidated.await(10, TimeUnit.SECONDS));
                outputThread.start();
                assertBusy(() -> assertFalse(outputThread.isAlive()), 5, TimeUnit.SECONDS);
                assertNull(outputFailure.get());
            } finally {
                finishCallback.countDown();
                callbackThread.join(10_000L);
                outputThread.join(10_000L);
            }

            assertFalse(callbackThread.isAlive());
            assertFalse(outputThread.isAlive());
            assertNull(callbackFailure.get());
            assertNull(outputFailure.get());
            assertFalse(fileLocks(context.directory).hasLockedKeys());
        }
    }

    public void testRenameRejectsLiveDestinationOwner() throws Exception {
        populateData();
        String destination = "_0.si";
        String source = "_source.si";
        try (DemotionTestContext context = newDemotionTestContext(destination, Settings.EMPTY)) {
            writeLuceneFile(context.directory, source, 1);

            IOException failure = expectThrows(IOException.class, () -> context.directory.rename(source, destination));

            assertEquals("Cannot rename destination while a live file owner exists for [_0.si]", failure.getMessage());
            assertTrue(Files.exists(getFilePath(context.localDirectory, source)));
            assertTrue(Files.exists(getFilePath(context.localDirectory, destination)));
        }
    }

    public void testCreateOutputRejectsLiveRemoteOwner() throws Exception {
        populateData();
        String fileName = FILE_PRESENT_IN_REMOTE_ONLY;
        Path switchablePath = getFilePathSwitchable(localDirectory, fileName);
        try (IndexInput input = tieredDirectory.openInput(fileName, IOContext.DEFAULT)) {
            input.readByte();
        }
        assertEquals(0, (int) fileCache.getRef(switchablePath));

        FileAlreadyExistsException failure = expectThrows(
            FileAlreadyExistsException.class,
            () -> writeLuceneFile(tieredDirectory, fileName, 1, (byte) 1)
        );

        assertEquals(fileName, failure.getFile());
        assertEquals(0, (int) fileCache.getRef(switchablePath));
        try (IndexInput input = tieredDirectory.openInput(fileName, IOContext.DEFAULT)) {
            assertNotNull(input);
        }
    }

    public void testRemoteCacheMissRecreatesEvictedSwitchableEntry() throws Exception {
        populateData();
        String fileName = FILE_PRESENT_IN_REMOTE_ONLY;
        Path switchablePath = getFilePathSwitchable(localDirectory, fileName);
        try (IndexInput input = tieredDirectory.openInput(fileName, IOContext.DEFAULT)) {
            assertNotNull(input);
        }
        fileCache.prune(path -> path.equals(switchablePath));
        assertNull(fileCache.getRef(switchablePath));

        try (IndexInput input = tieredDirectory.openInput(fileName, IOContext.DEFAULT)) {
            assertNotNull(input);
        }
        assertEquals(0, (int) fileCache.getRef(switchablePath));
    }

    public void testPressureModeRetainsUntilEvictionTrigger() throws Exception {
        populateData();
        String fileName = "_0.si";
        try (DemotionTestContext context = newDemotionTestContext(fileName, getPressureDemotionSettings())) {
            Path retainedFile = getFilePath(context.localDirectory, fileName);
            Path retainedSwitchable = getFilePathSwitchable(context.localDirectory, fileName);
            context.directory.afterSyncToRemote(fileName);
            assertTrue(Files.exists(retainedFile));

            Path filler = context.localDirectory.getDirectory().resolve("filler");
            context.fileCache.put(filler, new TestCachedIndexInput(context.fileLength));
            context.controller.requestEvaluation();
            assertFalse(Files.exists(retainedFile));

            context.fileCache.remove(filler);
            String secondFile = "_1.si";
            Path secondRetainedFile = getFilePath(context.localDirectory, secondFile);
            Path secondSwitchable = getFilePathSwitchable(context.localDirectory, secondFile);
            writeLuceneFile(context.directory, secondFile, (int) context.fileLength - CodecUtil.footerLength(), (byte) 1);
            remoteSegmentStoreDirectory.copyFrom(context.localDirectory, secondFile, secondFile, IOContext.DEFAULT);
            context.directory.afterSyncToRemote(secondFile);
            assertTrue(Files.exists(secondRetainedFile));

            context.closeDirectory();
            assertFalse(Files.exists(secondRetainedFile));
            assertNull(context.fileCache.getRef(secondSwitchable));
            assertNull(context.fileCache.getRef(retainedSwitchable));
        }
    }

    public void testPressureModeSkipsActiveMergeInput() throws Exception {
        populateData();
        String fileName = "_0.si";
        try (DemotionTestContext context = newDemotionTestContext(fileName, getPressureDemotionSettings())) {
            Path retainedFile = getFilePath(context.localDirectory, fileName);
            Object mergeOwner = new Object();
            AtomicReference<Set<String>> mergingSegments = new AtomicReference<>(Set.of("_0"));
            try {
                context.directory.setMergingSegmentPredicate(mergeOwner, segment -> mergingSegments.get().contains(segment));
                context.directory.afterSyncToRemote(fileName);

                context.fileCache.put(
                    context.localDirectory.getDirectory().resolve("filler"),
                    new TestCachedIndexInput(context.fileLength)
                );
                context.controller.requestEvaluation();
                assertTrue(Files.exists(retainedFile));

                mergingSegments.set(Set.of());
                context.directory.onMergeFinished();
                assertFalse(Files.exists(retainedFile));
            } finally {
                context.directory.clearMergingSegmentPredicate(mergeOwner);
            }
        }
    }

    public void testCompatibilityModeSwitchesActiveMergeInputImmediately() throws Exception {
        populateData();
        String fileName = "_0.si";
        try (DemotionTestContext context = newDemotionTestContext(fileName, Settings.EMPTY)) {
            Path retainedFile = getFilePath(context.localDirectory, fileName);
            Object mergeOwner = new Object();
            try {
                context.directory.setMergingSegmentPredicate(mergeOwner, Set.of("_0")::contains);
                context.directory.afterSyncToRemote(fileName);

                assertFalse(Files.exists(retainedFile));
            } finally {
                context.directory.clearMergingSegmentPredicate(mergeOwner);
            }
        }
    }

    private void removeExtraFSFiles() throws IOException {
        HashSet<String> allFiles = new HashSet<>(Arrays.asList(localDirectory.listAll()));
        allFiles.stream().filter(FileTypeUtils::isExtraFSFile).forEach(file -> {
            try {
                localDirectory.deleteFile(file);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
    }

    @SuppressWarnings("unchecked")
    private static Map<String, FileCacheDemotionController.Registration> demotionRegistrations(TieredDirectory directory)
        throws ReflectiveOperationException {
        return (Map<String, FileCacheDemotionController.Registration>) privateField(
            directory,
            TieredDirectory.class,
            "demotionRegistrations"
        );
    }

    @SuppressWarnings("unchecked")
    private static KeyedLock<String> fileLocks(TieredDirectory directory) throws ReflectiveOperationException {
        return (KeyedLock<String>) privateField(directory, TieredDirectory.class, "fileLocks");
    }

    private static ReentrantReadWriteLock lifecycleGate(TieredDirectory directory) throws ReflectiveOperationException {
        return (ReentrantReadWriteLock) privateField(directory, TieredDirectory.class, "lifecycleGate");
    }

    @SuppressWarnings("unchecked")
    private static ReentrantLock keyedLock(KeyedLock<String> keyedLock, String key) throws ReflectiveOperationException {
        Map<String, ?> locks = (Map<String, ?>) privateField(keyedLock, KeyedLock.class, "map");
        Object lock = locks.get(key);
        assertNotNull("No active filename lock for [" + key + "]", lock);
        return (ReentrantLock) lock;
    }

    private static void blockFileCacheRemoval(
        FileCache fileCache,
        Path path,
        CountDownLatch removalStarted,
        CountDownLatch releaseRemoval
    ) {
        doAnswer(invocation -> {
            removalStarted.countDown();
            assertTrue("timed out waiting to release FileCache removal", releaseRemoval.await(10, TimeUnit.SECONDS));
            return invocation.callRealMethod();
        }).when(fileCache).remove(path);
    }

    private static Thread operationThread(String name, AtomicReference<Throwable> failure, CheckedRunnable operation) {
        return new Thread(() -> {
            try {
                operation.run();
            } catch (Throwable t) {
                failure.set(t);
            }
        }, name);
    }

    private static boolean awaitThreadCompletion(Thread thread) throws InterruptedException {
        thread.join(TimeUnit.SECONDS.toMillis(10));
        return thread.isAlive() == false;
    }

    private static void joinThread(Thread thread) throws InterruptedException {
        thread.join(TimeUnit.SECONDS.toMillis(10));
        assertFalse("thread did not finish: " + thread.getName(), thread.isAlive());
    }

    private static void awaitQueued(ReentrantLock lock, Thread thread) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (lock.hasQueuedThread(thread) == false) {
            if (thread.isAlive() == false) {
                throw new AssertionError("thread finished before queuing for filename lock: " + thread.getName());
            }
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("thread did not queue for filename lock: " + thread.getName());
            }
            Thread.onSpinWait();
        }
    }

    private static void awaitQueued(ReentrantReadWriteLock lock, Thread thread) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (lock.hasQueuedThread(thread) == false) {
            if (thread.isAlive() == false) {
                throw new AssertionError("thread finished before queuing for lifecycle gate: " + thread.getName());
            }
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("thread did not queue for lifecycle gate: " + thread.getName());
            }
            Thread.onSpinWait();
        }
    }

    private static void assertAlreadyClosed(Throwable failure, String message) {
        assertTrue("expected AlreadyClosedException but was " + failure, failure instanceof AlreadyClosedException);
        assertEquals(message, failure.getMessage());
    }

    @SuppressWarnings("unchecked")
    private static Map<Path, ?> controllerCandidates(FileCacheDemotionController controller) throws ReflectiveOperationException {
        return (Map<Path, ?>) privateField(controller, FileCacheDemotionController.class, "candidates");
    }

    private static Collection<?> controllerRotation(FileCacheDemotionController controller) throws ReflectiveOperationException {
        return (Collection<?>) privateField(controller, FileCacheDemotionController.class, "rotation");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, ?> fullFileOwners(TieredDirectory directory) throws ReflectiveOperationException {
        return (Map<String, ?>) privateField(directory, TieredDirectory.class, "fullFileOwners");
    }

    @SuppressForbidden(reason = "Test-only internal state inspection without widening production visibility")
    private static Object privateField(Object target, Class<?> owner, String name) throws ReflectiveOperationException {
        Field field = owner.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    private static void assertControllerHasNoQueuedCandidates(FileCacheDemotionController controller) throws ReflectiveOperationException {
        assertTrue(controllerCandidates(controller).isEmpty());
        assertTrue(controllerRotation(controller).isEmpty());
    }

    private static SwitchableIndexInput cachedSwitchableInput(FileCache fileCache, Path path) throws IOException {
        CachedIndexInput cachedInput = fileCache.get(path);
        assertNotNull(cachedInput);
        try {
            return (SwitchableIndexInput) cachedInput.getIndexInput();
        } finally {
            fileCache.decRef(path);
        }
    }

    public void testTieredDirectoryFactory() throws IOException {
        TieredDirectoryFactory factory = new TieredDirectoryFactory(getMockPrefetchSettingsSupplier(), null);
        FSDirectory factoryLocalDir = FSDirectory.open(createTempDir());
        IndexStorePlugin.DirectoryFactory localDirFactory = mock(IndexStorePlugin.DirectoryFactory.class);
        when(localDirFactory.newDirectory(any(), any())).thenReturn(factoryLocalDir);
        FileCache factoryFileCache = FileCacheFactory.createConcurrentLRUFileCache(FILE_CACHE_CAPACITY, 1);

        Directory result = factory.newDirectory(
            null,
            indexShard.shardPath(),
            localDirFactory,
            remoteSegmentStoreDirectory,
            factoryFileCache,
            threadPool
        );
        assertTrue(result instanceof TieredDirectory);
        result.close();
    }

    private void addFilesToDirectory(String[] files) throws IOException {
        for (String file : files) {
            IndexOutput indexOutput = tieredDirectory.createOutput(file, IOContext.DEFAULT);
            indexOutput.close();
        }
    }

    private void writeLuceneFile(Directory directory, String fileName, int contentLength) throws IOException {
        writeLuceneFile(directory, fileName, contentLength, (byte) 0);
    }

    private void writeLuceneFile(Directory directory, String fileName, int contentLength, byte value) throws IOException {
        try (IndexOutput indexOutput = directory.createOutput(fileName, IOContext.DEFAULT)) {
            byte[] content = new byte[contentLength];
            Arrays.fill(content, value);
            indexOutput.writeBytes(content, contentLength);
            CodecUtil.writeFooter(indexOutput);
        }
    }

    private void assertDelayedCallbackDoesNotTouchExplicitReplacement(Settings settings) throws Exception {
        populateData();
        String fileName = "_0.si";
        try (DemotionTestContext context = newDemotionTestContext(fileName, settings)) {
            Path switchablePath = getFilePathSwitchable(context.localDirectory, fileName);
            Path fullPath = getFilePath(context.localDirectory, fileName);

            context.directory.deleteFile(fileName);
            writeLuceneFile(context.directory, fileName, (int) context.fileLength - CodecUtil.footerLength(), (byte) 1);

            CachedIndexInput cachedInput = context.fileCache.get(switchablePath);
            SwitchableIndexInput replacement = (SwitchableIndexInput) cachedInput.getIndexInput();
            context.fileCache.decRef(switchablePath);
            assertEquals(1, (int) context.fileCache.getRef(switchablePath));
            assertEquals(1, (int) context.fileCache.getRef(fullPath));

            context.directory.afterSyncToRemote(fileName);

            assertFalse(replacement.hasSwitchedToRemote());
            assertEquals(1, (int) context.fileCache.getRef(switchablePath));
            assertEquals(1, (int) context.fileCache.getRef(fullPath));
            assertTrue(Files.exists(fullPath));
            assertTrue(demotionRegistrations(context.directory).isEmpty());
            try (IndexInput input = context.directory.openInput(fileName, IOContext.DEFAULT)) {
                assertEquals(1, input.readByte());
            }
        }
    }

    private Settings getPressureDemotionSettings() {
        return Settings.builder()
            .put(FullFileDemotionSettings.MODE.getKey(), FullFileDemotionSettings.Mode.PRESSURE.name())
            .put(FullFileDemotionSettings.TRIGGER_WATERMARK.getKey(), 0.75d)
            .put(FullFileDemotionSettings.TARGET_WATERMARK.getKey(), 0.60d)
            .build();
    }

    private LifecycleTestContext newLifecycleTestContext(String... fileNames) throws IOException {
        FSDirectory testLocalDirectory = FSDirectory.open(createTempDir());
        FileCache testFileCache = spy(FileCacheFactory.createConcurrentLRUFileCache(FILE_CACHE_CAPACITY, 16));
        TieredDirectory testDirectory = new TieredDirectory(
            testLocalDirectory,
            remoteSegmentStoreDirectory,
            testFileCache,
            threadPool,
            getMockPrefetchSettingsSupplier(),
            null
        );
        LifecycleTestContext context = new LifecycleTestContext(testLocalDirectory, testFileCache, testDirectory);
        try {
            for (int i = 0; i < fileNames.length; i++) {
                String fileName = fileNames[i];
                writeLuceneFile(testLocalDirectory, fileName, 8, (byte) (i + 1));
                remoteSegmentStoreDirectory.copyFrom(testLocalDirectory, fileName, fileName, IOContext.DEFAULT);
                testDirectory.cacheFile(fileName);
            }
            return context;
        } catch (IOException | RuntimeException | Error e) {
            try {
                context.close();
            } catch (IOException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw e;
        }
    }

    private DemotionTestContext newDemotionTestContext(String fileName, Settings settings) throws IOException {
        return newDemotionTestContext(fileName, settings, false);
    }

    private DemotionTestContext newDemotionTestContext(String fileName, Settings settings, boolean spyFileCache) throws IOException {
        FSDirectory demotionLocalDirectory = FSDirectory.open(createTempDir());
        long fileLength = remoteSegmentStoreDirectory.fileLength(fileName);
        FileCache demotionFileCache = FileCacheFactory.createConcurrentLRUFileCache(fileLength * 2L, 1);
        if (spyFileCache) {
            demotionFileCache = spy(demotionFileCache);
        }
        ClusterSettings clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        ExecutorService executor = mock(ExecutorService.class);
        doAnswer(invocation -> {
            ((Runnable) invocation.getArgument(0)).run();
            return null;
        }).when(executor).execute(any(Runnable.class));
        ThreadPool controllerThreadPool = mock(ThreadPool.class);
        when(controllerThreadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(executor);
        FileCacheDemotionController controller = new FileCacheDemotionController(
            demotionFileCache,
            controllerThreadPool,
            new FullFileDemotionSettings(clusterSettings)
        );
        controller.start();

        TieredDirectory directory = new TieredDirectory(
            demotionLocalDirectory,
            remoteSegmentStoreDirectory,
            demotionFileCache,
            threadPool,
            getMockPrefetchSettingsSupplier(),
            controller
        );
        writeLuceneFile(demotionLocalDirectory, fileName, (int) fileLength - CodecUtil.footerLength());
        remoteSegmentStoreDirectory.copyFrom(demotionLocalDirectory, fileName, fileName, IOContext.DEFAULT);
        directory.cacheFile(fileName);
        return new DemotionTestContext(demotionLocalDirectory, demotionFileCache, controller, directory, fileLength);
    }

    private static final class DemotionTestContext implements AutoCloseable {
        private final FSDirectory localDirectory;
        private final FileCache fileCache;
        private final FileCacheDemotionController controller;
        private final TieredDirectory directory;
        private final long fileLength;
        private boolean directoryClosed;

        private DemotionTestContext(
            FSDirectory localDirectory,
            FileCache fileCache,
            FileCacheDemotionController controller,
            TieredDirectory directory,
            long fileLength
        ) {
            this.localDirectory = localDirectory;
            this.fileCache = fileCache;
            this.controller = controller;
            this.directory = directory;
            this.fileLength = fileLength;
        }

        private void closeDirectory() throws IOException {
            if (directoryClosed == false) {
                directoryClosed = true;
                directory.close();
            }
        }

        @Override
        public void close() throws IOException {
            try {
                closeDirectory();
            } finally {
                try {
                    controller.close();
                } finally {
                    fileCache.clear();
                }
            }
        }
    }

    private static final class LifecycleTestContext implements AutoCloseable {
        private final FSDirectory localDirectory;
        private final FileCache fileCache;
        private final TieredDirectory directory;
        private boolean directoryClosed;

        private LifecycleTestContext(FSDirectory localDirectory, FileCache fileCache, TieredDirectory directory) {
            this.localDirectory = localDirectory;
            this.fileCache = fileCache;
            this.directory = directory;
        }

        @Override
        public void close() throws IOException {
            try {
                if (directoryClosed == false) {
                    directory.close();
                }
            } finally {
                directoryClosed = true;
                try {
                    fileCache.clear();
                } finally {
                    localDirectory.close();
                }
            }
        }
    }

    private static final class TestCachedIndexInput implements CachedIndexInput {
        private final long length;

        private TestCachedIndexInput(long length) {
            this.length = length;
        }

        @Override
        public IndexInput getIndexInput() {
            return null;
        }

        @Override
        public long length() {
            return length;
        }

        @Override
        public boolean isClosed() {
            return false;
        }

        @Override
        public void close() {}
    }

    private static final class RegistrationTestContext implements AutoCloseable {
        private final FileCache fileCache;
        private final FileCacheDemotionController controller;
        private Path firstPath;
        private Path secondPath;

        private RegistrationTestContext() {
            fileCache = spy(
                new FileCache(
                    SegmentedCache.<Path, CachedIndexInput>builder()
                        .capacity(100L)
                        .concurrencyLevel(1)
                        .weigher(CachedIndexInput::length)
                        .listener(notification -> {})
                        .build()
                )
            );
            ThreadPool threadPool = mock(ThreadPool.class);
            controller = new FileCacheDemotionController(
                fileCache,
                threadPool,
                new FullFileDemotionSettings(
                    new ClusterSettings(getPressureDemotionSettingsForRegistration(), ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
                )
            );
            controller.start();
        }

        private FileCacheDemotionController.Registration addRegistration(String name) throws IOException {
            Path path = Path.of("registration-tests", name).toAbsolutePath();
            if (firstPath == null) {
                firstPath = path;
            } else {
                secondPath = path;
            }
            SwitchableIndexInput switchableInput = mock(SwitchableIndexInput.class);
            when(switchableInput.length()).thenReturn(0L);
            doAnswer(invocation -> {
                fileCache.decRef(path);
                return null;
            }).when(switchableInput).releaseSwitchableCreationReference();
            CachedIndexInput cachedInput = new CachedIndexInput() {
                @Override
                public IndexInput getIndexInput() {
                    return switchableInput;
                }

                @Override
                public long length() {
                    return 0L;
                }

                @Override
                public boolean isClosed() {
                    return false;
                }

                @Override
                public void close() {}
            };
            fileCache.put(path, cachedInput);
            return controller.register(path, cachedInput, () -> false, () -> {});
        }

        @Override
        public void close() {
            controller.close();
            fileCache.clear();
        }

        private static Settings getPressureDemotionSettingsForRegistration() {
            return Settings.builder()
                .put(FullFileDemotionSettings.MODE.getKey(), FullFileDemotionSettings.Mode.PRESSURE.name())
                .put(FullFileDemotionSettings.TRIGGER_WATERMARK.getKey(), 0.75d)
                .put(FullFileDemotionSettings.TARGET_WATERMARK.getKey(), 0.60d)
                .build();
        }
    }

    private SwitchableIndexInput getSwitchableIndexInputFromWrapper(IndexInput indexInput) {
        assertTrue(indexInput instanceof SwitchableIndexInputWrapper);
        return (SwitchableIndexInput) (((FilterIndexInput) indexInput).getDelegate());
    }

    private void decRefToZero(Path path) {
        int refCount = fileCache.getRef(path);
        for (int i = 0; i < refCount; i++) {
            fileCache.decRef(path);
        }
    }

    private void createUnclosedOwnerAndDescendants(Path path) throws IOException {
        IndexInput owner = tieredDirectory.openInput(FILE_PRESENT_LOCALLY, IOContext.DEFAULT);
        IndexInput clone = owner.clone();
        IndexInput cloneOfClone = clone.clone();
        assertEquals(1, (int) fileCache.getRef(path));
        Reference.reachabilityFence(cloneOfClone);
    }

    private void triggerGarbageCollectionAndAssertClonesClosed(Path path) {
        try {
            assertBusy(() -> {
                System.gc();
                assertEquals("Expected refCount to drop to original count", (int) fileCache.getRef(path), 0);
            }, 5, TimeUnit.SECONDS);
        } catch (Exception e) {
            logger.error("Exception thrown while triggering gc", e);
            fail();
        }
    }

    private void assertNestedInputsShareFirstGenerationReference(ChildInputFactory childFactory) throws IOException {
        Path path = getFilePathSwitchable(localDirectory, FILE_PRESENT_LOCALLY);
        int initialRefCount = fileCache.getRef(path);

        IndexInput owner = tieredDirectory.openInput(FILE_PRESENT_LOCALLY, IOContext.DEFAULT);
        IndexInput child = childFactory.create(owner, "child");
        IndexInput grandchild = childFactory.create(child, "grandchild");

        assertEquals(initialRefCount + 1, (int) fileCache.getRef(path));

        childFactory.create(grandchild, "proof").close();
        grandchild.close();
        child.close();
        assertEquals(initialRefCount + 1, (int) fileCache.getRef(path));

        owner.close();
        assertEquals(initialRefCount, (int) fileCache.getRef(path));
    }

    private void assertDescendantKeepsFirstGenerationOwnerAlive(ChildInputFactory childFactory) throws Exception {
        Path switchablePath = getFilePathSwitchable(localDirectory, FILE_PRESENT_LOCALLY);
        int initialSwitchableRefCount = fileCache.getRef(switchablePath);

        IndexInput owner = tieredDirectory.openInput(FILE_PRESENT_LOCALLY, IOContext.DEFAULT);
        IndexInput child = childFactory.create(owner, "child");
        IndexInput descendant = childFactory.create(child, "descendant");
        owner = null;
        child = null;

        for (int i = 0; i < 5; i++) {
            System.gc();
            fileCache.prune();
            Thread.sleep(25L);
            assertEquals(initialSwitchableRefCount + 1, (int) fileCache.getRef(switchablePath));
        }

        descendant.close();
        descendant = null;
        assertBusy(() -> {
            System.gc();
            assertEquals(initialSwitchableRefCount, (int) fileCache.getRef(switchablePath));
        }, 5, TimeUnit.SECONDS);
    }

    @FunctionalInterface
    private interface CheckedRunnable {
        void run() throws Exception;
    }

    @FunctionalInterface
    private interface ChildInputFactory {
        IndexInput create(IndexInput input, String description) throws IOException;
    }

    private boolean existsInLocalDirectory(String name) throws IOException {
        return Arrays.asList(localDirectory.listAll()).contains(name);
    }

    private boolean existsInRemoteDirectory(String name) throws IOException {
        return Arrays.asList(remoteSegmentStoreDirectory.listAll()).contains(name);
    }

    private boolean existsInTieredDirectory(String name) throws IOException {
        return Arrays.asList(tieredDirectory.listAll()).contains(name);
    }

    private boolean existsInFileCache(Path path) {
        return (fileCache.get(path) != null);
    }

    public void testStoreCloseDrainsRegistrationsOnlyAfterLastReference() throws Exception {
        populateData();
        String fileName = "_0.si";
        try (DemotionTestContext context = newDemotionTestContext(fileName, getPressureDemotionSettings())) {
            Path fullPath = getFilePath(context.localDirectory, fileName);
            Path switchablePath = getFilePathSwitchable(context.localDirectory, fileName);
            context.directory.afterSyncToRemote(fileName);
            Map<String, FileCacheDemotionController.Registration> registrations = demotionRegistrations(context.directory);
            assertEquals(1, registrations.size());
            assertEquals(1, controllerCandidates(context.controller).size());

            Store store = newWarmStore(context.directory);
            boolean extraReferenceHeld = false;
            try {
                store.incRef();
                extraReferenceHeld = true;
                store.close();

                assertTrue(store.isClosing());
                assertEquals(1, registrations.size());
                assertEquals(1, controllerCandidates(context.controller).size());
                assertNotNull(context.fileCache.getRef(fullPath));
                assertNotNull(context.fileCache.getRef(switchablePath));
                assertTrue(Arrays.asList(context.directory.listLocalFiles()).contains(fileName));

                extraReferenceHeld = false;
                releaseStoreReference(store, context);
                assertTrue(context.directoryClosed);

                assertTrue(registrations.isEmpty());
                assertTrue(controllerCandidates(context.controller).isEmpty());
                assertNull(context.fileCache.getRef(fullPath));
                assertNull(context.fileCache.getRef(switchablePath));
                assertFalse(Files.exists(fullPath));
                expectThrows(AlreadyClosedException.class, context.localDirectory::listAll);
            } finally {
                closeStoreAfterTest(store, context, extraReferenceHeld);
            }
        }
    }

    public void testFailedLastStoreReferenceReleaseLeavesDirectoryCleanupRetryable() throws Exception {
        populateData();
        String fileName = "_0.si";
        DemotionTestContext context = newDemotionTestContext(fileName, getPressureDemotionSettings());
        try (context) {
            context.directory.afterSyncToRemote(fileName);
            TieredDirectory failingDirectory = spy(context.directory);
            doThrow(new IOException("simulated directory close failure")).when(failingDirectory).close();
            Store store = newWarmStore(failingDirectory);
            boolean extraReferenceHeld = false;
            try {
                store.incRef();
                extraReferenceHeld = true;
                store.close();
                extraReferenceHeld = false;
                UncheckedIOException failure = expectThrows(UncheckedIOException.class, () -> releaseStoreReference(store, context));
                assertEquals("simulated directory close failure", failure.getCause().getMessage());
                assertFalse("the final reference was already consumed", store.tryIncRef());
                assertFalse(context.directoryClosed);
                assertFalse(demotionRegistrations(context.directory).isEmpty());
            } finally {
                closeStoreAfterTest(store, context, extraReferenceHeld);
            }
        }
        assertTrue(demotionRegistrations(context.directory).isEmpty());
        assertTrue(controllerCandidates(context.controller).isEmpty());
        expectThrows(AlreadyClosedException.class, context.localDirectory::listAll);
    }

    private static void releaseStoreReference(Store store, DemotionTestContext context) {
        if (store.decRef()) {
            context.directoryClosed = true;
        }
    }

    private static void closeStoreAfterTest(Store store, DemotionTestContext context, boolean extraReferenceHeld) {
        try {
            if (extraReferenceHeld) {
                releaseStoreReference(store, context);
            }
        } finally {
            if (store.isClosing() == false) {
                store.close();
                context.directoryClosed = true;
            }
        }
    }

    private Store newWarmStore(TieredDirectory directory) {
        IndexSettings warmSettings = IndexSettingsModule.newIndexSettings(
            indexShard.shardId().getIndexName(),
            Settings.builder()
                .put(IndexMetadata.SETTING_VERSION_CREATED, org.opensearch.Version.CURRENT)
                .put(IndexMetadata.SETTING_REPLICATION_TYPE, ReplicationType.SEGMENT)
                .put(IndexMetadata.SETTING_REMOTE_STORE_ENABLED, true)
                .put(IndexModule.IS_WARM_INDEX_SETTING.getKey(), true)
                .put(IndexModule.INDEX_COMPOSITE_STORE_TYPE_SETTING.getKey(), TieringUtils.TIERED_COMPOSITE_INDEX_TYPE)
                .build()
        );
        return new Store(indexShard.shardId(), warmSettings, directory, new DummyShardLock(indexShard.shardId()));
    }
}
