/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.storage.indexinput;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.RandomAccessInput;
import org.apache.lucene.util.Version;
import org.opensearch.common.lucene.store.ByteArrayIndexInput;
import org.opensearch.common.util.io.IOUtils;
import org.opensearch.index.store.RemoteSegmentStoreDirectory;
import org.opensearch.index.store.remote.file.CleanerDaemonThreadLeakFilter;
import org.opensearch.index.store.remote.filecache.FileCache;
import org.opensearch.index.store.remote.filecache.FileCacheFactory;
import org.opensearch.index.store.remote.utils.TransferManager;
import org.opensearch.storage.directory.TieredStorageBaseTestCase;
import org.opensearch.storage.prefetch.TieredStoragePrefetchSettings;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import static org.opensearch.index.store.RemoteSegmentStoreDirectory.METADATA_FILES_TO_FETCH;
import static org.opensearch.test.RemoteStoreTestUtils.createMetadataFileBytes;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests the optional object lock that guards the read and navigation methods of {@link SwitchableIndexInput}.
 */
@ThreadLeakFilters(filters = CleanerDaemonThreadLeakFilter.class)
public class SwitchableIndexInputOptionalLockTests extends TieredStorageBaseTestCase {

    private static final String FILE_NAME = "_0.fdt";
    private static final int LENGTH = 64;
    private static final byte[] LOCAL_BYTES = bytes(0);
    private static final byte[] REMOTE_BYTES = bytes(LENGTH);

    private static final SwitchableIndexInput.InputFactory INPUT_FACTORY = new SwitchableIndexInput.InputFactory() {
        @Override
        public IndexInput openLocal() {
            return new ByteArrayIndexInput("local", LOCAL_BYTES);
        }

        @Override
        public IndexInput openRemote(long logicalOffset, long logicalLength) {
            return new ScriptedIndexInput("remote", new ByteArrayIndexInput("remote", REMOTE_BYTES));
        }
    };

    private static final List<HotOperation> HOT_OPERATIONS = List.of(
        new HotOperation("getFilePointer()", false, SwitchableIndexInput::getFilePointer),
        new HotOperation("seek(long)", true, input -> {
            input.seek(1L);
            return null;
        }),
        new HotOperation("length()", false, SwitchableIndexInput::length),
        new HotOperation("prefetch(long, long)", true, input -> {
            input.prefetch(0L, 1L);
            return null;
        }),
        new HotOperation("readByte()", true, SwitchableIndexInput::readByte),
        new HotOperation("readShort()", true, SwitchableIndexInput::readShort),
        new HotOperation("readInt()", true, SwitchableIndexInput::readInt),
        new HotOperation("readLong()", true, SwitchableIndexInput::readLong),
        new HotOperation("readVInt()", true, SwitchableIndexInput::readVInt),
        new HotOperation("readVLong()", true, SwitchableIndexInput::readVLong),
        new HotOperation("readBytes(byte[], int, int)", true, input -> {
            input.readBytes(new byte[2], 0, 2);
            return null;
        }),
        new HotOperation("readByte(long)", true, input -> input.readByte(1L)),
        new HotOperation("readShort(long)", true, input -> input.readShort(2L)),
        new HotOperation("readInt(long)", true, input -> input.readInt(4L)),
        new HotOperation("readLong(long)", true, input -> input.readLong(8L))
    );

    private final List<TestInput> inputs = new ArrayList<>();
    private FileCache fileCache;

    @Before
    public void setUpRemoteMetadataAndFileCache() throws IOException {
        setupRemoteSegmentStoreDirectory();
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                METADATA_FILES_TO_FETCH
            )
        ).thenReturn(List.of(metadataFilename));
        Map<String, String> metadata = Map.of(
            FILE_NAME,
            FILE_NAME + "::" + FILE_NAME + "__remote::checksum::" + LENGTH + "::" + Version.LATEST.major
        );
        when(remoteMetadataDirectory.getBlobStream(metadataFilename)).thenAnswer(
            invocation -> createMetadataFileBytes(metadata, indexShard.getLatestReplicationCheckpoint(), segmentInfos)
        );
        remoteSegmentStoreDirectory.init();
        fileCache = FileCacheFactory.createConcurrentLRUFileCache(FILE_CACHE_CAPACITY, 1);
    }

    @After
    public void closeInputsAndFileCache() throws IOException {
        try {
            for (TestInput input : inputs) {
                // Checked first because close() would block forever on a lock leaked by another thread.
                assertFalse("an operation leaked the object lock", input.lock.isLocked());
            }
            IOUtils.close(inputs);
        } finally {
            if (fileCache != null) {
                fileCache.closeIndexInputReferences();
                fileCache.clear();
            }
        }
    }

    public void testCloseBeforeLockAcquisitionRejectsOperation() throws IOException {
        for (HotOperation operation : HOT_OPERATIONS) {
            TestInput input = newInput();
            ScriptedIndexInput local = input.delegate();
            // Runs on the reading thread after its first ensureOpen, just before it takes the object lock.
            input.lock.runOnceBeforeLock(() -> closeUnchecked(input));

            expectThrows(AlreadyClosedException.class, () -> operation.apply(input));

            assertFalse(operation + " left the object lock held", input.lock.isLocked());
            assertEquals(operation + " reached the closed delegate", 0, local.calls());
        }
    }

    public void testCloseHoldingLockRejectsQueuedOperation() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            for (HotOperation operation : HOT_OPERATIONS) {
                TestInput input = newInput();
                ScriptedIndexInput local = input.delegate();
                CountDownLatch closeHoldsLock = new CountDownLatch(1);
                CountDownLatch releaseClose = new CountDownLatch(1);
                input.beforeLocalClose = () -> {
                    closeHoldsLock.countDown();
                    awaitLatch(releaseClose);
                };
                try {
                    Future<?> close = executor.submit(() -> {
                        input.close();
                        return null;
                    });
                    awaitLatch(closeHoldsLock);
                    Future<Object> read = submitAndAwaitQueuedOnLock(executor, input, operation);

                    releaseClose.countDown();
                    close.get(30, TimeUnit.SECONDS);

                    Throwable cause = expectThrows(ExecutionException.class, () -> read.get(30, TimeUnit.SECONDS)).getCause();
                    assertTrue(operation + " failed with " + cause, cause instanceof AlreadyClosedException);
                    assertFalse(operation + " left the object lock held", input.lock.isLocked());
                    assertEquals(operation + " reached the closed delegate", 0, local.calls());
                } finally {
                    releaseClose.countDown();
                }
            }
        } finally {
            assertTrue(terminate(executor));
        }
    }

    public void testOperationsQueuedBehindSwitchUseRemoteDelegate() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            for (HotOperation operation : HOT_OPERATIONS) {
                assertOperationQueuedBehindSwitchUsesRemoteDelegate(executor, operation);
            }
        } finally {
            assertTrue(terminate(executor));
        }
    }

    public void testOperationsAfterSwitchDoNotAcquireLock() throws IOException {
        TestInput input = newInput();
        ScriptedIndexInput local = input.delegate();
        input.switchToRemote();
        ScriptedIndexInput remote = input.delegate();
        remote.onCall = () -> assertFalse("the remote delegate ran under the object lock", input.lock.isLocked());
        int lockAttempts = input.lock.attempts();

        for (HotOperation operation : HOT_OPERATIONS) {
            operation.apply(input);
        }

        assertEquals("an operation tried to take the object lock after the switch", lockAttempts, input.lock.attempts());
        assertEquals(HOT_OPERATIONS.size(), remote.calls());
        assertEquals(0, local.calls());
    }

    public void testDelegateFailuresPropagateUnchangedAndReleaseLock() throws IOException {
        TestInput input = newInput();
        ScriptedIndexInput local = input.delegate();
        local.onCall = () -> assertTrue("the local delegate ran without the object lock", input.lock.isHeldByCurrentThread());
        assertDelegateFailuresPropagateUnchanged(input, local);

        input.switchToRemote();
        ScriptedIndexInput remote = input.delegate();
        remote.onCall = () -> assertFalse("the remote delegate ran under the object lock", input.lock.isLocked());
        assertDelegateFailuresPropagateUnchanged(input, remote);
    }

    public void testOperationsRejectedAfterClose() throws IOException {
        for (boolean switchBeforeClose : new boolean[] { false, true }) {
            TestInput input = newInput();
            ScriptedIndexInput local = input.delegate();
            if (switchBeforeClose) {
                input.switchToRemote();
            }
            ScriptedIndexInput delegate = input.delegate();
            input.close();
            int lockAttempts = input.lock.attempts();

            for (HotOperation operation : HOT_OPERATIONS) {
                expectThrows(AlreadyClosedException.class, () -> operation.apply(input));
            }

            assertEquals("a closed input tried to take the object lock", lockAttempts, input.lock.attempts());
            assertEquals(0, local.calls());
            assertEquals(0, delegate.calls());
        }
    }

    private void assertOperationQueuedBehindSwitchUsesRemoteDelegate(ExecutorService executor, HotOperation operation) throws Exception {
        TestInput input = newInput();
        ScriptedIndexInput local = input.delegate();
        CountDownLatch switchHoldsLock = new CountDownLatch(1);
        CountDownLatch releaseSwitch = new CountDownLatch(1);
        input.beforeRemoteOpen = () -> {
            switchHoldsLock.countDown();
            awaitLatch(releaseSwitch);
        };
        try {
            Future<?> switchToRemote = executor.submit(() -> {
                input.switchToRemote();
                return null;
            });
            awaitLatch(switchHoldsLock);
            Future<Object> read = submitAndAwaitQueuedOnLock(executor, input, operation);

            releaseSwitch.countDown();
            switchToRemote.get(30, TimeUnit.SECONDS);

            read.get(30, TimeUnit.SECONDS);
            assertTrue(input.hasSwitchedToRemote());
            assertEquals(operation + " did not call the remote delegate exactly once", 1, input.delegate().calls());
            assertEquals(operation + " called the stale local delegate", 0, local.calls());
            assertFalse(operation + " left the object lock held", input.lock.isLocked());
        } finally {
            releaseSwitch.countDown();
        }
    }

    private static Future<Object> submitAndAwaitQueuedOnLock(ExecutorService executor, TestInput input, InputOperation operation)
        throws Exception {
        AtomicReference<Thread> reader = new AtomicReference<>();
        Future<Object> future = executor.submit(() -> {
            reader.set(Thread.currentThread());
            return operation.apply(input);
        });
        // A thread waits for the object lock only after it passes the first ensureOpen and the switch check.
        assertBusy(() -> {
            assertNotNull(reader.get());
            assertTrue(input.lock.hasQueuedThread(reader.get()));
        });
        return future;
    }

    private static void assertDelegateFailuresPropagateUnchanged(TestInput input, ScriptedIndexInput delegate) {
        for (HotOperation operation : HOT_OPERATIONS) {
            List<Throwable> failures = new ArrayList<>(List.of(new IllegalStateException(operation.name()), new Error(operation.name())));
            if (operation.declaresIOException()) {
                failures.add(new IOException(operation.name()));
            }
            for (Throwable failure : failures) {
                delegate.failure = failure;

                Throwable thrown = expectThrows(Throwable.class, () -> operation.apply(input));

                assertSame(operation + " did not rethrow the delegate failure unchanged", failure, thrown);
                assertFalse(operation + " left the object lock held", input.lock.isLocked());
            }
        }
        delegate.failure = null;
    }

    private TestInput newInput() throws IOException {
        TestInput input = new TestInput(createTempDir());
        inputs.add(input);
        return input;
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertTrue("timed out waiting for the latch", latch.await(30, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static void closeUnchecked(IndexInput input) {
        try {
            input.close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static byte[] bytes(int first) {
        byte[] bytes = new byte[LENGTH];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) (first + i);
        }
        return bytes;
    }

    @FunctionalInterface
    private interface InputOperation {
        Object apply(SwitchableIndexInput input) throws IOException;
    }

    private record HotOperation(String name, boolean declaresIOException, InputOperation operation) implements InputOperation {
        @Override
        public Object apply(SwitchableIndexInput input) throws IOException {
            return operation.apply(input);
        }

        @Override
        public String toString() {
            return name;
        }
    }

    /**
     * Uses scripted delegates and a tracking object lock, and runs hooks while a close or a switch holds the object lock.
     */
    private final class TestInput extends SwitchableIndexInput {
        private final TrackingLock lock = new TrackingLock();
        private volatile Runnable beforeLocalClose = () -> {};
        private volatile Runnable beforeRemoteOpen = () -> {};

        private TestInput(Path directory) throws IOException {
            super(
                "test",
                FILE_NAME,
                directory.resolve(FILE_NAME),
                directory.resolve(FILE_NAME + "_switchable"),
                fileCache,
                null,
                remoteSegmentStoreDirectory,
                mock(TransferManager.class),
                LENGTH,
                false,
                threadPool,
                () -> mock(TieredStoragePrefetchSettings.class),
                INPUT_FACTORY
            );
            objectLock = lock;
        }

        private ScriptedIndexInput delegate() {
            return (ScriptedIndexInput) getUnderlyingIndexInput();
        }

        @Override
        protected IndexInput getLocalIndexInput() throws IOException {
            return new ScriptedIndexInput("local", super.getLocalIndexInput());
        }

        @Override
        protected IndexInput getRemoteIndexInput() throws IOException {
            beforeRemoteOpen.run();
            return super.getRemoteIndexInput();
        }

        @Override
        protected void closeLocalInput(IndexInput input) throws IOException {
            beforeLocalClose.run();
            super.closeLocalInput(input);
        }
    }

    /**
     * Counts calls and throws the configured failure instead of delegating.
     */
    private static final class ScriptedIndexInput extends IndexInput implements RandomAccessInput {
        private final IndexInput in;
        private final AtomicInteger calls = new AtomicInteger();
        private volatile Runnable onCall = () -> {};
        private volatile Throwable failure;

        private ScriptedIndexInput(String resourceDescription, IndexInput in) {
            super(resourceDescription);
            this.in = in;
        }

        private int calls() {
            return calls.get();
        }

        private void beforeCall() throws IOException {
            beforeUncheckedCall();
            if (failure instanceof IOException ioException) {
                throw ioException;
            }
        }

        private void beforeUncheckedCall() {
            calls.incrementAndGet();
            onCall.run();
            if (failure instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            if (failure instanceof Error error) {
                throw error;
            }
        }

        @Override
        public long getFilePointer() {
            beforeUncheckedCall();
            return in.getFilePointer();
        }

        @Override
        public void seek(long pos) throws IOException {
            beforeCall();
            in.seek(pos);
        }

        @Override
        public long length() {
            beforeUncheckedCall();
            return in.length();
        }

        @Override
        public void prefetch(long offset, long length) throws IOException {
            beforeCall();
            in.prefetch(offset, length);
        }

        @Override
        public byte readByte() throws IOException {
            beforeCall();
            return in.readByte();
        }

        @Override
        public short readShort() throws IOException {
            beforeCall();
            return in.readShort();
        }

        @Override
        public int readInt() throws IOException {
            beforeCall();
            return in.readInt();
        }

        @Override
        public long readLong() throws IOException {
            beforeCall();
            return in.readLong();
        }

        @Override
        public int readVInt() throws IOException {
            beforeCall();
            return in.readVInt();
        }

        @Override
        public long readVLong() throws IOException {
            beforeCall();
            return in.readVLong();
        }

        @Override
        public void readBytes(byte[] b, int offset, int len) throws IOException {
            beforeCall();
            in.readBytes(b, offset, len);
        }

        @Override
        public byte readByte(long pos) throws IOException {
            beforeCall();
            return ((RandomAccessInput) in).readByte(pos);
        }

        @Override
        public short readShort(long pos) throws IOException {
            beforeCall();
            return ((RandomAccessInput) in).readShort(pos);
        }

        @Override
        public int readInt(long pos) throws IOException {
            beforeCall();
            return ((RandomAccessInput) in).readInt(pos);
        }

        @Override
        public long readLong(long pos) throws IOException {
            beforeCall();
            return ((RandomAccessInput) in).readLong(pos);
        }

        @Override
        public IndexInput slice(String sliceDescription, long offset, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() throws IOException {
            in.close();
        }
    }

    /**
     * Counts lock attempts and can run an action on the locking thread before it waits for the lock.
     */
    private static final class TrackingLock implements Lock {
        private final ReentrantLock delegate = new ReentrantLock();
        private final AtomicInteger attempts = new AtomicInteger();
        private final AtomicReference<Runnable> beforeLock = new AtomicReference<>();

        private void runOnceBeforeLock(Runnable action) {
            beforeLock.set(action);
        }

        private int attempts() {
            return attempts.get();
        }

        private boolean isLocked() {
            return delegate.isLocked();
        }

        private boolean isHeldByCurrentThread() {
            return delegate.isHeldByCurrentThread();
        }

        private boolean hasQueuedThread(Thread thread) {
            return delegate.hasQueuedThread(thread);
        }

        @Override
        public void lock() {
            attempts.incrementAndGet();
            Runnable action = beforeLock.getAndSet(null);
            if (action != null) {
                action.run();
            }
            delegate.lock();
        }

        @Override
        public void lockInterruptibly() throws InterruptedException {
            attempts.incrementAndGet();
            delegate.lockInterruptibly();
        }

        @Override
        public boolean tryLock() {
            attempts.incrementAndGet();
            return delegate.tryLock();
        }

        @Override
        public boolean tryLock(long time, TimeUnit unit) throws InterruptedException {
            attempts.incrementAndGet();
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
    }
}
