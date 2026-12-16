/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.storage.indexinput;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.lucene.store.IndexInput;
import org.opensearch.common.lucene.store.ByteArrayIndexInput;
import org.opensearch.index.store.remote.file.AbstractBlockIndexInput;
import org.opensearch.index.store.remote.file.CleanerDaemonThreadLeakFilter;
import org.opensearch.test.OpenSearchTestCase;

import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.endsWith;

@ThreadLeakFilters(filters = CleanerDaemonThreadLeakFilter.class)
public class LazyBlockIndexInputTests extends OpenSearchTestCase {
    private static final int BLOCK_SHIFT = 3;
    private static final int BLOCK_SIZE = 1 << BLOCK_SHIFT;

    public void testSeekDoesNotFetchUntilRead() throws Exception {
        TrackingBlockIndexInput delegate = new TrackingBlockIndexInput(bytes(32));
        try (LazyBlockIndexInput input = new LazyBlockIndexInput(delegate)) {
            input.seek(10L);

            assertEquals(10L, input.getFilePointer());
            assertEquals(0, delegate.fetchCount());

            assertEquals((byte) 10, input.readByte());
            assertEquals(11L, input.getFilePointer());
            assertEquals(1, delegate.fetchCount());
        }
    }

    public void testClonePreservesAlignedLiveBlock() throws Exception {
        TrackingBlockIndexInput delegate = new TrackingBlockIndexInput(bytes(32));
        try (LazyBlockIndexInput input = new LazyBlockIndexInput(delegate)) {
            assertEquals((byte) 0, input.readByte());
            assertEquals(1, delegate.fetchCount());

            try (LazyBlockIndexInput clone = input.clone(); LazyBlockIndexInput nestedClone = clone.clone()) {
                assertEquals(1L, clone.getFilePointer());
                assertEquals((byte) 1, clone.readByte());
                assertEquals(1L, nestedClone.getFilePointer());
                assertEquals((byte) 1, nestedClone.readByte());
                assertEquals(1, delegate.fetchCount());
                assertEquals(1L, input.getFilePointer());
            }
        }
    }

    public void testSequentialReadsReuseAlignedDelegateAndCrossBlocks() throws Exception {
        TrackingBlockIndexInput delegate = new TrackingBlockIndexInput(bytes(32));
        try (LazyBlockIndexInput input = new LazyBlockIndexInput(delegate)) {
            assertEquals((byte) 0, input.readByte());
            assertEquals((byte) 1, input.readByte());
            assertEquals(1, delegate.fetchCount());

            input.seek(BLOCK_SIZE - 2L);
            assertEquals(0x09080706, input.readInt());
            assertEquals(BLOCK_SIZE + 2L, input.getFilePointer());
            assertEquals(2, delegate.fetchCount());
        }
    }

    public void testPositionalReadCanMoveDelegateWithoutMovingLogicalPointer() throws Exception {
        TrackingBlockIndexInput delegate = new TrackingBlockIndexInput(bytes(32));
        try (LazyBlockIndexInput input = new LazyBlockIndexInput(delegate)) {
            input.seek(5L);

            assertEquals(0x11100F0E, input.readInt(14L));
            assertEquals(5L, input.getFilePointer());

            assertEquals((byte) 5, input.readByte());
            assertEquals(6L, input.getFilePointer());
            assertEquals(3, delegate.fetchCount());
        }
    }

    public void testBulkPositionalReadPreservesLogicalPointer() throws Exception {
        TrackingBlockIndexInput delegate = new TrackingBlockIndexInput(bytes(32));
        try (LazyBlockIndexInput input = new LazyBlockIndexInput(delegate)) {
            input.seek(3L);
            byte[] target = new byte[6];

            input.readBytes(14L, target, 0, target.length);

            assertArrayEquals(new byte[] { 14, 15, 16, 17, 18, 19 }, target);
            assertEquals(3L, input.getFilePointer());
            assertEquals((byte) 3, input.readByte());
        }
    }

    public void testSequentialReadBytesCrossesBlocksAndAdvancesPointer() throws Exception {
        TrackingBlockIndexInput delegate = new TrackingBlockIndexInput(bytes(32));
        try (LazyBlockIndexInput input = new LazyBlockIndexInput(delegate)) {
            input.seek(6L);
            byte[] target = new byte[12];

            input.readBytes(target, 0, target.length);

            assertArrayEquals(new byte[] { 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17 }, target);
            assertEquals(18L, input.getFilePointer());
            assertEquals(3, delegate.fetchCount());

            input.seek(input.length());
            input.readBytes(new byte[0], 0, 0);
            assertEquals(input.length(), input.getFilePointer());
        }
    }

    public void testPartialBulkReadFailureDoesNotAdvanceLogicalPointer() throws Exception {
        TrackingBlockIndexInput delegate = new TrackingBlockIndexInput(bytes(32));
        try (LazyBlockIndexInput input = new LazyBlockIndexInput(delegate)) {
            input.seek(6L);
            delegate.failFetchAfter(1);
            byte[] target = new byte[12];

            expectThrows(IOException.class, () -> input.readBytes(target, 0, target.length));
            assertEquals(6L, input.getFilePointer());

            input.readBytes(target, 0, target.length);
            assertArrayEquals(new byte[] { 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17 }, target);
            assertEquals(18L, input.getFilePointer());
        }
    }

    public void testFailedBlockFetchDoesNotAdvanceLogicalPointer() throws Exception {
        TrackingBlockIndexInput delegate = new TrackingBlockIndexInput(bytes(32));
        try (LazyBlockIndexInput input = new LazyBlockIndexInput(delegate)) {
            input.seek(10L);
            delegate.failNextFetch();

            expectThrows(IOException.class, input::readByte);
            assertEquals(10L, input.getFilePointer());

            assertEquals((byte) 10, input.readByte());
            assertEquals(11L, input.getFilePointer());
            assertEquals(2, delegate.fetchCount());
        }
    }

    public void testVariableLengthReadsAdvanceByConsumedBytes() throws Exception {
        byte[] data = bytes(32);
        data[2] = (byte) 0x81;
        data[3] = 0x01;
        TrackingBlockIndexInput delegate = new TrackingBlockIndexInput(data);
        try (LazyBlockIndexInput input = new LazyBlockIndexInput(delegate)) {
            input.seek(2L);
            assertEquals(129, input.readVInt());
            assertEquals(4L, input.getFilePointer());
        }

        byte[] longData = bytes(32);
        longData[0] = (byte) 0x81;
        longData[1] = 0x01;
        TrackingBlockIndexInput longDelegate = new TrackingBlockIndexInput(longData, 4);
        try (LazyBlockIndexInput input = new LazyBlockIndexInput(longDelegate)) {
            assertEquals(129L, input.readVLong());
            assertEquals(2L, input.getFilePointer());
        }
    }

    public void testCloneAndSliceKeepIndependentLogicalPointers() throws Exception {
        TrackingBlockIndexInput delegate = new TrackingBlockIndexInput(bytes(32));
        try (LazyBlockIndexInput input = new LazyBlockIndexInput(delegate)) {
            input.seek(10L);
            try (LazyBlockIndexInput clone = input.clone(); LazyBlockIndexInput slice = input.slice("slice", 4L, 8L)) {
                assertEquals(0, delegate.fetchCount());
                assertEquals(10L, clone.getFilePointer());
                assertEquals((byte) 10, clone.readByte());
                assertEquals(10L, input.getFilePointer());

                assertEquals(0L, slice.getFilePointer());
                assertEquals((byte) 4, slice.readByte());
                assertEquals(1L, slice.getFilePointer());
            }
        }
    }

    public void testPrefetchPreservesLogicalPointer() throws Exception {
        TrackingBlockIndexInput delegate = new TrackingBlockIndexInput(bytes(32));
        try (LazyBlockIndexInput input = new LazyBlockIndexInput(delegate)) {
            input.seek(12L);
            input.prefetch(0L, 16L);

            assertEquals(12L, input.getFilePointer());
            assertEquals(0, delegate.fetchCount());
            assertEquals(1, delegate.prefetchCount());
            assertEquals(0L, delegate.prefetchOffset());
            assertEquals(16L, delegate.prefetchLength());

            try (LazyBlockIndexInput slice = input.slice("slice", 4L, 8L)) {
                slice.prefetch(1L, 2L);
                assertEquals(0L, slice.getFilePointer());
                assertEquals(2, delegate.prefetchCount());
                assertEquals(5L, delegate.prefetchOffset());
                assertEquals(2L, delegate.prefetchLength());
            }
        }
    }

    public void testBoundsValidation() throws Exception {
        try (LazyBlockIndexInput input = new LazyBlockIndexInput(new TrackingBlockIndexInput(bytes(8)))) {
            input.seek(8L);
            expectThrows(EOFException.class, input::readByte);
            expectThrows(EOFException.class, () -> input.seek(-1L));
            expectThrows(EOFException.class, () -> input.readLong(1L));
            expectThrows(EOFException.class, () -> input.readBytes(7L, new byte[2], 0, 2));
        }
    }

    public void testConstructionCloneAndSliceDoNotRenderDelegate() throws Exception {
        TrackingBlockIndexInput delegate = new TrackingBlockIndexInput(bytes(32));
        String sliceDescription = "_0_Lucene90_0.dvd";
        try (
            LazyBlockIndexInput input = new LazyBlockIndexInput(delegate);
            LazyBlockIndexInput clone = input.clone();
            LazyBlockIndexInput slice = input.slice(sliceDescription, 4L, 8L);
            LazyBlockIndexInput sliceClone = slice.clone();
            LazyBlockIndexInput nestedSlice = slice.slice("randomaccess", 2L, 4L)
        ) {
            assertEquals(0, delegate.toStringCount());
            assertEquals(List.of(sliceDescription, "randomaccess"), delegate.sliceDescriptions());
            assertSame(sliceDescription, delegate.sliceDescriptions().get(0));
            assertEquals((byte) 4, slice.readByte());
            assertEquals((byte) 6, nestedSlice.readByte());
            assertEquals(0, delegate.toStringCount());
        }
    }

    public void testToStringAndEofMessagesRenderDelegateLazily() throws Exception {
        TrackingBlockIndexInput delegate = new TrackingBlockIndexInput(bytes(8));
        try (LazyBlockIndexInput input = new LazyBlockIndexInput(delegate); LazyBlockIndexInput slice = input.slice("slice", 2L, 4L)) {
            assertEquals(0, delegate.toStringCount());

            String inputDescription = "LazyBlockIndexInput(TrackingBlockIndexInput(tracking-block))";
            String sliceDescription = "LazyBlockIndexInput(TrackingBlockIndexInput(slice))";
            assertEquals(inputDescription, input.toString());
            assertEquals(sliceDescription, slice.toString());
            assertEquals(2, delegate.toStringCount());

            input.seek(8L);
            assertThat(expectThrows(EOFException.class, input::readByte).getMessage(), endsWith(": " + inputDescription));
            assertThat(expectThrows(EOFException.class, () -> input.seek(9L)).getMessage(), endsWith(": " + inputDescription));
            assertThat(expectThrows(EOFException.class, () -> input.readLong(1L)).getMessage(), endsWith(": " + inputDescription));
            assertThat(expectThrows(EOFException.class, () -> slice.readInt(1L)).getMessage(), endsWith(": " + sliceDescription));
        }
    }

    private static byte[] bytes(int length) {
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++) {
            bytes[i] = (byte) i;
        }
        return bytes;
    }

    private static final class TrackingBlockIndexInput extends AbstractBlockIndexInput {
        private final byte[] data;
        private final SharedState state;

        private TrackingBlockIndexInput(byte[] data) {
            this(data, BLOCK_SHIFT);
        }

        private TrackingBlockIndexInput(byte[] data, int blockSizeShift) {
            this(
                data,
                new SharedState(),
                builder().resourceDescription("tracking-block").offset(0L).length(data.length).blockSizeShift(blockSizeShift).isClone(false)
            );
        }

        private TrackingBlockIndexInput(byte[] data, SharedState state, Builder<?> builder) {
            super(builder);
            this.data = data;
            this.state = state;
        }

        @Override
        protected TrackingBlockIndexInput buildSlice(String sliceDescription, long offset, long length) {
            state.sliceDescriptions.add(sliceDescription);
            return new TrackingBlockIndexInput(
                data,
                state,
                builder().resourceDescription(sliceDescription)
                    .offset(this.offset + offset)
                    .length(length)
                    .blockSizeShift(blockSizeShift)
                    .isClone(true)
            );
        }

        @Override
        protected IndexInput fetchBlock(int blockId) throws IOException {
            int fetchAttempt = state.fetchCount.incrementAndGet();
            if (state.failOnFetchAttempt.compareAndSet(fetchAttempt, -1)) {
                throw new IOException("simulated block fetch failure");
            }
            int start = blockId * blockSize;
            int end = Math.min(data.length, start + blockSize);
            return new ByteArrayIndexInput("block-" + blockId, Arrays.copyOfRange(data, start, end));
        }

        @Override
        public TrackingBlockIndexInput clone() {
            TrackingBlockIndexInput clone = new TrackingBlockIndexInput(
                data,
                state,
                builder().resourceDescription("tracking-block-clone")
                    .offset(offset)
                    .length(length)
                    .blockSizeShift(blockSizeShift)
                    .isClone(true)
            );
            clone.cloneBlock(this);
            return clone;
        }

        @Override
        public void prefetch(long offset, long length) {
            state.prefetchCount.incrementAndGet();
            state.prefetchOffset = this.offset + offset;
            state.prefetchLength = length;
        }

        @Override
        public String toString() {
            state.toStringCount.incrementAndGet();
            return "TrackingBlockIndexInput(" + super.toString() + ")";
        }

        private int fetchCount() {
            return state.fetchCount.get();
        }

        private int toStringCount() {
            return state.toStringCount.get();
        }

        private List<String> sliceDescriptions() {
            return state.sliceDescriptions;
        }

        private void failNextFetch() {
            failFetchAfter(0);
        }

        private void failFetchAfter(int successfulFetches) {
            state.failOnFetchAttempt.set(state.fetchCount.get() + successfulFetches + 1);
        }

        private int prefetchCount() {
            return state.prefetchCount.get();
        }

        private long prefetchOffset() {
            return state.prefetchOffset;
        }

        private long prefetchLength() {
            return state.prefetchLength;
        }
    }

    private static final class SharedState {
        private final AtomicInteger fetchCount = new AtomicInteger();
        private final AtomicInteger failOnFetchAttempt = new AtomicInteger(-1);
        private final AtomicInteger prefetchCount = new AtomicInteger();
        private final AtomicInteger toStringCount = new AtomicInteger();
        private final List<String> sliceDescriptions = new ArrayList<>();
        private volatile long prefetchOffset;
        private volatile long prefetchLength;
    }
}
