/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.storage.indexinput;

import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.RandomAccessInput;
import org.opensearch.index.store.remote.file.AbstractBlockIndexInput;

import java.io.EOFException;
import java.io.IOException;
import java.util.Objects;

/**
 * Adds a logical cursor to a block-backed input so {@link #seek(long)} does not
 * materialize a block until the next sequential read.
 */
final class LazyBlockIndexInput extends IndexInput implements RandomAccessInput {
    private static final String RESOURCE_DESCRIPTION = "LazyBlockIndexInput";

    private final AbstractBlockIndexInput delegate;
    private final long length;
    private long logicalPosition;
    private boolean delegateAligned;

    LazyBlockIndexInput(AbstractBlockIndexInput delegate) {
        this(delegate, delegate.getFilePointer(), true);
    }

    private LazyBlockIndexInput(AbstractBlockIndexInput delegate, long logicalPosition, boolean delegateAligned) {
        // Every clone and slice lands here, so the delegate is rendered only when toString() is called.
        super(RESOURCE_DESCRIPTION);
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.length = delegate.length();
        this.logicalPosition = logicalPosition;
        this.delegateAligned = delegateAligned;
    }

    @Override
    public void close() throws IOException {
        try {
            delegate.close();
        } finally {
            delegateAligned = false;
        }
    }

    @Override
    public long getFilePointer() {
        return logicalPosition;
    }

    @Override
    public void seek(long pos) throws IOException {
        if (pos < 0L || pos > length()) {
            throw new EOFException("read past EOF: pos=" + pos + " vs length=" + length() + ": " + this);
        }
        logicalPosition = pos;
        delegateAligned = false;
    }

    @Override
    public long length() {
        return length;
    }

    @Override
    public byte readByte() throws IOException {
        ensureReadable(Byte.BYTES);
        alignDelegate();
        try {
            byte value = delegate.readByte();
            logicalPosition++;
            return value;
        } catch (IOException | RuntimeException e) {
            delegateAligned = false;
            throw e;
        }
    }

    @Override
    public short readShort() throws IOException {
        ensureReadable(Short.BYTES);
        alignDelegate();
        try {
            short value = delegate.readShort();
            logicalPosition += Short.BYTES;
            return value;
        } catch (IOException | RuntimeException e) {
            delegateAligned = false;
            throw e;
        }
    }

    @Override
    public int readInt() throws IOException {
        ensureReadable(Integer.BYTES);
        alignDelegate();
        try {
            int value = delegate.readInt();
            logicalPosition += Integer.BYTES;
            return value;
        } catch (IOException | RuntimeException e) {
            delegateAligned = false;
            throw e;
        }
    }

    @Override
    public long readLong() throws IOException {
        ensureReadable(Long.BYTES);
        alignDelegate();
        try {
            long value = delegate.readLong();
            logicalPosition += Long.BYTES;
            return value;
        } catch (IOException | RuntimeException e) {
            delegateAligned = false;
            throw e;
        }
    }

    @Override
    public int readVInt() throws IOException {
        ensureReadable(1L);
        alignDelegate();
        try {
            int value = delegate.readVInt();
            logicalPosition = delegate.getFilePointer();
            return value;
        } catch (IOException | RuntimeException e) {
            delegateAligned = false;
            throw e;
        }
    }

    @Override
    public long readVLong() throws IOException {
        ensureReadable(1L);
        alignDelegate();
        try {
            long value = delegate.readVLong();
            logicalPosition = delegate.getFilePointer();
            return value;
        } catch (IOException | RuntimeException e) {
            delegateAligned = false;
            throw e;
        }
    }

    @Override
    public void readBytes(byte[] b, int offset, int len) throws IOException {
        Objects.checkFromIndexSize(offset, len, b.length);
        ensureReadable(len);
        if (len == 0) {
            return;
        }
        alignDelegate();
        try {
            delegate.readBytes(b, offset, len);
            logicalPosition += len;
        } catch (IOException | RuntimeException e) {
            delegateAligned = false;
            throw e;
        }
    }

    @Override
    public byte readByte(long pos) throws IOException {
        validateRandomAccess(pos, Byte.BYTES);
        delegateAligned = false;
        return delegate.readByte(pos);
    }

    @Override
    public short readShort(long pos) throws IOException {
        validateRandomAccess(pos, Short.BYTES);
        delegateAligned = false;
        return delegate.readShort(pos);
    }

    @Override
    public int readInt(long pos) throws IOException {
        validateRandomAccess(pos, Integer.BYTES);
        delegateAligned = false;
        return delegate.readInt(pos);
    }

    @Override
    public long readLong(long pos) throws IOException {
        validateRandomAccess(pos, Long.BYTES);
        delegateAligned = false;
        return delegate.readLong(pos);
    }

    @Override
    public void readBytes(long pos, byte[] bytes, int offset, int length) throws IOException {
        Objects.checkFromIndexSize(offset, length, bytes.length);
        validateRandomAccess(pos, length);
        delegateAligned = false;
        delegate.readBytes(pos, bytes, offset, length);
    }

    @Override
    public LazyBlockIndexInput clone() {
        return new LazyBlockIndexInput(delegate.clone(), logicalPosition, delegateAligned);
    }

    @Override
    public LazyBlockIndexInput slice(String sliceDescription, long offset, long length) throws IOException {
        return new LazyBlockIndexInput((AbstractBlockIndexInput) delegate.slice(sliceDescription, offset, length), 0L, true);
    }

    @Override
    public void prefetch(long offset, long length) throws IOException {
        delegate.prefetch(offset, length);
    }

    @Override
    public String toString() {
        return "LazyBlockIndexInput(" + delegate + ")";
    }

    private void alignDelegate() throws IOException {
        assert delegateAligned == false || delegate.getFilePointer() == logicalPosition;
        if (delegateAligned == false) {
            delegate.seek(logicalPosition);
            delegateAligned = true;
        }
    }

    private void ensureReadable(long bytes) throws EOFException {
        if (logicalPosition > length - bytes) {
            throw new EOFException(
                "read past EOF: pos=" + logicalPosition + ", length=" + bytes + " vs fileLength=" + length + ": " + this
            );
        }
    }

    private void validateRandomAccess(long position, int bytes) throws EOFException {
        if (position < 0L || position > length - bytes) {
            throw new EOFException("read past EOF: pos=" + position + ", length=" + bytes + " vs fileLength=" + length + ": " + this);
        }
    }
}
