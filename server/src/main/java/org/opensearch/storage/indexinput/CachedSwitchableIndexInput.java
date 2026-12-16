/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.storage.indexinput;

import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.IndexInput;
import org.opensearch.index.store.RemoteSegmentStoreDirectory;
import org.opensearch.index.store.remote.filecache.CachedIndexInput;
import org.opensearch.index.store.remote.filecache.FileCache;
import org.opensearch.index.store.remote.utils.TransferManager;
import org.opensearch.storage.prefetch.TieredStoragePrefetchSettings;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import static org.opensearch.storage.utils.DirectoryUtils.getFilePath;
import static org.opensearch.storage.utils.DirectoryUtils.getFilePathSwitchable;

/**
 * A {@link CachedIndexInput} implementation that wraps a {@link SwitchableIndexInput} for use with the file cache.
 */
public class CachedSwitchableIndexInput implements CachedIndexInput {

    private final SwitchableIndexInput switchableIndexInput;
    private final AtomicBoolean isClosed;

    /**
     * Creates a switchable input using the default directory local/remote factories.
     */
    public CachedSwitchableIndexInput(
        FileCache fileCache,
        String fileName,
        FSDirectory localDirectory,
        RemoteSegmentStoreDirectory remoteDirectory,
        TransferManager transferManager,
        boolean cacheFromRemote,
        ThreadPool threadPool,
        Supplier<TieredStoragePrefetchSettings> tieredStoragePrefetchSettingsSupplier
    ) throws IOException {
        this(
            new SwitchableIndexInput(
                "SwitchableIndexInput (path=" + getFilePath(localDirectory, fileName) + ")",
                fileName,
                getFilePath(localDirectory, fileName),
                getFilePathSwitchable(localDirectory, fileName),
                fileCache,
                localDirectory,
                remoteDirectory,
                transferManager,
                cacheFromRemote,
                threadPool,
                tieredStoragePrefetchSettingsSupplier
            )
        );
    }

    /**
     * Creates a switchable input backed by an alternate local/remote input factory.
     */
    public CachedSwitchableIndexInput(
        FileCache fileCache,
        String fileName,
        FSDirectory localDirectory,
        RemoteSegmentStoreDirectory remoteDirectory,
        TransferManager transferManager,
        long fileLength,
        boolean cacheFromRemote,
        ThreadPool threadPool,
        Supplier<TieredStoragePrefetchSettings> tieredStoragePrefetchSettingsSupplier,
        SwitchableIndexInput.InputFactory inputFactory
    ) throws IOException {
        isClosed = new AtomicBoolean(false);
        String resourceDescription = "SwitchableIndexInput (path=" + getFilePath(localDirectory, fileName) + ")";
        switchableIndexInput = new SwitchableIndexInput(
            resourceDescription,
            fileName,
            getFilePath(localDirectory, fileName),
            getFilePathSwitchable(localDirectory, fileName),
            fileCache,
            localDirectory,
            remoteDirectory,
            transferManager,
            fileLength,
            cacheFromRemote,
            threadPool,
            tieredStoragePrefetchSettingsSupplier,
            inputFactory
        );
    }

    /**
     * Wraps an existing input for FileCache publication and removal-listener cleanup.
     */
    public CachedSwitchableIndexInput(SwitchableIndexInput switchableIndexInput) {
        this.isClosed = new AtomicBoolean(false);
        this.switchableIndexInput = switchableIndexInput;
    }

    @Override
    public IndexInput getIndexInput() {
        if (isClosed.get()) throw new AlreadyClosedException("Index input is already closed");
        return switchableIndexInput;
    }

    @Override
    public long length() {
        return 0;
    }

    @Override
    public boolean isClosed() {
        return isClosed.get();
    }

    @Override
    public synchronized void close() throws Exception {
        if (isClosed.get() == false) {
            // This runs inside the FileCache removal listener, which holds the segment lock of the switchable entry.
            switchableIndexInput.closeFromCacheRemoval();
            isClosed.set(true);
        }
    }
}
