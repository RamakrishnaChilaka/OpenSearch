/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.storage.indexinput;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.Version;
import org.opensearch.common.lucene.store.ByteArrayIndexInput;
import org.opensearch.index.store.RemoteSegmentStoreDirectory;
import org.opensearch.index.store.remote.file.CleanerDaemonThreadLeakFilter;
import org.opensearch.index.store.remote.filecache.FileCache;
import org.opensearch.index.store.remote.filecache.FileCacheFactory;
import org.opensearch.index.store.remote.utils.TransferManager;
import org.opensearch.storage.directory.TieredStorageBaseTestCase;
import org.opensearch.storage.prefetch.TieredStoragePrefetchSettings;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.opensearch.index.store.RemoteSegmentStoreDirectory.METADATA_FILES_TO_FETCH;
import static org.opensearch.test.RemoteStoreTestUtils.createMetadataFileBytes;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@ThreadLeakFilters(filters = CleanerDaemonThreadLeakFilter.class)
public class SwitchableIndexInputFailureTests extends TieredStorageBaseTestCase {

    private void initRemoteMetadataForFdt() throws IOException {
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                METADATA_FILES_TO_FETCH
            )
        ).thenReturn(List.of(metadataFilename));
        Map<String, String> metadata = Map.of("_0.fdt", "_0.fdt::_0.fdt__remote::checksum::4::" + Version.LATEST.major);
        when(remoteMetadataDirectory.getBlobStream(metadataFilename)).thenAnswer(
            invocation -> createMetadataFileBytes(metadata, indexShard.getLatestReplicationCheckpoint(), segmentInfos)
        );
        remoteSegmentStoreDirectory.init();
    }

    public void testCloneSwitchFailureKeepsLocalReadersAndFile() throws Exception {
        setupRemoteSegmentStoreDirectory();
        initRemoteMetadataForFdt();

        String fileName = "_0.fdt";
        byte[] contents = new byte[] { 1, 2, 3, 4 };
        Path directoryPath = createTempDir();
        Path fullFilePath = directoryPath.resolve(fileName);
        Path switchableFilePath = directoryPath.resolve(fileName + "_switchable");
        FileCache fileCache = FileCacheFactory.createConcurrentLRUFileCache(1_000_000L, 1);
        FSDirectory localDirectory = FSDirectory.open(directoryPath);

        SwitchableIndexInput root = null;
        SwitchableIndexInput clone = null;
        try {
            try (IndexOutput output = localDirectory.createOutput(fileName, IOContext.DEFAULT)) {
                output.writeBytes(contents, contents.length);
            }

            AtomicInteger remoteOpenCount = new AtomicInteger();
            SwitchableIndexInput.InputFactory inputFactory = new SwitchableIndexInput.InputFactory() {
                @Override
                public IndexInput openLocal() throws IOException {
                    return localDirectory.openInput(fileName, IOContext.DEFAULT);
                }

                @Override
                public IndexInput openRemote(long logicalOffset, long logicalLength) throws IOException {
                    if (remoteOpenCount.incrementAndGet() == 1) {
                        return new ByteArrayIndexInput("remote", contents);
                    }
                    throw new IOException("simulated clone switch failure");
                }
            };
            Supplier<TieredStoragePrefetchSettings> prefetchSettingsSupplier = () -> mock(TieredStoragePrefetchSettings.class);

            root = new SwitchableIndexInput(
                "root",
                fileName,
                fullFilePath,
                switchableFilePath,
                fileCache,
                localDirectory,
                remoteSegmentStoreDirectory,
                mock(TransferManager.class),
                contents.length,
                false,
                threadPool,
                prefetchSettingsSupplier,
                inputFactory
            );
            clone = root.clone();

            IOException exception = expectThrows(IOException.class, root::switchToRemote);

            assertEquals("simulated clone switch failure", exception.getMessage());
            assertEquals(2, remoteOpenCount.get());
            assertFalse(root.hasSwitchedToRemote());
            assertFalse(clone.hasSwitchedToRemote());
            assertTrue(Files.exists(fullFilePath));
            assertNotNull(fileCache.getRef(fullFilePath));
            assertInputContents(root, contents);
            assertInputContents(clone, contents);
        } finally {
            if (clone != null) {
                clone.close();
            }
            if (root != null) {
                root.close();
            }
            fileCache.closeIndexInputReferences();
            fileCache.clear();
            localDirectory.close();
        }
    }

    public void testPlainCloneSwitchDefersRemoteFetchFailure() throws Exception {
        setupRemoteSegmentStoreDirectory();
        initRemoteMetadataForFdt();

        String fileName = "_0.fdt";
        byte[] contents = new byte[] { 1, 2, 3, 4 };
        Path directoryPath = createTempDir();
        Path fullFilePath = directoryPath.resolve(fileName);
        Path switchableFilePath = directoryPath.resolve(fileName + "_switchable");
        FileCache fileCache = FileCacheFactory.createConcurrentLRUFileCache(1_000_000L, 1);
        FSDirectory localDirectory = FSDirectory.open(directoryPath);
        TransferManager transferManager = mock(TransferManager.class);
        when(transferManager.fetchBlob(any())).thenThrow(new IOException("simulated plain clone switch failure"));

        SwitchableIndexInput root = null;
        SwitchableIndexInput clone = null;
        try {
            try (IndexOutput output = localDirectory.createOutput(fileName, IOContext.DEFAULT)) {
                output.writeBytes(contents, contents.length);
            }
            Supplier<TieredStoragePrefetchSettings> prefetchSettingsSupplier = () -> mock(TieredStoragePrefetchSettings.class);
            root = new SwitchableIndexInput(
                "root",
                fileName,
                fullFilePath,
                switchableFilePath,
                fileCache,
                localDirectory,
                remoteSegmentStoreDirectory,
                transferManager,
                false,
                threadPool,
                prefetchSettingsSupplier
            );
            clone = root.clone();
            assertEquals(contents[0], clone.readByte());

            root.switchToRemote();

            assertTrue(root.hasSwitchedToRemote());
            assertTrue(clone.hasSwitchedToRemote());
            assertNull(fileCache.getRef(fullFilePath));
            clone.seek(0L);
            expectThrows(IOException.class, clone::readByte);
            assertTrue(root.hasSwitchedToRemote());
        } finally {
            if (clone != null) {
                clone.close();
            }
            if (root != null) {
                root.close();
            }
            fileCache.closeIndexInputReferences();
            fileCache.clear();
            localDirectory.close();
        }
    }

    private void assertInputContents(IndexInput input, byte[] expected) throws IOException {
        input.seek(0L);
        byte[] actual = new byte[expected.length];
        input.readBytes(actual, 0, actual.length);
        assertArrayEquals(expected, actual);
    }
}
