/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.storage;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.opensearch.action.admin.indices.close.CloseIndexRequest;
import org.opensearch.action.admin.indices.close.CloseIndexResponse;
import org.opensearch.action.admin.indices.delete.DeleteIndexRequest;
import org.opensearch.action.admin.indices.get.GetIndexRequest;
import org.opensearch.action.admin.indices.get.GetIndexResponse;
import org.opensearch.action.admin.indices.open.OpenIndexRequest;
import org.opensearch.action.admin.indices.open.OpenIndexResponse;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.SuppressForbidden;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.core.common.unit.ByteSizeUnit;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.index.IndexModule;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.store.CompositeDirectory;
import org.opensearch.index.store.remote.file.CleanerDaemonThreadLeakFilter;
import org.opensearch.index.store.remote.filecache.FileCache;
import org.opensearch.index.store.remote.utils.FileTypeUtils;
import org.opensearch.indices.IndicesService;
import org.opensearch.node.Node;
import org.opensearch.remotestore.RemoteStoreBaseIntegTestCase;
import org.opensearch.storage.demotion.FileCacheDemotionController;
import org.opensearch.storage.demotion.FullFileDemotionSettings;
import org.opensearch.storage.directory.TieredDirectory;
import org.opensearch.test.InternalTestCluster;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.opensearch.storage.utils.DirectoryUtils.getFilePathSwitchable;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertHitCount;

/**
 * Integration tests for basic warm index operations.
 *
 * @opensearch.experimental
 */
@ThreadLeakFilters(filters = CleanerDaemonThreadLeakFilter.class)
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0, supportsDedicatedMasters = false)
public class WarmIndexBasicIT extends RemoteStoreBaseIntegTestCase {

    protected static final String INDEX_NAME = "test-idx-1";
    protected static final int NUM_DOCS_IN_BULK = 1000;

    @Override
    protected boolean addMockIndexStorePlugin() {
        return false;
    }

    @Override
    protected boolean ignoreExternalCluster() {
        return true;
    }

    @Override
    protected Settings featureFlagSettings() {
        Settings.Builder featureSettings = Settings.builder();
        featureSettings.put(FeatureFlags.WRITABLE_WARM_INDEX_EXPERIMENTAL_FLAG, true);
        return featureSettings.build();
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal) {
        ByteSizeValue cacheSize = new ByteSizeValue(1, ByteSizeUnit.GB);
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal))
            .put(Node.NODE_SEARCH_CACHE_SIZE_SETTING.getKey(), cacheSize.toString())
            .build();
    }

    public void testWritableWarm() throws Exception {
        InternalTestCluster internalTestCluster = internalCluster();
        internalTestCluster.startClusterManagerOnlyNode();
        internalTestCluster.startDataAndWarmNodes(1);
        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .put(IndexModule.IS_WARM_INDEX_SETTING.getKey(), true)
            .put(IndexModule.INDEX_COMPOSITE_STORE_TYPE_SETTING.getKey(), "tiered-storage")
            .build();
        // create a tiered-storage warm index with 1p0r configuration
        assertAcked(client().admin().indices().prepareCreate(INDEX_NAME).setSettings(settings).get());

        // Verify from the cluster settings that the warm setting is true
        GetIndexResponse getIndexResponse = client().admin()
            .indices()
            .getIndex(new GetIndexRequest().indices(INDEX_NAME).includeDefaults(true))
            .get();
        Settings indexSettings = getIndexResponse.settings().get(INDEX_NAME);
        assertTrue(indexSettings.getAsBoolean(IndexModule.IS_WARM_INDEX_SETTING.getKey(), false));

        FileCache fileCache = internalTestCluster.getDataNodeInstance(Node.class).fileCache();
        IndexShard shard = internalTestCluster.getDataNodeInstance(IndicesService.class)
            .indexService(resolveIndex(INDEX_NAME))
            .getShardOrNull(0);
        TieredDirectory tieredDirectory = unwrapToTieredDirectory(shard.store().directory());
        Directory directory = tieredDirectory;

        // Ingesting some docs
        indexBulk(INDEX_NAME, NUM_DOCS_IN_BULK);
        flushAndRefresh(INDEX_NAME);

        // ensuring cluster is green after performing force-merge
        ensureGreen();
        assertPressureDemotionWiring(tieredDirectory, true);
        assertFalse(demotionController(tieredDirectory).isPressureDemotionActive());

        SearchResponse searchResponse = client().prepareSearch(INDEX_NAME).setQuery(QueryBuilders.matchAllQuery()).get();
        // Asserting that search returns same number of docs as ingested
        assertHitCount(searchResponse, NUM_DOCS_IN_BULK);

        // Ingesting docs again before force merge
        indexBulk(INDEX_NAME, NUM_DOCS_IN_BULK);
        flushAndRefresh(INDEX_NAME);

        // Force merging the index
        Set<String> filesBeforeMerge = new HashSet<>(Arrays.asList(directory.listAll()));
        client().admin().indices().prepareForceMerge(INDEX_NAME).setMaxNumSegments(1).get();
        flushAndRefresh(INDEX_NAME);
        Set<String> filesAfterMerge = new HashSet<>(Arrays.asList(directory.listAll()));

        Set<String> filesFromPreviousGenStillPresent = filesBeforeMerge.stream()
            .filter(filesAfterMerge::contains)
            .filter(file -> !FileTypeUtils.isLockFile(file))
            .filter(file -> !FileTypeUtils.isSegmentsFile(file))
            .collect(Collectors.toUnmodifiableSet());

        // Asserting that after merge all the files from previous gen are no more part of the directory
        assertTrue(filesFromPreviousGenStillPresent.isEmpty());

        // Asserting that files from previous gen are not present in File Cache as well
        CompositeDirectory compositeDir = (CompositeDirectory) directory;
        filesBeforeMerge.stream()
            .filter(file -> !FileTypeUtils.isLockFile(file))
            .filter(file -> !FileTypeUtils.isSegmentsFile(file))
            .forEach(file -> assertNull(fileCache.get(compositeDir.getFilePath(file))));

        // Deleting the index to avoid any file leaks
        assertAcked(client().admin().indices().delete(new DeleteIndexRequest(INDEX_NAME)).get());
    }

    public void testNestedReaderRemainsReadableAfterRemoteSwitch() throws Exception {
        InternalTestCluster internalTestCluster = internalCluster();
        internalTestCluster.startClusterManagerOnlyNode();
        internalTestCluster.startDataAndWarmNodes(1);
        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .put(IndexModule.IS_WARM_INDEX_SETTING.getKey(), true)
            .put(IndexModule.INDEX_COMPOSITE_STORE_TYPE_SETTING.getKey(), "tiered-storage")
            .build();
        assertAcked(client().admin().indices().prepareCreate(INDEX_NAME).setSettings(settings).get());
        ensureGreen();

        IndexShard shard = internalTestCluster.getDataNodeInstance(IndicesService.class)
            .indexService(resolveIndex(INDEX_NAME))
            .getShardOrNull(0);
        Directory storeDirectory = shard.store().directory();
        TieredDirectory tieredDirectory = unwrapToTieredDirectory(storeDirectory);
        FileCache fileCache = internalTestCluster.getDataNodeInstance(Node.class).fileCache();

        indexBulk(INDEX_NAME, 2);
        flushAndRefresh(INDEX_NAME);
        ensureGreen();

        assertBusy(
            () -> assertTrue(
                shard.getRemoteDirectory().getSegmentsUploadedToRemoteStore().keySet().stream().anyMatch(file -> file.endsWith(".si"))
            ),
            30,
            TimeUnit.SECONDS
        );
        String sourceFile = shard.getRemoteDirectory()
            .getSegmentsUploadedToRemoteStore()
            .keySet()
            .stream()
            .filter(file -> file.endsWith(".si"))
            .findFirst()
            .orElseThrow();
        int fileLength = Math.toIntExact(shard.getRemoteDirectory().getSegmentsUploadedToRemoteStore().get(sourceFile).getLength());
        byte[] expected = new byte[fileLength];
        try (IndexInput input = shard.getRemoteDirectory().openInput(sourceFile, IOContext.READONCE)) {
            input.readBytes(expected, 0, expected.length);
        }

        String fileName = "nested_reader_test.bin";
        try (IndexOutput output = tieredDirectory.createOutput(fileName, IOContext.DEFAULT)) {
            output.writeBytes(expected, expected.length);
        }
        Path switchablePath = getFilePathSwitchable(storeDirectory, fileName);
        int creationRefCount = fileCache.getRef(switchablePath);

        try (
            IndexInput owner = tieredDirectory.openInput(fileName, IOContext.DEFAULT);
            IndexInput child = owner.clone();
            IndexInput grandchild = child.slice("nested-reader", 0, child.length())
        ) {
            assertEquals(creationRefCount + 1, (int) fileCache.getRef(switchablePath));
            PlainActionFuture<Void> upload = PlainActionFuture.newFuture();
            shard.getRemoteDirectory().copyFrom(storeDirectory, fileName, IOContext.DEFAULT, upload, false);
            upload.actionGet(TimeValue.timeValueSeconds(30));

            tieredDirectory.afterSyncToRemote(fileName);

            assertEquals(1, (int) fileCache.getRef(switchablePath));
            assertFalse(Arrays.asList(tieredDirectory.listLocalFiles()).contains(fileName));
            byte[] actual = new byte[expected.length];
            grandchild.seek(0L);
            grandchild.readBytes(actual, 0, actual.length);
            assertArrayEquals(expected, actual);
        }
        assertEquals(0, (int) fileCache.getRef(switchablePath));

        assertAcked(client().admin().indices().delete(new DeleteIndexRequest(INDEX_NAME)).get());
    }

    public void testLocalDirectoryFilesAfterRefresh() throws Exception {
        InternalTestCluster internalTestCluster = internalCluster();
        internalTestCluster.startClusterManagerOnlyNode();
        internalTestCluster.startDataAndWarmNodes(1);
        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .put(IndexModule.IS_WARM_INDEX_SETTING.getKey(), true)
            .put(IndexModule.INDEX_COMPOSITE_STORE_TYPE_SETTING.getKey(), "tiered-storage")
            .build();
        assertAcked(client().admin().indices().prepareCreate(INDEX_NAME).setSettings(settings).get());

        IndexShard shard = internalTestCluster.getDataNodeInstance(IndicesService.class)
            .indexService(resolveIndex(INDEX_NAME))
            .getShardOrNull(0);

        TieredDirectory tieredDirectory = unwrapToTieredDirectory(shard.store().directory());

        indexBulk(INDEX_NAME, NUM_DOCS_IN_BULK);
        refresh(INDEX_NAME);

        waitUntil(() -> {
            try {
                String[] localFiles = tieredDirectory.listLocalFiles();
                // Full files are removed one by one as their switch finishes, and LazyBlockIndexInput
                // defers downloading remote blocks until the first read.
                return Arrays.stream(localFiles)
                    .filter(file -> !file.contains("block"))
                    .filter(file -> !file.contains("write.lock"))
                    .findAny()
                    .isEmpty();
            } catch (IOException ignored) {
                return false;
            }
        }, 30, TimeUnit.SECONDS);
        assertFalse(Arrays.stream(tieredDirectory.listLocalFiles()).anyMatch(file -> file.contains("block")));
        assertTrue(
            Arrays.stream(tieredDirectory.listLocalFiles())
                .filter(file -> !file.contains("block"))
                .filter(file -> !file.contains("write.lock"))
                .findAny()
                .isEmpty()
        );

        assertHitCount(client().prepareSearch(INDEX_NAME).setQuery(QueryBuilders.matchAllQuery()).get(), NUM_DOCS_IN_BULK);
        assertTrue(Arrays.stream(tieredDirectory.listLocalFiles()).anyMatch(file -> file.contains("block")));
        assertTrue(
            Arrays.stream(tieredDirectory.listLocalFiles())
                .filter(file -> !file.contains("block"))
                .filter(file -> !file.contains("write.lock"))
                .findAny()
                .isEmpty()
        );

        // Deleting the index to avoid any file leaks
        assertAcked(client().admin().indices().delete(new DeleteIndexRequest(INDEX_NAME)).get());
    }

    public void testPressureModeWatermarkDemotionPreservesSearch() throws Exception {
        try (AutoCloseable ignored = this::cleanupPressureModeTest) {
            PressureModeTestContext context = startPressureModeTest();
            updateFullFileDemotionSettings(
                Settings.builder()
                    .put(FullFileDemotionSettings.TRIGGER_WATERMARK.getKey(), 1.0e-9d)
                    .put(FullFileDemotionSettings.TARGET_WATERMARK.getKey(), 0.0d)
                    .build()
            );

            assertRetainedFilesDemoted(context);
            assertBlockBackedSearch(context);
        }
    }

    public void testDemotionModeUpdatesApplyAcrossIndices() throws Exception {
        try (AutoCloseable ignored = this::cleanupPressureModeTest) {
            PressureModeTestContext first = startPressureModeTest();
            PressureModeTestContext second = createPressureModeTestIndex(INDEX_NAME + "-second");
            FileCacheDemotionController controller = demotionController(first.directory());
            assertSame(controller, demotionController(second.directory()));
            updateFullFileDemotionSettings(
                Settings.builder().put(FullFileDemotionSettings.MODE.getKey(), FullFileDemotionSettings.Mode.COMPATIBILITY).build()
            );

            for (PressureModeTestContext context : new PressureModeTestContext[] { first, second }) {
                assertRetainedFilesDemoted(context);
                assertFalse(demotionController(context.directory()).isPressureDemotionActive());
                assertBlockBackedSearch(context);
            }

            assertAcked(
                client().admin()
                    .cluster()
                    .prepareUpdateSettings()
                    .setTransientSettings(
                        Settings.builder().put(FullFileDemotionSettings.MODE.getKey(), FullFileDemotionSettings.Mode.COMPATIBILITY)
                    )
                    .setPersistentSettings(
                        Settings.builder().put(FullFileDemotionSettings.MODE.getKey(), FullFileDemotionSettings.Mode.PRESSURE)
                    )
                    .get()
            );
            assertFalse(controller.isPressureDemotionActive());

            assertAcked(
                client().admin()
                    .cluster()
                    .prepareUpdateSettings()
                    .setTransientSettings(Settings.builder().putNull(FullFileDemotionSettings.MODE.getKey()))
                    .get()
            );
            updateFullFileDemotionSettings(
                Settings.builder()
                    .put(FullFileDemotionSettings.TRIGGER_WATERMARK.getKey(), 0.95d)
                    .put(FullFileDemotionSettings.TARGET_WATERMARK.getKey(), 0.90d)
                    .build()
            );
            assertTrue(controller.isPressureDemotionActive());
            for (String index : new String[] { INDEX_NAME, INDEX_NAME + "-second" }) {
                assertSame(controller, demotionController(tieredDirectory(index)));
                client().prepareIndex(index).setId("after-mode-change").setSource("field", "value").get();
                flushAndRefresh(index);
                assertHitCount(client().prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).get(), NUM_DOCS_IN_BULK + 1);
                assertBusy(() -> assertFalse(demotionRegistrationFiles(tieredDirectory(index)).isEmpty()));
            }

            updateFullFileDemotionSettings(
                Settings.builder().put(FullFileDemotionSettings.MODE.getKey(), FullFileDemotionSettings.Mode.COMPATIBILITY).build()
            );
            assertFalse(controller.isPressureDemotionActive());
            for (String index : new String[] { INDEX_NAME, INDEX_NAME + "-second" }) {
                assertBusy(() -> assertTrue(demotionRegistrationFiles(tieredDirectory(index)).isEmpty()));
                assertHitCount(client().prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).get(), NUM_DOCS_IN_BULK + 1);
            }
        }
    }

    private PressureModeTestContext startPressureModeTest() throws Exception {
        InternalTestCluster internalTestCluster = internalCluster();
        internalTestCluster.startClusterManagerOnlyNode();
        internalTestCluster.startDataAndWarmNodes(1);
        updateFullFileDemotionSettings(
            Settings.builder()
                .put(FullFileDemotionSettings.MODE.getKey(), FullFileDemotionSettings.Mode.PRESSURE.name())
                .put(FullFileDemotionSettings.TRIGGER_WATERMARK.getKey(), 0.99d)
                .put(FullFileDemotionSettings.TARGET_WATERMARK.getKey(), 0.98d)
                .build()
        );
        return createPressureModeTestIndex(INDEX_NAME);
    }

    private PressureModeTestContext createPressureModeTestIndex(String indexName) throws Exception {
        Settings indexSettings = Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .put(IndexModule.IS_WARM_INDEX_SETTING.getKey(), true)
            .put(IndexModule.INDEX_COMPOSITE_STORE_TYPE_SETTING.getKey(), "tiered-storage")
            .build();
        assertAcked(client().admin().indices().prepareCreate(indexName).setSettings(indexSettings).get());

        IndexShard shard = internalCluster().getDataNodeInstance(IndicesService.class)
            .indexService(resolveIndex(indexName))
            .getShardOrNull(0);
        TieredDirectory tieredDirectory = unwrapToTieredDirectory(shard.store().directory());
        assertPressureDemotionWiring(tieredDirectory, true);
        indexBulk(indexName, NUM_DOCS_IN_BULK);
        flushAndRefresh(indexName);
        client().admin().indices().prepareForceMerge(indexName).setMaxNumSegments(1).get();
        flushAndRefresh(indexName);
        ensureGreen();

        AtomicReference<Set<String>> retainedFiles = new AtomicReference<>();
        assertBusy(() -> {
            Set<String> uploadedFiles = shard.getRemoteDirectory().getSegmentsUploadedToRemoteStore().keySet();
            Set<String> registeredFiles = demotionRegistrationFiles(tieredDirectory);
            Set<String> retainedUploadedFiles = Arrays.stream(tieredDirectory.listLocalFiles())
                .filter(file -> FileTypeUtils.isBlockFile(file) == false)
                .filter(file -> FileTypeUtils.isLockFile(file) == false)
                .filter(file -> FileTypeUtils.isSegmentsFile(file) == false)
                .filter(uploadedFiles::contains)
                .filter(registeredFiles::contains)
                .collect(Collectors.toUnmodifiableSet());
            assertFalse(retainedUploadedFiles.isEmpty());
            assertFalse(hasBlockForAny(tieredDirectory.listLocalFiles(), retainedUploadedFiles));
            retainedFiles.set(retainedUploadedFiles);
        }, 30, TimeUnit.SECONDS);
        Set<String> retainedUploadedFiles = retainedFiles.get();
        assertHitCount(client().prepareSearch(indexName).setQuery(QueryBuilders.matchAllQuery()).setSize(10).get(), NUM_DOCS_IN_BULK);
        assertFalse(hasBlockForAny(tieredDirectory.listLocalFiles(), retainedUploadedFiles));
        return new PressureModeTestContext(indexName, tieredDirectory, retainedUploadedFiles);
    }

    private void assertRetainedFilesDemoted(PressureModeTestContext context) throws Exception {
        assertBusy(() -> {
            Set<String> localFiles = new HashSet<>(Arrays.asList(context.directory().listLocalFiles()));
            assertTrue(context.retainedUploadedFiles().stream().noneMatch(localFiles::contains));
            assertTrue(context.retainedUploadedFiles().stream().noneMatch(demotionRegistrationFiles(context.directory())::contains));
        }, 30, TimeUnit.SECONDS);
    }

    private void assertBlockBackedSearch(PressureModeTestContext context) throws Exception {
        SearchResponse searchResponse = client().prepareSearch(context.indexName())
            .setQuery(QueryBuilders.matchAllQuery())
            .setSize(10)
            .get();
        assertHitCount(searchResponse, NUM_DOCS_IN_BULK);
        assertBusy(
            () -> assertTrue(hasBlockForAny(context.directory().listLocalFiles(), context.retainedUploadedFiles())),
            30,
            TimeUnit.SECONDS
        );
    }

    private static boolean hasBlockForAny(String[] localFiles, Set<String> sourceFiles) {
        return Arrays.stream(localFiles)
            .anyMatch(
                localFile -> sourceFiles.stream()
                    .anyMatch(sourceFile -> localFile.startsWith(sourceFile + FileTypeUtils.BLOCK_FILE_IDENTIFIER))
            );
    }

    @SuppressWarnings("unchecked")
    private static Set<String> demotionRegistrationFiles(TieredDirectory directory) throws ReflectiveOperationException {
        return Set.copyOf(((Map<String, ?>) tieredDirectoryField(directory, "demotionRegistrations")).keySet());
    }

    private void updateFullFileDemotionSettings(Settings settings) {
        assertAcked(client().admin().cluster().prepareUpdateSettings().setPersistentSettings(settings).get());
    }

    private void cleanupPressureModeTest() throws Exception {
        for (String index : new String[] { INDEX_NAME, INDEX_NAME + "-second" }) {
            if (indexExists(index)) {
                assertAcked(client().admin().indices().delete(new DeleteIndexRequest(index)).get());
            }
        }
        Settings reset = Settings.builder()
            .putNull(FullFileDemotionSettings.TRIGGER_WATERMARK.getKey())
            .putNull(FullFileDemotionSettings.TARGET_WATERMARK.getKey())
            .putNull(FullFileDemotionSettings.MODE.getKey())
            .build();
        assertAcked(client().admin().cluster().prepareUpdateSettings().setPersistentSettings(reset).setTransientSettings(reset).get());
    }

    private TieredDirectory tieredDirectory(String indexName) {
        IndexShard shard = internalCluster().getDataNodeInstance(IndicesService.class)
            .indexService(resolveIndex(indexName))
            .getShardOrNull(0);
        return unwrapToTieredDirectory(shard.store().directory());
    }

    private static FileCacheDemotionController demotionController(TieredDirectory directory) throws ReflectiveOperationException {
        return (FileCacheDemotionController) tieredDirectoryField(directory, "demotionController");
    }

    @SuppressForbidden(reason = "Test-only internal state inspection without widening production visibility")
    private static Object tieredDirectoryField(TieredDirectory directory, String name) throws ReflectiveOperationException {
        Field field = TieredDirectory.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(directory);
    }

    private record PressureModeTestContext(String indexName, TieredDirectory directory, Set<String> retainedUploadedFiles) {
    }

    /**
     * Unwraps the directory chain (walking through FilterDirectory wrappers including
     * BucketedCompositeDirectory) to find the underlying TieredDirectory.
     */
    private static TieredDirectory unwrapToTieredDirectory(Directory directory) {
        Directory current = directory;
        while (current instanceof FilterDirectory) {
            if (current instanceof TieredDirectory) {
                return (TieredDirectory) current;
            }
            current = ((FilterDirectory) current).getDelegate();
        }
        if (current instanceof TieredDirectory) {
            return (TieredDirectory) current;
        }
        throw new IllegalArgumentException("Expected TieredDirectory but got: " + directory.getClass().getName());
    }

    private static void assertPressureDemotionWiring(TieredDirectory directory, boolean expected) {
        assertEquals(expected, directory.hasDemotionController());
        assertEquals(expected, directory.hasMergingSegmentPredicate());
    }

    protected long getDocCount(String indexName) {
        refresh(indexName);
        SearchResponse response = client().prepareSearch(indexName).setQuery(QueryBuilders.matchAllQuery()).setSize(0).get();
        return response.getHits().getTotalHits().value();
    }

    public void testCloseIndex() throws ExecutionException, InterruptedException {
        InternalTestCluster internalTestCluster = internalCluster();
        internalTestCluster.startClusterManagerOnlyNode();
        internalTestCluster.startDataAndWarmNodes(2);
        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .put(IndexModule.IS_WARM_INDEX_SETTING.getKey(), true)
            .put(IndexModule.INDEX_COMPOSITE_STORE_TYPE_SETTING.getKey(), "tiered-storage")
            .build();
        // create a warm index with 1p0r configuration
        assertAcked(client().admin().indices().prepareCreate(INDEX_NAME).setSettings(settings).get());

        // Verify from the cluster settings if the warm index setting is true
        GetIndexResponse getIndexResponse = client().admin()
            .indices()
            .getIndex(new GetIndexRequest().indices(INDEX_NAME).includeDefaults(true))
            .get();
        Settings indexSettings = getIndexResponse.settings().get(INDEX_NAME);
        assertTrue(indexSettings.getAsBoolean(IndexModule.IS_WARM_INDEX_SETTING.getKey(), false));
        // Ingesting some docs
        indexBulk(INDEX_NAME, NUM_DOCS_IN_BULK);
        flushAndRefresh(INDEX_NAME);

        // ensuring cluster is green after performing force-merge
        ensureGreen();

        long docCount = getDocCount(INDEX_NAME);
        CloseIndexResponse closeIndexResponse = client().admin().indices().close(new CloseIndexRequest(INDEX_NAME)).get();
        assertTrue(closeIndexResponse.isShardsAcknowledged());

        OpenIndexResponse openIndexResponse = client().admin().indices().open(new OpenIndexRequest(INDEX_NAME)).get();
        assertTrue(openIndexResponse.isShardsAcknowledged());

        long docCountUpdated = getDocCount(INDEX_NAME);
        assertEquals(docCountUpdated, docCount);
    }

    public void testWritableWarmPrimaryReplicaBoth() throws Exception {
        InternalTestCluster internalTestCluster = internalCluster();
        internalTestCluster.startClusterManagerOnlyNode();
        internalTestCluster.startDataAndWarmNodes(2);
        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
            .put(IndexModule.IS_WARM_INDEX_SETTING.getKey(), true)
            .put(IndexModule.INDEX_COMPOSITE_STORE_TYPE_SETTING.getKey(), "tiered-storage")
            .build();
        // create a tiered-storage warm index with 1p1r configuration
        assertAcked(client().admin().indices().prepareCreate(INDEX_NAME).setSettings(settings).get());

        // Verify from the cluster settings if the warm index setting is true
        GetIndexResponse getIndexResponse = client().admin()
            .indices()
            .getIndex(new GetIndexRequest().indices(INDEX_NAME).includeDefaults(true))
            .get();
        Settings indexSettings = getIndexResponse.settings().get(INDEX_NAME);
        assertTrue(indexSettings.getAsBoolean(IndexModule.IS_WARM_INDEX_SETTING.getKey(), false));

        // Ingesting some docs
        indexBulk(INDEX_NAME, NUM_DOCS_IN_BULK);
        flushAndRefresh(INDEX_NAME);

        // ensuring cluster is green after performing force-merge
        ensureGreen();
        waitForReplication(INDEX_NAME);

        SearchResponse searchResponse = client().prepareSearch(INDEX_NAME).setQuery(QueryBuilders.matchAllQuery()).get();
        // Asserting that search returns same number of docs as ingested
        assertHitCount(searchResponse, NUM_DOCS_IN_BULK);

        // Ingesting docs again before force merge
        indexBulk(INDEX_NAME, NUM_DOCS_IN_BULK);
        flushAndRefresh(INDEX_NAME);

        // Force merging the index
        client().admin().indices().prepareForceMerge(INDEX_NAME).setMaxNumSegments(1).get();
        flushAndRefresh(INDEX_NAME);

        ensureGreen();
        waitForReplication(INDEX_NAME);
        searchResponse = client().prepareSearch(INDEX_NAME).setQuery(QueryBuilders.matchAllQuery()).get();
        // verify again after force merge search response return same no of docs as ingested
        assertHitCount(searchResponse, 2 * NUM_DOCS_IN_BULK);

        // Deleting the index to avoid any file leaks
        assertAcked(client().admin().indices().delete(new DeleteIndexRequest(INDEX_NAME)).get());
    }
}
