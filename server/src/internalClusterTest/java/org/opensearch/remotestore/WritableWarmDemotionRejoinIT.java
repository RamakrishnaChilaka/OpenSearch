/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.remotestore;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.node.DiscoveryNodeRole;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.SuppressForbidden;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.index.IndexModule;
import org.opensearch.index.IndexService;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.shard.IndexShardState;
import org.opensearch.index.store.CompositeDirectory;
import org.opensearch.index.store.Store;
import org.opensearch.index.store.remote.file.CleanerDaemonThreadLeakFilter;
import org.opensearch.index.store.remote.filecache.CachedIndexInput;
import org.opensearch.index.store.remote.filecache.FileCache;
import org.opensearch.indices.IndicesService;
import org.opensearch.node.Node;
import org.opensearch.plugins.Plugin;
import org.opensearch.storage.common.tiering.TieringUtils;
import org.opensearch.storage.demotion.FileCacheDemotionController;
import org.opensearch.storage.demotion.FullFileDemotionSettings;
import org.opensearch.storage.directory.TieredDirectory;
import org.opensearch.storage.utils.DirectoryUtils;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.test.disruption.NetworkDisruption;
import org.opensearch.test.transport.MockTransportService;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.opensearch.test.NodeRoles.onlyRoles;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertHitCount;

@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
@ThreadLeakFilters(filters = CleanerDaemonThreadLeakFilter.class)
public class WritableWarmDemotionRejoinIT extends RemoteStoreBaseIntegTestCase {
    private static final String INDEX = "warm-demotion-rejoin";

    @Override
    protected Settings featureFlagSettings() {
        return Settings.builder().put(super.featureFlagSettings()).put(FeatureFlags.WRITABLE_WARM_INDEX_EXPERIMENTAL_FLAG, true).build();
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal))
            .put(Node.NODE_SEARCH_CACHE_SIZE_SETTING.getKey(), "64mb")
            .put(FullFileDemotionSettings.MODE.getKey(), FullFileDemotionSettings.Mode.PRESSURE)
            .build();
    }

    @Override
    protected boolean addMockIndexStorePlugin() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        Collection<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        // NetworkDisruption requires the service plugin, not just the test transport implementation.
        if (plugins.contains(MockTransportService.TestPlugin.class) == false) {
            plugins.add(MockTransportService.TestPlugin.class);
        }
        return plugins;
    }

    public void testRegistrationsDrainWhenIsolatedPrimaryRejoinsAsReplica() throws Exception {
        String manager = internalCluster().startClusterManagerOnlyNode();
        for (int i = 0; i < 3; i++) {
            internalCluster().startNode(
                Settings.builder().put(onlyRoles(Settings.EMPTY, Set.of(DiscoveryNodeRole.DATA_ROLE, DiscoveryNodeRole.WARM_ROLE))).build()
            );
        }
        ensureStableCluster(4);
        createIndex(
            INDEX,
            Settings.builder()
                .put(defaultIndexSettings())
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 2)
                .put(IndexModule.IS_WARM_INDEX_SETTING.getKey(), true)
                .put(IndexModule.INDEX_COMPOSITE_STORE_TYPE_SETTING.getKey(), TieringUtils.TIERED_COMPOSITE_INDEX_TYPE)
                .build()
        );
        ensureGreen(INDEX);
        assertFalse(indexBulk(INDEX, 20).hasFailures());
        flushAndRefresh(INDEX);
        assertEquals(0, client().admin().indices().prepareForceMerge(INDEX).setMaxNumSegments(1).setFlush(true).get().getFailedShards());
        flushAndRefresh(INDEX);

        String oldPrimary = primaryNode(manager);
        IndexShard oldShard = shard(oldPrimary);
        TieredDirectory oldDirectory = directory(oldShard);
        FileCacheDemotionController controller = (FileCacheDemotionController) field(
            oldDirectory,
            TieredDirectory.class,
            "demotionController"
        );
        FileCache cache = (FileCache) field(oldDirectory, CompositeDirectory.class, "fileCache");
        ClusterService oldClusterService = internalCluster().getInstance(ClusterService.class, oldPrimary);
        assertBusy(() -> assertFalse(registrations(oldDirectory).isEmpty()), 30, TimeUnit.SECONDS);
        assertTrue("fixture must stay below the demotion trigger", cache.usage() < cache.capacity() * 0.85);

        Map<?, ?> oldRegistrations = Map.copyOf(registrations(oldDirectory));
        Set<Object> oldCandidates = new HashSet<>();
        Map<Path, CachedIndexInput> oldCoordinators = new HashMap<>();
        for (Map.Entry<?, ?> entry : oldRegistrations.entrySet()) {
            oldCandidates.add(field(entry.getValue(), FileCacheDemotionController.Registration.class, "candidate"));
            Path key = oldDirectory.getFilePath(entry.getKey() + DirectoryUtils.SWITCHABLE_PREFIX);
            CachedIndexInput cached = cache.getIfPresentAndIncRef(key);
            assertNotNull(cached);
            try {
                oldCoordinators.put(key, cached);
            } finally {
                cache.decRef(key);
            }
        }

        Set<String> survivors = new HashSet<>(Set.of(internalCluster().getNodeNames()));
        survivors.remove(oldPrimary);
        NetworkDisruption disruption = new NetworkDisruption(
            new NetworkDisruption.TwoPartitions(Set.of(oldPrimary), survivors),
            NetworkDisruption.DISCONNECT
        );
        internalCluster().setDisruptionScheme(disruption);
        Store oldStore = oldShard.store();
        oldStore.incRef();
        try {
            disruption.startDisrupting();
            assertBusy(() -> {
                ClusterState state = internalCluster().getInstance(ClusterService.class, manager).state();
                assertNull(state.nodes().get(oldClusterService.localNode().getId()));
                assertNotEquals(oldPrimary, primaryNode(manager));
            }, 60, TimeUnit.SECONDS);

            assertSame(oldClusterService, internalCluster().getInstance(ClusterService.class, oldPrimary));
            assertTrue(registrations(oldDirectory).values().containsAll(oldRegistrations.values()));
            assertTrue(candidates(controller).values().containsAll(oldCandidates));
        } finally {
            try {
                oldStore.decRef();
            } finally {
                disruption.stopDisrupting();
            }
        }

        ensureStableCluster(4);
        ensureGreen(INDEX);
        assertBusy(() -> {
            IndexShard replica = shard(oldPrimary);
            assertFalse(replica.routingEntry().primary());
            assertTrue(replica.routingEntry().active());
            assertNotSame(oldShard, replica);
            assertNotSame(oldDirectory, directory(replica));
            assertSame(oldClusterService, internalCluster().getInstance(ClusterService.class, oldPrimary));
            assertEquals(IndexShardState.CLOSED, oldShard.state());
            assertTrue(registrations(oldDirectory).isEmpty());
            for (Object candidate : oldCandidates) {
                assertEquals(Boolean.TRUE, field(candidate, candidate.getClass(), "released"));
                assertFalse(candidates(controller).containsValue(candidate));
            }
            for (Object registration : oldRegistrations.values()) {
                assertFalse(registrations(directory(replica)).containsValue(registration));
            }
        }, 60, TimeUnit.SECONDS);

        for (Map.Entry<Path, CachedIndexInput> entry : oldCoordinators.entrySet()) {
            assertTrue(entry.getValue().isClosed());
            CachedIndexInput current = cache.getIfPresentAndIncRef(entry.getKey());
            if (current != null) {
                try {
                    assertNotSame(entry.getValue(), current);
                } finally {
                    cache.decRef(entry.getKey());
                }
            }
        }
        String nodeId = oldClusterService.localNode().getId();
        assertHitCount(internalCluster().client(manager).prepareSearch(INDEX).setPreference("_only_nodes:" + nodeId).get(), 20);
    }

    private String primaryNode(String manager) {
        ClusterState state = internalCluster().getInstance(ClusterService.class, manager).state();
        ShardRouting primary = state.routingTable().index(INDEX).shard(0).primaryShard();
        assertTrue(primary.active());
        return state.nodes().get(primary.currentNodeId()).getName();
    }

    private IndexShard shard(String node) {
        IndicesService indices = internalCluster().getInstance(IndicesService.class, node);
        IndexService index = indices.indexService(resolveIndex(INDEX));
        assertNotNull(index);
        return index.getShard(0);
    }

    private static TieredDirectory directory(IndexShard shard) {
        TieredDirectory directory = TieredDirectory.tryUnwrap(shard.store().directory());
        assertTrue(directory instanceof TieredDirectory);
        return directory;
    }

    private static Map<?, ?> registrations(TieredDirectory directory) throws ReflectiveOperationException {
        return (Map<?, ?>) field(directory, TieredDirectory.class, "demotionRegistrations");
    }

    private static Map<?, ?> candidates(FileCacheDemotionController controller) throws ReflectiveOperationException {
        return (Map<?, ?>) field(controller, FileCacheDemotionController.class, "candidates");
    }

    @SuppressForbidden(reason = "Test-only registration identity inspection without widening production visibility")
    private static Object field(Object target, Class<?> owner, String name) throws ReflectiveOperationException {
        Field field = owner.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }
}
