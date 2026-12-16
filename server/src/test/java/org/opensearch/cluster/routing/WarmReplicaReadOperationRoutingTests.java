/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to this file be
 * licensed under the Apache-2.0 license or a compatible open source license.
 */

package org.opensearch.cluster.routing;

import org.opensearch.Version;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.metadata.WeightedRoutingMetadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.allocation.decider.AwarenessAllocationDecider;
import org.opensearch.cluster.service.ClusterApplierService;
import org.opensearch.cluster.service.ClusterManagerService;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.common.util.io.IOUtils;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.IndexModule;
import org.opensearch.index.IndexSettings;
import org.opensearch.indices.WarmReplicaReadSettings;
import org.opensearch.indices.replication.WarmEligibilityService;
import org.opensearch.node.ResponseCollectorService;
import org.opensearch.search.slice.SliceBuilder;
import org.opensearch.telemetry.metrics.noop.NoopMetricsRegistry;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.opensearch.cluster.metadata.IndexMetadata.SETTING_NUMBER_OF_REPLICAS;
import static org.opensearch.cluster.metadata.IndexMetadata.SETTING_NUMBER_OF_SHARDS;
import static org.opensearch.cluster.metadata.IndexMetadata.SETTING_VERSION_CREATED;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class WarmReplicaReadOperationRoutingTests extends OpenSearchTestCase {

    private static final String NODE_PRIMARY = "node-primary";
    private static final String NODE_REPLICA = "node-replica";

    private ClusterState buildClusterState(String... indexSpecs) {
        final DiscoveryNodes nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode(NODE_PRIMARY, buildNewFakeTransportAddress(), Version.CURRENT))
            .add(new DiscoveryNode(NODE_REPLICA, buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId(NODE_PRIMARY)
            .build();
        final Metadata.Builder metadataBuilder = Metadata.builder();
        final RoutingTable.Builder routingBuilder = RoutingTable.builder();
        for (String spec : indexSpecs) {
            final String[] parts = spec.split(":");
            final String name = parts[0];
            final int shards = Integer.parseInt(parts[1]);
            final boolean isWarm = Boolean.parseBoolean(parts[2]);
            final boolean replicaReadsEnabled = Boolean.parseBoolean(parts[3]);
            final Settings.Builder settingsBuilder = Settings.builder()
                .put(SETTING_VERSION_CREATED, Version.CURRENT)
                .put(SETTING_NUMBER_OF_SHARDS, shards)
                .put(SETTING_NUMBER_OF_REPLICAS, 1);
            if (isWarm) {
                settingsBuilder.put(IndexModule.IS_WARM_INDEX_SETTING.getKey(), true);
                settingsBuilder.put(IndexSettings.INDEX_WARM_REPLICA_READS_ENABLED.getKey(), replicaReadsEnabled);
            }
            final IndexMetadata meta = IndexMetadata.builder(name).settings(settingsBuilder).build();
            metadataBuilder.put(meta, false);
            final IndexRoutingTable.Builder indexRouting = new IndexRoutingTable.Builder(meta.getIndex());
            for (int s = 0; s < shards; s++) {
                final ShardId shardId = new ShardId(meta.getIndex(), s);
                final IndexShardRoutingTable.Builder shardBuilder = new IndexShardRoutingTable.Builder(shardId);
                shardBuilder.addShard(TestShardRouting.newShardRouting(shardId, NODE_PRIMARY, true, ShardRoutingState.STARTED));
                shardBuilder.addShard(TestShardRouting.newShardRouting(shardId, NODE_REPLICA, false, ShardRoutingState.STARTED));
                indexRouting.addIndexShard(shardBuilder.build());
            }
            routingBuilder.add(indexRouting.build());
        }
        return ClusterState.builder(ClusterName.DEFAULT)
            .nodes(nodes)
            .metadata(metadataBuilder)
            .routingTable(routingBuilder.build())
            .build();
    }

    private ResponseCollectorService buildArsFavoringReplica(ClusterService clusterService) {
        final ResponseCollectorService collector = new ResponseCollectorService(clusterService);
        collector.addNodeStatistics(NODE_PRIMARY, 500, TimeUnit.SECONDS.toNanos(10), TimeUnit.MILLISECONDS.toNanos(100));
        collector.addNodeStatistics(NODE_REPLICA, 0, TimeUnit.MILLISECONDS.toNanos(1), TimeUnit.MILLISECONDS.toNanos(1));
        return collector;
    }

    public void testSingleShardFastPathAndFallbacks() throws Exception {
        final ThreadPool threadPool = new TestThreadPool(getTestName());
        final ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        try (
            FeatureFlags.TestUtils.FlagWriteLock ignored = new FeatureFlags.TestUtils.FlagWriteLock(
                FeatureFlags.WRITABLE_WARM_INDEX_EXPERIMENTAL_FLAG
            )
        ) {
            final ClusterState state = buildClusterState("warm-1s:1:true:true");
            final ResponseCollectorService ars = buildArsFavoringReplica(clusterService);
            final IndexShardRoutingTable shard0 = state.routingTable().index("warm-1s").shard(0);
            final Set<String> eligiblePair = Set.of(
                shard0.primaryShard().allocationId().getId(),
                shard0.replicaShards().get(0).allocationId().getId()
            );

            // 1-shard cache hit routes directly to replica via ARS with null RefreshBatch.
            final WarmEligibilityService hitSvc = mock(WarmEligibilityService.class);
            when(hitSvc.isEnabled()).thenReturn(true);
            when(hitSvc.resolveEligible(any(), any(), any(), isNull())).thenReturn(eligiblePair);
            final WarmReplicaReadOperationRouting routing = new WarmReplicaReadOperationRouting(
                Settings.EMPTY,
                new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                hitSvc
            );
            final GroupShardsIterator<ShardIterator> hitResult = routing.searchShards(
                state,
                new String[] { "warm-1s" },
                null,
                null,
                ars,
                new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                null
            );
            assertThat(hitResult.size(), equalTo(1));
            assertThat(hitResult.iterator().next().nextOrNull().currentNodeId(), equalTo(NODE_REPLICA));
            verify(hitSvc, times(1)).resolveEligible(any(), any(), any(), isNull());

            // Non-search caller (collectorService == null) bypasses WarmEligibilityService completely.
            final WarmEligibilityService nonSearchSvc = mock(WarmEligibilityService.class);
            when(nonSearchSvc.isEnabled()).thenReturn(true);
            final WarmReplicaReadOperationRouting nonSearchRouting = new WarmReplicaReadOperationRouting(
                Settings.EMPTY,
                new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                nonSearchSvc
            );
            nonSearchRouting.searchShards(state, new String[] { "warm-1s" }, null, null);
            verify(nonSearchSvc, times(0)).resolveEligible(any(), any(), any(), any());

            // Explicit preferences (_primary, _local, _shards, custom) bypass WarmEligibilityService completely.
            for (String explicitPref : List.of("_primary", "_local", "custom-pref")) {
                final GroupShardsIterator<ShardIterator> prefIter = nonSearchRouting.searchShards(
                    state,
                    new String[] { "warm-1s" },
                    null,
                    explicitPref,
                    ars,
                    null,
                    null
                );
                assertThat(prefIter.size(), equalTo(1));
            }
            final GroupShardsIterator<ShardIterator> unmatchedPref = nonSearchRouting.searchShards(
                state,
                new String[] { "warm-1s" },
                null,
                "_shards:999",
                ars,
                null,
                null
            );
            assertThat(unmatchedPref.size(), equalTo(0));
            verify(nonSearchSvc, times(0)).resolveEligible(any(), any(), any(), any());

            // Disabled WarmEligibilityService (TTL == 0 kill switch) delegates directly to upstream OperationRouting.
            final WarmEligibilityService disabledSvc = mock(WarmEligibilityService.class);
            when(disabledSvc.isEnabled()).thenReturn(false);
            final WarmReplicaReadOperationRouting disabledRouting = new WarmReplicaReadOperationRouting(
                Settings.EMPTY,
                new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                disabledSvc
            );
            final GroupShardsIterator<ShardIterator> disabledResult = disabledRouting.searchShards(
                state,
                new String[] { "warm-1s" },
                null,
                null,
                ars,
                new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                null
            );
            assertThat(disabledResult.size(), equalTo(1));
            assertTrue(disabledResult.iterator().next().nextOrNull().primary());
            verify(disabledSvc, times(1)).isEnabled();
            verify(disabledSvc, times(0)).resolveEligible(any(), any(), any(), any());

            // Unknown eligible allocation ID falls back to PRIMARY_FIRST.
            final WarmEligibilityService unknownAllocSvc = mock(WarmEligibilityService.class);
            when(unknownAllocSvc.isEnabled()).thenReturn(true);
            when(unknownAllocSvc.resolveEligible(any(), any(), any(), any())).thenReturn(Set.of("unknown-allocation-id"));
            final WarmReplicaReadOperationRouting unknownRouting = new WarmReplicaReadOperationRouting(
                Settings.EMPTY,
                new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                unknownAllocSvc
            );
            final GroupShardsIterator<ShardIterator> unknownFallback = unknownRouting.searchShards(
                state,
                new String[] { "warm-1s" },
                null,
                null,
                ars,
                new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                null
            );
            assertThat(unknownFallback.size(), equalTo(1));
            assertTrue(unknownFallback.iterator().next().nextOrNull().primary());

            // Both raw primary-only {P} AND filtered primary-only {P, departedReplica} (where only P matches
            // current active routing) stay restricted to the primary copy so lagging replicas are never queried
            // even on transient primary failure.
            final String primaryAllocId = state.routingTable().index("warm-1s").shard(0).primaryShard().allocationId().getId();
            for (Set<String> effectivePrimaryOnly : List.of(Set.of(primaryAllocId), Set.of(primaryAllocId, "departed-replica-alloc"))) {
                final WarmEligibilityService pOnlySvc = mock(WarmEligibilityService.class);
                when(pOnlySvc.isEnabled()).thenReturn(true);
                when(pOnlySvc.resolveEligible(any(), any(), any(), any())).thenReturn(effectivePrimaryOnly);
                final WarmReplicaReadOperationRouting pOnlyRouting = new WarmReplicaReadOperationRouting(
                    Settings.EMPTY,
                    new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                    pOnlySvc
                );
                final ShardIterator iter = pOnlyRouting.searchShards(
                    state,
                    new String[] { "warm-1s" },
                    null,
                    null,
                    ars,
                    new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                    null
                ).iterator().next();
                assertEquals("Positive primary-only eligible set must exclude lagging replicas", 1, iter.size());
                assertTrue("Only copy must be primary", iter.nextOrNull().primary());
                assertNull("Lagging replica must not be retried on primary failure", iter.nextOrNull());
            }

            // RuntimeException in WarmEligibilityService fails open to PRIMARY_FIRST.
            final WarmEligibilityService throwingSvc = mock(WarmEligibilityService.class);
            when(throwingSvc.isEnabled()).thenReturn(true);
            when(throwingSvc.resolveEligible(any(), any(), any(), any())).thenThrow(new IllegalStateException("injected"));
            final WarmReplicaReadOperationRouting failOpenRouting = new WarmReplicaReadOperationRouting(
                Settings.EMPTY,
                new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                throwingSvc
            );
            final GroupShardsIterator<ShardIterator> failOpen = failOpenRouting.searchShards(
                state,
                new String[] { "warm-1s" },
                null,
                null,
                ars,
                new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                null
            );
            assertThat(failOpen.size(), equalTo(1));
            assertTrue(failOpen.iterator().next().nextOrNull().primary());
        } finally {
            IOUtils.close(clusterService);
            terminate(threadPool);
        }
    }

    public void testMultiShardWarmBatchingAndMixedHotIsolation() throws Exception {
        final ThreadPool threadPool = new TestThreadPool(getTestName());
        final ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        try (
            FeatureFlags.TestUtils.FlagWriteLock ignored = new FeatureFlags.TestUtils.FlagWriteLock(
                FeatureFlags.WRITABLE_WARM_INDEX_EXPERIMENTAL_FLAG
            )
        ) {
            final ClusterState state = buildClusterState("warm-3s:3:true:true", "hot-3s:3:false:false");
            final ResponseCollectorService ars = buildArsFavoringReplica(clusterService);
            final IndexShardRoutingTable warmShard0 = state.routingTable().index("warm-3s").shard(0);
            final Set<String> eligible0 = Set.of(
                warmShard0.primaryShard().allocationId().getId(),
                warmShard0.replicaShards().get(0).allocationId().getId()
            );

            final TransportService mockTransport = mock(TransportService.class);
            when(mockTransport.getLocalNode()).thenReturn(state.nodes().getLocalNode());
            when(mockTransport.getThreadPool()).thenReturn(threadPool);
            final ClusterSettings cs = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
            final WarmEligibilityService.RefreshBatch batch;
            try (
                WarmEligibilityService realBatchFactory = new WarmEligibilityService(
                    mockTransport,
                    clusterService,
                    new WarmReplicaReadSettings(Settings.EMPTY, cs),
                    NoopMetricsRegistry.INSTANCE,
                    null
                )
            ) {
                batch = realBatchFactory.newRefreshBatch();
            }

            final WarmEligibilityService svc = mock(WarmEligibilityService.class);
            when(svc.isEnabled()).thenReturn(true);
            when(svc.newRefreshBatch()).thenReturn(batch);
            when(svc.resolveEligible(any(), any(), any(), any())).thenAnswer(inv -> {
                final IndexShardRoutingTable st = inv.getArgument(0);
                return warmShard0.shardId().equals(st.shardId()) ? eligible0 : null;
            });

            final WarmReplicaReadOperationRouting routing = new WarmReplicaReadOperationRouting(
                Settings.EMPTY,
                new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                svc
            );
            // Pure hot search delegates directly to OperationRouting without resolving eligibility.
            final WarmEligibilityService hotOnlySvc = mock(WarmEligibilityService.class);
            when(hotOnlySvc.isEnabled()).thenReturn(true);
            final WarmReplicaReadOperationRouting hotOnlyRouting = new WarmReplicaReadOperationRouting(
                Settings.EMPTY,
                new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                hotOnlySvc
            );
            final GroupShardsIterator<ShardIterator> hotOnlyResult = hotOnlyRouting.searchShards(
                state,
                new String[] { "hot-3s" },
                null,
                null,
                ars,
                new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                null
            );
            assertThat(hotOnlyResult.size(), equalTo(3));
            verify(hotOnlySvc, times(0)).resolveEligible(any(), any(), any(), any());

            // Custom routing narrowing a multi-shard warm index to 1 shard uses the single-shard fast path (null batch).
            final GroupShardsIterator<ShardIterator> customRouted = routing.searchShards(
                state,
                new String[] { "warm-3s" },
                Map.of("warm-3s", Set.of("0")),
                null,
                ars,
                new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                null
            );
            assertThat(customRouted.size(), equalTo(1));
            verify(svc, times(1)).resolveEligible(any(), any(), any(), isNull());

            final GroupShardsIterator<ShardIterator> result = routing.searchShards(
                state,
                new String[] { "warm-3s", "hot-3s" },
                null,
                null,
                ars,
                new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                null
            );
            assertThat(result.size(), equalTo(6));
            verify(svc, times(1)).newRefreshBatch();
            verify(svc, times(3)).resolveEligible(any(), any(), any(), eq(batch));
            verify(svc, times(1)).triggerRefreshBatch(batch);

            int hotSeen = 0;
            int warmSeen = 0;
            for (ShardIterator it : result) {
                final ShardRouting chosen = it.nextOrNull();
                assertNotNull(chosen);
                if (it.shardId().getIndexName().equals("hot-3s")) {
                    hotSeen++;
                    assertFalse("Hot shard must keep ARS and route to faster replica", chosen.primary());
                    assertThat(chosen.currentNodeId(), equalTo(NODE_REPLICA));
                } else {
                    warmSeen++;
                    if (it.shardId().id() == 0) {
                        assertThat(chosen.currentNodeId(), equalTo(NODE_REPLICA));
                    } else {
                        assertTrue("Missed warm shard must route primary first", chosen.primary());
                    }
                }
            }
            assertThat(hotSeen, equalTo(3));
            assertThat(warmSeen, equalTo(3));

            // Sliced search on multi-shard warm index preserves slice partitioning.
            final Set<Integer> slicedShardIds = new HashSet<>();
            for (int sliceId = 0; sliceId < 2; sliceId++) {
                final GroupShardsIterator<ShardIterator> sliceIter = routing.searchShards(
                    state,
                    new String[] { "warm-3s" },
                    null,
                    null,
                    ars,
                    new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                    new SliceBuilder(sliceId, 2)
                );
                for (ShardIterator it : sliceIter) {
                    assertTrue(slicedShardIds.add(it.shardId().id()));
                }
            }
            assertThat(slicedShardIds, equalTo(Set.of(0, 1, 2)));
        } finally {
            IOUtils.close(clusterService);
            terminate(threadPool);
        }
    }

    public void testAwarenessWeightedRoutingAndClusterServiceWiring() throws Exception {
        final ThreadPool threadPool = new TestThreadPool(getTestName());
        final ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        try (
            FeatureFlags.TestUtils.FlagWriteLock ignored = new FeatureFlags.TestUtils.FlagWriteLock(
                FeatureFlags.WRITABLE_WARM_INDEX_EXPERIMENTAL_FLAG
            )
        ) {
            final ClusterState state = buildClusterState("warm-1s:1:true:true");
            final ResponseCollectorService ars = buildArsFavoringReplica(clusterService);

            // Awareness attributes active -> bypass WarmEligibilityService.
            final WarmEligibilityService awarenessSvc = mock(WarmEligibilityService.class);
            when(awarenessSvc.isEnabled()).thenReturn(true);
            final WarmReplicaReadOperationRouting awarenessRouting = new WarmReplicaReadOperationRouting(
                Settings.builder()
                    .put(AwarenessAllocationDecider.CLUSTER_ROUTING_ALLOCATION_AWARENESS_ATTRIBUTE_SETTING.getKey(), "zone")
                    .build(),
                new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                awarenessSvc
            );
            awarenessRouting.setIgnoreAwarenessAttributes(false);
            awarenessRouting.searchShards(state, new String[] { "warm-1s" }, null, null, ars, null, null);
            verify(awarenessSvc, times(0)).resolveEligible(any(), any(), any(), any());

            // Weighted routing active -> bypass WarmEligibilityService; dynamic ignore_weighted_routing=true engages it.
            final WarmEligibilityService weightedSvc = mock(WarmEligibilityService.class);
            when(weightedSvc.isEnabled()).thenReturn(true);
            final IndexShardRoutingTable warmShard0 = state.routingTable().index("warm-1s").shard(0);
            final Set<String> eligiblePair = Set.of(
                warmShard0.primaryShard().allocationId().getId(),
                warmShard0.replicaShards().get(0).allocationId().getId()
            );
            when(weightedSvc.resolveEligible(any(), any(), any(), any())).thenReturn(eligiblePair);
            final ClusterSettings weightedClusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
            final WarmReplicaReadOperationRouting weightedRouting = new WarmReplicaReadOperationRouting(
                Settings.EMPTY,
                weightedClusterSettings,
                weightedSvc
            );
            final ClusterState weightedState = ClusterState.builder(state)
                .metadata(
                    Metadata.builder(state.metadata())
                        .putCustom(
                            WeightedRoutingMetadata.TYPE,
                            new WeightedRoutingMetadata(new WeightedRouting("zone", Map.of("a", 1.0, "b", 0.0)), 1L)
                        )
                        .build()
                )
                .build();
            weightedRouting.searchShards(weightedState, new String[] { "warm-1s" }, null, null, ars, null, null);
            verify(weightedSvc, times(0)).resolveEligible(any(), any(), any(), any());

            weightedClusterSettings.applySettings(
                Settings.builder().put(OperationRouting.IGNORE_WEIGHTED_SHARD_ROUTING.getKey(), true).build()
            );
            final GroupShardsIterator<ShardIterator> afterIgnoreWeighted = weightedRouting.searchShards(
                weightedState,
                new String[] { "warm-1s" },
                null,
                null,
                ars,
                new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                null
            );
            assertThat(afterIgnoreWeighted.iterator().next().nextOrNull().currentNodeId(), equalTo(NODE_REPLICA));
            verify(weightedSvc, times(1)).resolveEligible(any(), any(), any(), isNull());

            // Dynamic use_adaptive_replica_selection=false via ClusterSettings disables ARS ranking on eligible copies.
            final ClusterSettings dynamicArsSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
            final WarmReplicaReadOperationRouting dynamicArsRouting = new WarmReplicaReadOperationRouting(
                Settings.EMPTY,
                dynamicArsSettings,
                weightedSvc
            );
            for (int i = 0; i < 16; i++) {
                final GroupShardsIterator<ShardIterator> it = dynamicArsRouting.searchShards(
                    state,
                    new String[] { "warm-1s" },
                    null,
                    null,
                    ars,
                    new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                    null
                );
                assertThat(
                    "With ARS enabled, favored replica must lead",
                    it.iterator().next().nextOrNull().currentNodeId(),
                    equalTo(NODE_REPLICA)
                );
            }
            dynamicArsSettings.applySettings(
                Settings.builder().put(OperationRouting.USE_ADAPTIVE_REPLICA_SELECTION_SETTING.getKey(), false).build()
            );
            boolean primaryLedWhenArsDisabled = false;
            for (int i = 0; i < 64 && primaryLedWhenArsDisabled == false; i++) {
                final GroupShardsIterator<ShardIterator> it = dynamicArsRouting.searchShards(
                    state,
                    new String[] { "warm-1s" },
                    null,
                    null,
                    ars,
                    new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                    null
                );
                if (it.iterator().next().nextOrNull().primary()) {
                    primaryLedWhenArsDisabled = true;
                }
            }
            assertTrue("Disabling ARS dynamically must stop ranking eligible copies by ARS", primaryLedWhenArsDisabled);

            // Cached primary-only eligible set restricts the iterator strictly to the primary copy so transient
            // primary failure never retries on a lagging replica.
            final WarmEligibilityService primaryOnlySvc = mock(WarmEligibilityService.class);
            when(primaryOnlySvc.isEnabled()).thenReturn(true);
            when(primaryOnlySvc.resolveEligible(any(), any(), any(), any())).thenReturn(
                Set.of(warmShard0.primaryShard().allocationId().getId())
            );
            final WarmReplicaReadOperationRouting primaryOnlyRouting = new WarmReplicaReadOperationRouting(
                Settings.EMPTY,
                new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                primaryOnlySvc
            );
            final ShardIterator primaryOnlyIter = primaryOnlyRouting.searchShards(
                state,
                new String[] { "warm-1s" },
                null,
                null,
                ars,
                new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                null
            ).iterator().next();
            assertThat("Primary-only set must restrict strictly to primary", primaryOnlyIter.size(), equalTo(1));
            final ShardRouting firstCopy = primaryOnlyIter.nextOrNull();
            assertTrue("Primary must be the only copy", firstCopy.primary());
            assertNull("Lagging replica must not be included as failover", primaryOnlyIter.nextOrNull());

            // ClusterService#setOperationRouting wires WarmReplicaReadOperationRouting before start(),
            // rejects null, and rejects mutation after start().
            final ClusterSettings csForSetter = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
            expectThrows(NullPointerException.class, () -> new WarmReplicaReadOperationRouting(Settings.EMPTY, csForSetter, null));
            final ClusterService wiredClusterService = new ClusterService(
                Settings.EMPTY,
                csForSetter,
                mock(ClusterManagerService.class),
                mock(ClusterApplierService.class)
            );
            try {
                expectThrows(NullPointerException.class, () -> wiredClusterService.setOperationRouting(null));
                final WarmReplicaReadOperationRouting warmRouting = new WarmReplicaReadOperationRouting(
                    Settings.EMPTY,
                    csForSetter,
                    weightedSvc
                );
                wiredClusterService.setOperationRouting(warmRouting);
                assertSame(warmRouting, wiredClusterService.operationRouting());
                final ShardRouting chosen = wiredClusterService.operationRouting()
                    .searchShards(
                        state,
                        new String[] { "warm-1s" },
                        null,
                        null,
                        ars,
                        new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                        null
                    )
                    .iterator()
                    .next()
                    .nextOrNull();
                assertThat(
                    "Wired WarmReplicaReadOperationRouting must route via WarmEligibilityService",
                    chosen.currentNodeId(),
                    equalTo(NODE_REPLICA)
                );
                wiredClusterService.start();
                expectThrows(
                    IllegalStateException.class,
                    () -> wiredClusterService.setOperationRouting(new OperationRouting(Settings.EMPTY, csForSetter))
                );
            } finally {
                IOUtils.close(wiredClusterService);
            }
        } finally {
            IOUtils.close(clusterService);
            terminate(threadPool);
        }
    }

    public void testEligibleRankedShardIteratorFastPaths() {
        final ShardId shardId = new ShardId(new Index("warm-idx", UUID.randomUUID().toString()), 0);
        final ShardRouting primary = TestShardRouting.newShardRouting(shardId, "node-1", true, ShardRoutingState.STARTED);
        final ShardRouting replica1 = TestShardRouting.newShardRouting(shardId, "node-2", false, ShardRoutingState.STARTED);
        final ShardRouting replica2 = TestShardRouting.newShardRouting(shardId, "node-3", false, ShardRoutingState.STARTED);
        final IndexShardRoutingTable table = new IndexShardRoutingTable(shardId, List.of(primary, replica1, replica2));

        // 1. Primary-only singleton (and filtered primary + departed replica) stays restricted to primary only.
        final ShardIterator primaryOnly = WarmReplicaReadOperationRouting.eligibleRankedShardIterator(
            table,
            null,
            null,
            Set.of(primary.allocationId().getId())
        );
        assertEquals(1, primaryOnly.size());
        assertEquals(primary, primaryOnly.nextOrNull());
        assertNull(primaryOnly.nextOrNull());

        final ShardIterator filteredPrimaryOnly = WarmReplicaReadOperationRouting.eligibleRankedShardIterator(
            table,
            null,
            null,
            Set.of(primary.allocationId().getId(), "departed-alloc")
        );
        assertEquals(1, filteredPrimaryOnly.size());
        assertEquals(primary, filteredPrimaryOnly.nextOrNull());
        assertNull(filteredPrimaryOnly.nextOrNull());

        // 2. All-eligible active pass-through preserves all 3 copies and does not mutate activeShards.
        final List<ShardRouting> beforeActive = new ArrayList<>(table.activeShards());
        final Set<String> allIds = Set.of(primary.allocationId().getId(), replica1.allocationId().getId(), replica2.allocationId().getId());
        final ShardIterator allEligible = WarmReplicaReadOperationRouting.eligibleRankedShardIterator(table, null, null, allIds);
        assertEquals(3, allEligible.size());
        assertEquals(beforeActive, table.activeShards());

        // 3. Partial subset (primary + 1 replica).
        final Set<String> subsetIds = Set.of(primary.allocationId().getId(), replica2.allocationId().getId());
        final ShardIterator subset = WarmReplicaReadOperationRouting.eligibleRankedShardIterator(table, null, null, subsetIds);
        assertEquals(2, subset.size());
        final List<ShardRouting> seen = new ArrayList<>();
        ShardRouting next;
        while ((next = subset.nextOrNull()) != null) {
            seen.add(next);
        }
        assertTrue(seen.contains(primary));
        assertTrue(seen.contains(replica2));
        assertFalse(seen.contains(replica1));

        // 4. Non-matching allocation IDs return empty iterator.
        final ShardIterator empty = WarmReplicaReadOperationRouting.eligibleRankedShardIterator(table, null, null, Set.of("missing-alloc"));
        assertEquals(0, empty.size());

        // 5. Replica-only singleton and eligible initializing copy ordered after active copies.
        final ShardIterator replicaOnly = WarmReplicaReadOperationRouting.eligibleRankedShardIterator(
            table,
            null,
            null,
            Set.of(replica1.allocationId().getId())
        );
        assertEquals(1, replicaOnly.size());
        assertEquals(replica1, replicaOnly.nextOrNull());

        final ShardRouting initReplica = TestShardRouting.newShardRouting(shardId, "node-4", false, ShardRoutingState.INITIALIZING);
        final IndexShardRoutingTable withInit = new IndexShardRoutingTable(shardId, List.of(primary, replica1, initReplica));
        final ShardIterator activeAndInit = WarmReplicaReadOperationRouting.eligibleRankedShardIterator(
            withInit,
            null,
            null,
            Set.of(primary.allocationId().getId(), initReplica.allocationId().getId())
        );
        assertEquals(2, activeAndInit.size());
        assertEquals(primary, activeAndInit.nextOrNull());
        assertEquals(initReplica, activeAndInit.nextOrNull());
    }

    public void testPureNonWarmIndicesDelegateWithUpstreamParity() throws Exception {
        final ThreadPool threadPool = new TestThreadPool(getTestName());
        final ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        try (
            FeatureFlags.TestUtils.FlagWriteLock ignored = new FeatureFlags.TestUtils.FlagWriteLock(
                FeatureFlags.WRITABLE_WARM_INDEX_EXPERIMENTAL_FLAG
            )
        ) {
            final ClusterState state = buildClusterState("hot-1s:1:false:false", "warm-off:1:true:false");
            final ResponseCollectorService ars = buildArsFavoringReplica(clusterService);
            final ClusterSettings cs1 = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
            final ClusterSettings cs2 = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
            final OperationRouting upstream = new OperationRouting(Settings.EMPTY, cs1);
            final WarmEligibilityService svc = mock(WarmEligibilityService.class);
            when(svc.isEnabled()).thenReturn(true);
            final WarmReplicaReadOperationRouting subclass = new WarmReplicaReadOperationRouting(Settings.EMPTY, cs2, svc);

            for (String index : List.of("hot-1s", "warm-off")) {
                for (String pref : new String[] { null, "", "_primary", "_local", "_shards:0", "_shards:999", "custom-pref" }) {
                    final GroupShardsIterator<ShardIterator> expected = upstream.searchShards(
                        state,
                        new String[] { index },
                        null,
                        pref,
                        ars,
                        new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                        null
                    );
                    final GroupShardsIterator<ShardIterator> actual = subclass.searchShards(
                        state,
                        new String[] { index },
                        null,
                        pref,
                        ars,
                        new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                        null
                    );
                    assertThat("Shard count mismatch for " + index + " pref=" + pref, actual.size(), equalTo(expected.size()));
                    if (expected.size() == 1) {
                        assertThat(
                            "Primary copy mismatch for " + index + " pref=" + pref,
                            actual.iterator().next().nextOrNull(),
                            equalTo(expected.iterator().next().nextOrNull())
                        );
                    }
                }
            }
            verify(svc, times(0)).resolveEligible(any(), any(), any(), any());

            // When kill switch is active (isEnabled() == false), WarmReplicaReadOperationRouting delegates directly
            // to upstream OperationRouting.searchShards with exact parity.
            final ClusterState baseMixed = buildClusterState("warm-on:1:true:true", "hot-1s:1:false:false");
            final WarmEligibilityService killSwitchedSvc = mock(WarmEligibilityService.class);
            when(killSwitchedSvc.isEnabled()).thenReturn(false);
            final WarmReplicaReadOperationRouting killSwitchedRouting = new WarmReplicaReadOperationRouting(
                Settings.EMPTY,
                new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                killSwitchedSvc
            );
            for (String[] order : new String[][] { new String[] { "warm-on", "hot-1s" }, new String[] { "hot-1s", "warm-on" } }) {
                final GroupShardsIterator<ShardIterator> expected = upstream.searchShards(
                    baseMixed,
                    order,
                    null,
                    null,
                    ars,
                    new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                    null
                );
                final GroupShardsIterator<ShardIterator> actual = killSwitchedRouting.searchShards(
                    baseMixed,
                    order,
                    null,
                    null,
                    ars,
                    new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                    null
                );
                assertThat("Kill-switched routing must match upstream shard count", actual.size(), equalTo(expected.size()));
            }
            verify(killSwitchedSvc, times(0)).resolveEligible(any(), any(), any(), any());

            // When enabled, mixed warm + search-only replica + hot splits non-warm indices to super.searchShards
            // while routing warm-on through WarmEligibilityService.
            final IndexMetadata searchRepMeta = IndexMetadata.builder("strict-search-rep")
                .settings(
                    Settings.builder()
                        .put(SETTING_VERSION_CREATED, Version.CURRENT)
                        .put(SETTING_NUMBER_OF_SHARDS, 1)
                        .put(SETTING_NUMBER_OF_REPLICAS, 0)
                        .put(IndexMetadata.SETTING_NUMBER_OF_SEARCH_REPLICAS, 1)
                )
                .build();
            final ShardId searchRepSid = new ShardId(searchRepMeta.getIndex(), 0);
            final IndexShardRoutingTable searchRepTable = new IndexShardRoutingTable.Builder(searchRepSid).addShard(
                TestShardRouting.newShardRouting(searchRepSid, NODE_PRIMARY, true, ShardRoutingState.STARTED)
            )
                .addShard(TestShardRouting.newShardRouting(searchRepSid, NODE_REPLICA, null, false, true, ShardRoutingState.STARTED, null))
                .build();
            final ClusterState mixedWithSearchRep = ClusterState.builder(baseMixed)
                .metadata(Metadata.builder(baseMixed.metadata()).put(searchRepMeta, false))
                .routingTable(
                    RoutingTable.builder(baseMixed.routingTable())
                        .add(new IndexRoutingTable.Builder(searchRepMeta.getIndex()).addIndexShard(searchRepTable).build())
                        .build()
                )
                .build();
            final IndexShardRoutingTable warmOnShard = mixedWithSearchRep.routingTable().index("warm-on").shard(0);
            final Set<String> warmEligible = Set.of(
                warmOnShard.primaryShard().allocationId().getId(),
                warmOnShard.replicaShards().get(0).allocationId().getId()
            );
            final WarmEligibilityService enabledSvc = mock(WarmEligibilityService.class);
            when(enabledSvc.isEnabled()).thenReturn(true);
            when(enabledSvc.resolveEligible(any(), any(), any(), any())).thenReturn(warmEligible);
            final WarmReplicaReadOperationRouting enabledRouting = new WarmReplicaReadOperationRouting(
                Settings.EMPTY,
                new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                enabledSvc
            );
            final GroupShardsIterator<ShardIterator> splitRes = enabledRouting.searchShards(
                mixedWithSearchRep,
                new String[] { "strict-search-rep", "warm-on" },
                null,
                null,
                ars,
                new HashMap<>(Map.of(NODE_PRIMARY, 100L, NODE_REPLICA, 0L)),
                null
            );
            assertThat(splitRes.size(), equalTo(2));
            for (ShardIterator it : splitRes) {
                final ShardRouting first = it.nextOrNull();
                assertNotNull(first);
                if (it.shardId().getIndexName().equals("warm-on")) {
                    assertThat("Warm index must route to eligible replica", first.currentNodeId(), equalTo(NODE_REPLICA));
                } else {
                    assertTrue("Non-warm search-replica index must route via upstream", first.isSearchOnly());
                }
            }
            verify(enabledSvc, times(1)).resolveEligible(any(), any(), any(), isNull());
        } finally {
            IOUtils.close(clusterService);
            terminate(threadPool);
        }
    }
}
