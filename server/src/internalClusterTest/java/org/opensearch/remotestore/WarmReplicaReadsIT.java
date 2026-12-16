/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.remotestore;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.support.replication.ReplicationResponse;
import org.opensearch.action.support.replication.TransportReplicationAction;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.routing.IndexShardRoutingTable;
import org.opensearch.cluster.routing.OperationRouting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.core.common.unit.ByteSizeUnit;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.IndexModule;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.store.remote.file.CleanerDaemonThreadLeakFilter;
import org.opensearch.indices.WarmReplicaReadSettings;
import org.opensearch.indices.replication.GetEligibleCopiesRequest;
import org.opensearch.indices.replication.SegmentReplicationSourceService;
import org.opensearch.indices.replication.checkpoint.PublishCheckpointAction;
import org.opensearch.node.Node;
import org.opensearch.node.ResponseCollectorService;
import org.opensearch.plugins.Plugin;
import org.opensearch.search.MockSearchService;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchService;
import org.opensearch.test.InternalTestCluster;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.transport.ConnectTransportException;
import org.opensearch.transport.TransportService;
import org.junit.After;

import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertHitCount;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertNoFailures;

/**
 * Exercises writable-warm read scaling through checkpoint publication, eligibility RPCs and actual search dispatch.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
@ThreadLeakFilters(filters = CleanerDaemonThreadLeakFilter.class)
public class WarmReplicaReadsIT extends RemoteStoreBaseIntegTestCase {

    private static final String INDEX_NAME = "warm-replica-reads";
    private String coordinator;
    private String primaryNode;
    private String replicaNode;
    private int numberOfShards;

    @Override
    protected boolean addMockIndexStorePlugin() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> getMockPlugins() {
        final Set<Class<? extends Plugin>> plugins = new HashSet<>(super.getMockPlugins());
        plugins.add(MockTransportService.TestPlugin.class);
        // MockSearchService does not retain the response collector needed to exercise ARS.
        plugins.remove(MockSearchService.TestPlugin.class);
        return plugins;
    }

    @Override
    protected Settings featureFlagSettings() {
        return Settings.builder().put(super.featureFlagSettings()).put(FeatureFlags.WRITABLE_WARM_INDEX_EXPERIMENTAL_FLAG, true).build();
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal))
            .put(Node.NODE_SEARCH_CACHE_SIZE_SETTING.getKey(), new ByteSizeValue(64, ByteSizeUnit.MB))
            .put("cluster.routing.rebalance.enable", "none")
            .put(OperationRouting.USE_ADAPTIVE_REPLICA_SELECTION_SETTING.getKey(), true)
            .build();
    }

    @After
    public void clearTransportRules() {
        if (coordinator != null) {
            coordinatorTransport().clearAllRules();
        }
    }

    public void testDynamicEnablementAndExplicitPreferences() throws Exception {
        startCluster(1);
        final AtomicInteger eligibilityRequests = countEligibilityRequests();
        preferReplica();
        assertSearchOnNode(primaryNode, 1, null);
        assertEquals(0, eligibilityRequests.get());

        updateReadSettings(true, "1h");
        preferReplica();
        assertSearchOnNode(primaryNode, 1, null);
        assertBusy(() -> {
            preferReplica();
            assertSearchOnNode(replicaNode, 1, null);
        }, 30, TimeUnit.SECONDS);
        assertEquals(1, eligibilityRequests.get());
        assertSearchOnNode(primaryNode, 1, "_primary");
        assertSearchOnNode(replicaNode, 1, "_replica");
        assertEquals(1, eligibilityRequests.get());

        // eligible_cache_ttl=0ms acts as a cluster-wide kill switch (clears cache, routes PRIMARY_FIRST with zero RPCs).
        updateReadSettings(true, "0ms");
        preferReplica();
        assertSearchOnNode(primaryNode, 1, null);
        assertEquals(1, eligibilityRequests.get());

        updateReadSettings(false, "1h");
        preferReplica();
        assertSearchOnNode(primaryNode, 1, null);
        assertEquals(1, eligibilityRequests.get());
    }

    public void testRefreshedPrimaryExcludesStaleReplicaUntilCheckpointReplicates() throws Exception {
        startCluster(1);
        updateReadSettings(true, "2s");
        final AtomicInteger eligibilityRequests = countEligibilityRequests();
        preferReplica();
        assertSearchOnNode(primaryNode, 1, null);
        assertBusy(() -> {
            preferReplica();
            assertSearchOnNode(replicaNode, 1, null);
        }, 30, TimeUnit.SECONDS);

        final MockTransportService primaryTransport = (MockTransportService) internalCluster().getInstance(
            TransportService.class,
            primaryNode
        );
        final AtomicInteger primaryHandledWhileLagging = new AtomicInteger();
        final int requestsAfterRefresh;
        // Suppress checkpoint publication from primary to replica so the replica lags behind the refreshed primary.
        primaryTransport.addRequestHandlingBehavior(
            PublishCheckpointAction.ACTION_NAME + TransportReplicationAction.PRIMARY_ACTION_SUFFIX,
            (handler, request, channel, task) -> channel.sendResponse(new ReplicationResponse())
        );
        primaryTransport.addRequestHandlingBehavior(
            SegmentReplicationSourceService.Actions.GET_ELIGIBLE_COPIES,
            (handler, request, channel, task) -> {
                handler.messageReceived(request, channel, task);
                primaryHandledWhileLagging.incrementAndGet();
            }
        );
        try {
            client().prepareIndex(INDEX_NAME).setId("new").setSource("field", "new").get();
            assertNoFailures(client().admin().indices().prepareRefresh(INDEX_NAME).get());
            final IndexShard primary = getIndexShard(primaryNode, INDEX_NAME);
            assertBusy(() -> assertEquals(Set.of(primary.routingEntry().allocationId().getId()), primary.getEligibleAllocationIds()));

            assertSearchOnNode(replicaNode, 1, "_replica");
            assertBusy(() -> {
                preferReplica();
                assertSearchOnNode(primaryNode, 2, null);
                assertTrue(primaryHandledWhileLagging.get() > 0);
            }, 30, TimeUnit.SECONDS);
            requestsAfterRefresh = eligibilityRequests.get();
        } finally {
            primaryTransport.clearAllRules();
        }

        flushAndAwaitEligibility();
        assertBusy(() -> {
            preferReplica();
            // Trigger async refresh once the primary-only entry expires, then poll inside the 2s TTL.
            client(coordinator).prepareSearch(INDEX_NAME).setRequestCache(false).setSize(0).get();
            assertBusy(() -> {
                preferReplica();
                assertSearchOnNode(replicaNode, 2, null);
            }, 1500, TimeUnit.MILLISECONDS);
        }, 30, TimeUnit.SECONDS);
        assertTrue(
            "expected > "
                + requestsAfterRefresh
                + " but was "
                + eligibilityRequests.get()
                + ", primaryHandled="
                + primaryHandledWhileLagging.get(),
            eligibilityRequests.get() > requestsAfterRefresh
        );
    }

    public void testEligibilityRequestsAreBatchedAndCached() throws Exception {
        startCluster(2);
        updateReadSettings(true, "1h");
        final AtomicInteger eligibilityRequests = new AtomicInteger();
        final MockTransportService transport = coordinatorTransport();
        final Map<Integer, IndexShardRoutingTable> routing = routingTable();
        final Set<ShardId> expectedShards = Set.of(routing.get(0).shardId(), routing.get(1).shardId());
        transport.addSendBehavior((connection, requestId, action, request, options) -> {
            if (SegmentReplicationSourceService.Actions.GET_ELIGIBLE_COPIES.equals(action)) {
                eligibilityRequests.incrementAndGet();
                final GetEligibleCopiesRequest eligibilityRequest = (GetEligibleCopiesRequest) request;
                assertEquals(2, eligibilityRequest.getShardIds().size());
                assertEquals(expectedShards, Set.copyOf(eligibilityRequest.getShardIds()));
            }
            connection.sendRequest(requestId, action, request, options);
        });
        try {
            // Cold cache miss routes immediately to primary while warming eligibility asynchronously in one batch.
            preferReplica();
            assertSearchOnNode(primaryNode, 2, null);
            assertBusy(() -> {
                preferReplica();
                assertSearchOnNode(replicaNode, 2, null);
            }, 30, TimeUnit.SECONDS);
            assertEquals(1, eligibilityRequests.get());
            for (int i = 0; i < 3; i++) {
                preferReplica();
                assertSearchOnNode(replicaNode, 2, null);
            }
            assertEquals("Both shards should use the coordinator's cached eligible sets", 1, eligibilityRequests.get());
        } finally {
            transport.clearAllRules();
        }
    }

    public void testExpiredEligibilityIsRefetched() throws Exception {
        startCluster(1);
        updateReadSettings(true, "500ms");
        final AtomicInteger eligibilityRequests = countEligibilityRequests();
        preferReplica();
        assertSearchOnNode(primaryNode, 1, null);
        assertBusy(() -> {
            preferReplica();
            assertSearchOnNode(replicaNode, 1, null);
        }, 30, TimeUnit.SECONDS);
        final int requestsBeforeWrite = eligibilityRequests.get();

        final MockTransportService primaryTransport = (MockTransportService) internalCluster().getInstance(
            TransportService.class,
            primaryNode
        );
        primaryTransport.addRequestHandlingBehavior(
            PublishCheckpointAction.ACTION_NAME + TransportReplicationAction.PRIMARY_ACTION_SUFFIX,
            (handler, request, channel, task) -> channel.sendResponse(new ReplicationResponse())
        );
        try {
            client().prepareIndex(INDEX_NAME).setId("new").setSource("field", "new").get();
            assertNoFailures(client().admin().indices().prepareRefresh(INDEX_NAME).get());
            assertBusy(() -> {
                preferReplica();
                assertSearchOnNode(primaryNode, 2, null);
            });
            assertBusy(
                () -> assertTrue(
                    "An expired cache entry must cause another eligibility RPC",
                    eligibilityRequests.get() > requestsBeforeWrite
                ),
                30,
                TimeUnit.SECONDS
            );
        } finally {
            primaryTransport.clearAllRules();
        }
    }

    public void testLocalPrimaryInlineAndAsyncFailureRecovery() throws Exception {
        startCluster(1);
        updateReadSettings(true, "1h");

        // 1. Data-node coordinator hosting the primary resolves eligibility synchronously inline on the very first search.
        preferReplicaOn(primaryNode);
        assertSearchFromCoordinatorOnNode(primaryNode, replicaNode, 1, null);

        // 2. Remote coordinator with TTL > 0 falls back to primary on async RPC failure, then recovers after failure clears.
        updateReadSettings(true, "10s");
        final MockTransportService transport = coordinatorTransport();
        final AtomicInteger failedRequests = new AtomicInteger();
        transport.addSendBehavior((connection, requestId, action, request, options) -> {
            if (SegmentReplicationSourceService.Actions.GET_ELIGIBLE_COPIES.equals(action)) {
                failedRequests.incrementAndGet();
                throw new ConnectTransportException(connection.getNode(), "simulated async eligibility failure");
            }
            connection.sendRequest(requestId, action, request, options);
        });
        try {
            preferReplica();
            assertSearchOnNode(primaryNode, 1, null);
            assertBusy(() -> assertEquals(1, failedRequests.get()), 30, TimeUnit.SECONDS);
        } finally {
            transport.clearAllRules();
        }
        assertBusy(() -> {
            preferReplica();
            assertSearchOnNode(replicaNode, 1, null);
        }, 30, TimeUnit.SECONDS);
    }

    public void testEligibilityFailureAndTimeoutFallBackToPrimary() throws Exception {
        startCluster(1);
        final MockTransportService transport = coordinatorTransport();
        for (boolean dropRequest : new boolean[] { false, true }) {
            // Clear any cached entry from the previous iteration before injecting failure/timeout.
            updateReadSettings(true, "0ms");
            updateReadSettings(true, "10s");
            final AtomicInteger failedRequests = new AtomicInteger();
            transport.addSendBehavior((connection, requestId, action, request, options) -> {
                if (SegmentReplicationSourceService.Actions.GET_ELIGIBLE_COPIES.equals(action)) {
                    failedRequests.incrementAndGet();
                    if (dropRequest == false) {
                        throw new ConnectTransportException(connection.getNode(), "simulated eligibility failure");
                    }
                    // Dropping only the eligibility request exercises the async transport timeout, not a search failure.
                    return;
                }
                connection.sendRequest(requestId, action, request, options);
            });
            try {
                preferReplica();
                assertSearchOnNode(primaryNode, 1, null);
                assertBusy(() -> assertEquals(1, failedRequests.get()), 30, TimeUnit.SECONDS);
            } finally {
                transport.clearAllRules();
            }
            assertBusy(() -> {
                preferReplica();
                assertSearchOnNode(replicaNode, 1, null);
            }, 30, TimeUnit.SECONDS);
        }
    }

    public void testPrimaryFailoverInvalidatesCachedEligibility() throws Exception {
        startCluster(1);
        updateReadSettings(true, "1h");
        final AtomicInteger eligibilityRequests = countEligibilityRequests();
        preferReplica();
        assertSearchOnNode(primaryNode, 1, null);
        assertBusy(() -> {
            preferReplica();
            assertSearchOnNode(replicaNode, 1, null);
        }, 30, TimeUnit.SECONDS);
        assertEquals(1, eligibilityRequests.get());
        final long oldPrimaryTerm = clusterState().metadata().index(INDEX_NAME).primaryTerm(0);

        internalCluster().stopRandomNode(InternalTestCluster.nameFilter(primaryNode));
        ensureYellow(INDEX_NAME);
        assertBusy(() -> {
            assertTrue(clusterState().metadata().index(INDEX_NAME).primaryTerm(0) > oldPrimaryTerm);
            assertEquals(nodeId(replicaNode), routingTable().get(0).primaryShard().currentNodeId());
        });
        client().prepareIndex(INDEX_NAME).setId("after-failover").setSource("field", "new-primary").get();
        assertNoFailures(client().admin().indices().prepareRefresh(INDEX_NAME).get());
        // While yellow (only 1 active copy, replica unassigned), the stale entry is evicted and no wasted RPC fires.
        assertSearchOnNode(replicaNode, 2, null);
        assertEquals("Yellow single-active-copy shard must not send wasted eligibility RPC", 1, eligibilityRequests.get());

        // Once a replacement replica joins (green), a search under the new primary term triggers a fresh RPC despite the 1h TTL,
        // and the promoted primary serves replica reads through its replacement replica once caught up.
        final String promotedPrimaryNode = replicaNode;
        final String replacementReplicaNode = internalCluster().startDataAndWarmNodes(1).get(0);
        primaryNode = promotedPrimaryNode;
        replicaNode = replacementReplicaNode;
        ensureGreen(INDEX_NAME);
        preferReplica();
        assertSearchOnNode(promotedPrimaryNode, 2, null);
        assertBusy(
            () -> assertEquals("A new primary term must trigger a new eligibility RPC despite the long TTL", 2, eligibilityRequests.get()),
            30,
            TimeUnit.SECONDS
        );
        flushAndAwaitEligibility();
        updateReadSettings(true, "0ms");
        updateReadSettings(true, "1h");
        preferReplica();
        assertSearchOnNode(promotedPrimaryNode, 2, null);
        assertBusy(() -> {
            preferReplica();
            assertSearchOnNode(replacementReplicaNode, 2, null);
        }, 30, TimeUnit.SECONDS);

        // Verify the promoted primary registered WarmRefreshCheckpointUpdater and excludes lagging replicas on new writes.
        client().prepareIndex(INDEX_NAME).setId("post-promotion-write").setSource("field", "v3").get();
        final MockTransportService promotedTransport = (MockTransportService) internalCluster().getInstance(
            TransportService.class,
            promotedPrimaryNode
        );
        promotedTransport.addRequestHandlingBehavior(
            PublishCheckpointAction.ACTION_NAME + TransportReplicationAction.PRIMARY_ACTION_SUFFIX,
            (handler, request, channel, task) -> channel.sendResponse(new ReplicationResponse())
        );
        try {
            assertNoFailures(client().admin().indices().prepareRefresh(INDEX_NAME).get());
            final IndexShard promotedPrimary = getIndexShard(promotedPrimaryNode, INDEX_NAME);
            assertBusy(
                () -> assertEquals(
                    Set.of(promotedPrimary.routingEntry().allocationId().getId()),
                    promotedPrimary.getEligibleAllocationIds()
                )
            );
        } finally {
            promotedTransport.clearAllRules();
        }
    }

    public void testMixedWarmAndHotSearchAndKillSwitchUnderActiveReads() throws Exception {
        startCluster(1);
        final String hotIndex = "hot-index";
        assertAcked(
            prepareCreate(hotIndex).setSettings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
                    .put("index.refresh_interval", "-1")
            )
        );
        ensureGreen(hotIndex);
        client().prepareIndex(hotIndex).setId("hot-doc").setSource("field", "hot").get();
        assertNoFailures(client().admin().indices().prepareRefresh(hotIndex).get());

        updateReadSettings(true, "2s");
        final AtomicInteger eligibilityRequests = countEligibilityRequests();
        // Warm up warm index eligibility while searching both warm and hot indices together.
        assertEquals(
            2L,
            client(coordinator).prepareSearch(INDEX_NAME, hotIndex).setRequestCache(false).get().getHits().getTotalHits().value()
        );
        assertBusy(() -> {
            preferReplica();
            assertSearchOnNode(replicaNode, 1, null);
        }, 30, TimeUnit.SECONDS);
        assertEquals(
            2L,
            client(coordinator).prepareSearch(INDEX_NAME, hotIndex).setRequestCache(false).get().getHits().getTotalHits().value()
        );

        // Dynamic kill switch 2s -> 0s clears cached eligibility and stops eligibility RPCs while mixed searches succeed.
        updateReadSettings(true, "0s");
        final int rpcsAtDisable = eligibilityRequests.get();
        for (int i = 0; i < 5; i++) {
            preferReplica();
            assertSearchOnNode(primaryNode, 1, null);
            assertEquals(
                2L,
                client(coordinator).prepareSearch(INDEX_NAME, hotIndex).setRequestCache(false).get().getHits().getTotalHits().value()
            );
        }
        assertEquals("No eligibility RPCs may fire while TTL=0s", rpcsAtDisable, eligibilityRequests.get());

        // Dynamic re-enable 0s -> 2s resumes replica reads cleanly.
        updateReadSettings(true, "2s");
        preferReplica();
        assertSearchOnNode(primaryNode, 1, null);
        assertBusy(() -> {
            preferReplica();
            assertSearchOnNode(replicaNode, 1, null);
        }, 30, TimeUnit.SECONDS);
        assertTrue(eligibilityRequests.get() > rpcsAtDisable);
    }

    private void startCluster(int shards) throws Exception {
        numberOfShards = shards;
        coordinator = internalCluster().startClusterManagerOnlyNode();
        primaryNode = internalCluster().startDataAndWarmNodes(1).get(0);
        assertAcked(
            prepareCreate(INDEX_NAME).setSettings(
                Settings.builder()
                    .put(indexSettings())
                    .put(IndexModule.IS_WARM_INDEX_SETTING.getKey(), true)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, shards)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
                    .put("index.refresh_interval", "-1")
                    .put("index.translog.flush_threshold_size", "1gb")
            )
        );
        ensureYellow(INDEX_NAME);
        replicaNode = internalCluster().startDataAndWarmNodes(1).get(0);
        ensureGreen(INDEX_NAME);
        for (int shard = 0; shard < shards; shard++) {
            assertEquals(nodeId(primaryNode), routingTable().get(shard).primaryShard().currentNodeId());
        }
        final IndexMetadata metadata = clusterState().metadata().index(INDEX_NAME);
        for (int shard = 0; shard < shards; shard++) {
            int suffix = 0;
            String id;
            do {
                id = "initial-" + shard + "-" + suffix++;
            } while (OperationRouting.generateShardId(metadata, id, null) != shard);
            client().prepareIndex(INDEX_NAME).setId(id).setSource("field", "initial").get();
        }
        flushAndAwaitEligibility();
    }

    private void flushAndAwaitEligibility() throws Exception {
        // Force a new commit before refresh so RemoteStoreRefreshListener re-uploads and publishes even after a suppressed refresh.
        assertNoFailures(client().admin().indices().prepareFlush(INDEX_NAME).setForce(true).setWaitIfOngoing(true).get());
        assertNoFailures(client().admin().indices().prepareRefresh(INDEX_NAME).get());
        assertBusy(() -> {
            for (int shard = 0; shard < numberOfShards; shard++) {
                final IndexShard primary = getIndexShardFromShardId(primaryNode, INDEX_NAME, shard);
                final IndexShardRoutingTable routing = routingTable().get(shard);
                final IndexShard replica = getIndexShardFromShardId(replicaNode, INDEX_NAME, shard);
                assertEquals(
                    primary.getLatestReplicationCheckpoint().getSegmentInfosVersion(),
                    replica.getLatestReplicationCheckpoint().getSegmentInfosVersion()
                );
                if (primary.indexSettings().isWarmReplicaReadsEnabled()) {
                    assertEquals(
                        Set.of(routing.primaryShard().allocationId().getId(), routing.replicaShards().get(0).allocationId().getId()),
                        primary.getEligibleAllocationIds()
                    );
                } else {
                    assertTrue(primary.getEligibleAllocationIds().isEmpty());
                }
            }
        }, 30, TimeUnit.SECONDS);
    }

    private void updateReadSettings(boolean enabled, String ttl) throws Exception {
        assertAcked(
            client().admin()
                .cluster()
                .prepareUpdateSettings()
                .setTransientSettings(Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), ttl))
        );
        assertAcked(
            client().admin()
                .indices()
                .prepareUpdateSettings(INDEX_NAME)
                .setSettings(Settings.builder().put(IndexSettings.INDEX_WARM_REPLICA_READS_ENABLED.getKey(), enabled))
        );
        if (enabled) {
            assertBusy(() -> {
                for (int shard = 0; shard < numberOfShards; shard++) {
                    assertFalse(getIndexShardFromShardId(primaryNode, INDEX_NAME, shard).getEligibleAllocationIds().isEmpty());
                }
            }, 30, TimeUnit.SECONDS);
        }
    }

    private AtomicInteger countEligibilityRequests() {
        final AtomicInteger requests = new AtomicInteger();
        coordinatorTransport().addSendBehavior((connection, requestId, action, request, options) -> {
            if (SegmentReplicationSourceService.Actions.GET_ELIGIBLE_COPIES.equals(action)) {
                requests.incrementAndGet();
            }
            connection.sendRequest(requestId, action, request, options);
        });
        return requests;
    }

    private MockTransportService coordinatorTransport() {
        return (MockTransportService) internalCluster().getInstance(TransportService.class, coordinator);
    }

    private ClusterState clusterState() {
        return client(coordinator).admin().cluster().prepareState().get().getState();
    }

    private Map<Integer, IndexShardRoutingTable> routingTable() {
        return clusterState().routingTable().index(INDEX_NAME).getShards();
    }

    private String nodeId(String nodeName) {
        return internalCluster().getInstance(TransportService.class, nodeName).getLocalNode().getId();
    }

    private void preferReplica() {
        preferReplicaOn(coordinator);
    }

    private void preferReplicaOn(String coordNode) {
        // Seed ARS rather than relying on random shard ordering or timing differences between machines.
        final ResponseCollectorService collector = internalCluster().getInstance(SearchService.class, coordNode)
            .getResponseCollectorService();
        final long serviceTime = TimeUnit.MILLISECONDS.toNanos(1);
        collector.addNodeStatistics(nodeId(primaryNode), 1000, TimeUnit.SECONDS.toNanos(10), serviceTime);
        collector.addNodeStatistics(nodeId(replicaNode), 0, serviceTime, serviceTime);
        assertTrue(
            "The replica must have the better ARS rank before dispatch",
            collector.getNodeStatistics(nodeId(primaryNode)).get().rank(1) > collector.getNodeStatistics(nodeId(replicaNode)).get().rank(1)
        );
    }

    private void assertSearchOnNode(String nodeName, long expectedDocs, String preference) {
        assertSearchFromCoordinatorOnNode(coordinator, nodeName, expectedDocs, preference);
    }

    private void assertSearchFromCoordinatorOnNode(String coordNode, String nodeName, long expectedDocs, String preference) {
        final SearchResponse response = client(coordNode).prepareSearch(INDEX_NAME)
            .setPreference(preference)
            .setRequestCache(false)
            .setSize(10)
            .get();
        assertNoFailures(response);
        assertEquals(numberOfShards, response.getSuccessfulShards());
        assertHitCount(response, expectedDocs);
        assertTrue(response.getHits().getHits().length > 0);
        for (SearchHit hit : response.getHits()) {
            assertEquals("Unexpected serving node for search preference " + preference, nodeId(nodeName), hit.getShard().getNodeId());
        }
    }
}
