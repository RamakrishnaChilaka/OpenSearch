/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.indices.replication;

import org.opensearch.Version;
import org.opensearch.action.support.replication.ClusterStateCreationUtils;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.IndexShardRoutingTable;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.AbstractRunnable;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.transport.TransportResponse;
import org.opensearch.index.IndexSettings;
import org.opensearch.indices.WarmReplicaReadSettings;
import org.opensearch.tasks.TaskResourceTrackingService;
import org.opensearch.telemetry.metrics.Counter;
import org.opensearch.telemetry.metrics.MetricsRegistry;
import org.opensearch.telemetry.metrics.noop.NoopMetricsRegistry;
import org.opensearch.telemetry.tracing.noop.NoopTracer;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.transport.CapturingTransport;
import org.opensearch.test.transport.CapturingTransport.CapturedRequest;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.Transport;
import org.opensearch.transport.TransportException;
import org.opensearch.transport.TransportInterceptor;
import org.opensearch.transport.TransportRequest;
import org.opensearch.transport.TransportRequestOptions;
import org.opensearch.transport.TransportResponseHandler;
import org.opensearch.transport.TransportService;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Delayed;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

public class WarmEligibilityServiceTests extends OpenSearchTestCase {

    private TestThreadPool threadPool;
    private CapturingTransport transport;
    private TransportService transportService;
    private ClusterService clusterService;
    private ClusterSettings clusterSettings;
    private WarmReplicaReadSettings settings;
    private AtomicLong clockNanos;
    private WarmEligibilityService service;
    private ClusterState state;
    private ShardId shardId;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        threadPool = new TestThreadPool(getTestName());
        transport = new CapturingTransport();
        final DiscoveryNode coordinator = new DiscoveryNode("coordinator", buildNewFakeTransportAddress(), Version.CURRENT);
        transportService = transport.createTransportService(
            Settings.EMPTY,
            threadPool,
            TransportService.NOOP_TRANSPORT_INTERCEPTOR,
            address -> coordinator,
            null,
            Set.of(),
            NoopTracer.INSTANCE
        );
        transportService.start();
        transportService.acceptIncomingRequests();
        state = ClusterStateCreationUtils.state("index", false, ShardRoutingState.STARTED, ShardRoutingState.STARTED);
        shardId = state.routingTable().index("index").shard(0).shardId();
        clusterService = mock(ClusterService.class);
        when(clusterService.isStateInitialised()).thenReturn(true);
        when(clusterService.state()).thenAnswer(inv -> state);
        clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        settings = new WarmReplicaReadSettings(Settings.EMPTY, clusterSettings);
        clockNanos = new AtomicLong(TimeUnit.SECONDS.toNanos(100));
        service = newInlineImmediateService(
            transportService,
            clusterService,
            settings,
            NoopMetricsRegistry.INSTANCE,
            null,
            clockNanos::get
        );
        service.start();
    }

    /**
     * Subclass overriding only {@link WarmEligibilityService#executeEligibilityBatch} to run immediate flushes
     * inline for deterministic single-threaded state-machine tests. Real {@code GENERIC} thread-pool execution
     * and rejection handling are tested separately with unsubclassed {@link WarmEligibilityService} instances.
     */
    private static WarmEligibilityService newInlineImmediateService(
        TransportService transportService,
        ClusterService clusterService,
        WarmReplicaReadSettings settings,
        MetricsRegistry metricsRegistry,
        @org.opensearch.common.Nullable java.util.function.Function<ShardId, Set<String>> localEligibleLookup,
        java.util.function.LongSupplier nanoTime
    ) {
        return new WarmEligibilityService(transportService, clusterService, settings, metricsRegistry, localEligibleLookup, nanoTime) {
            @Override
            void executeEligibilityBatch(AbstractRunnable task) {
                task.run();
            }
        };
    }

    private void setEligibleCacheTtl(TimeValue ttl) {
        clusterSettings.applySettings(
            Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), ttl.getStringRep()).build()
        );
    }

    @Override
    public void tearDown() throws Exception {
        try {
            if (service != null) {
                service.close();
            }
            transportService.close();
            ThreadPool.terminate(threadPool, 30, TimeUnit.SECONDS);
        } finally {
            super.tearDown();
        }
    }

    private static Map<ShardId, Set<String>> resolve(WarmEligibilityService svc, List<ShardId> shards, ClusterState st) {
        if (shards.isEmpty()) {
            return Collections.emptyMap();
        }
        if (shards.size() == 1) {
            final ShardId sid = shards.get(0);
            final IndexMetadata md = st.metadata().index(sid.getIndex());
            final IndexShardRoutingTable stbl = st.routingTable().shardRoutingTable(sid);
            if (md == null || stbl == null) {
                return Collections.emptyMap();
            }
            final Set<String> eligible = svc.resolveEligible(stbl, md, st);
            return eligible != null ? Collections.singletonMap(sid, eligible) : Collections.emptyMap();
        }
        final WarmEligibilityService.RefreshBatch batch = svc.newRefreshBatch();
        final Map<ShardId, Set<String>> result = new HashMap<>();
        for (ShardId sid : shards) {
            final IndexMetadata md = st.metadata().index(sid.getIndex());
            final IndexShardRoutingTable stbl = st.routingTable().shardRoutingTable(sid);
            if (md == null || stbl == null) {
                continue;
            }
            final Set<String> eligible = svc.resolveEligible(stbl, md, st, batch);
            if (eligible != null) {
                result.put(sid, eligible);
            }
        }
        svc.triggerRefreshBatch(batch);
        return result;
    }

    public void testConcurrentAsyncMissAndRefreshAheadSingleFlight() throws Exception {
        final int threads = 8;
        final CyclicBarrier coldBarrier = new CyclicBarrier(threads);
        final List<Thread> workers = new ArrayList<>(threads);
        final AtomicReference<Throwable> error = new AtomicReference<>();
        for (int i = 0; i < threads; i++) {
            final Thread t = new Thread(() -> {
                try {
                    coldBarrier.await(5, TimeUnit.SECONDS);
                    assertEquals(Collections.emptyMap(), resolve(service, List.of(shardId), state));
                } catch (Throwable ex) {
                    error.compareAndSet(null, ex);
                }
            });
            workers.add(t);
            t.start();
        }
        for (Thread t : workers) {
            t.join(5000);
        }
        assertNull(error.get());

        final CapturedRequest[] coldReqs = transport.getCapturedRequestsAndClear();
        assertEquals("Concurrent cold misses must single-flight to one RPC", 1, coldReqs.length);
        assertEquals(1, service.asyncRefreshInFlightCount());

        final Set<String> eligible = allAllocationIds(shardId);
        respond(coldReqs[0], Map.of(shardId, eligible));
        assertEquals(0, service.asyncRefreshInFlightCount());
        assertEquals(1, service.cachedEntryCount());

        // Advance into the refresh-ahead window (850ms elapsed, 150ms remaining <= 200ms).
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(850));
        final CyclicBarrier refreshBarrier = new CyclicBarrier(threads);
        workers.clear();
        for (int i = 0; i < threads; i++) {
            final Thread t = new Thread(() -> {
                try {
                    refreshBarrier.await(5, TimeUnit.SECONDS);
                    assertEquals(Map.of(shardId, eligible), resolve(service, List.of(shardId), state));
                } catch (Throwable ex) {
                    error.compareAndSet(null, ex);
                }
            });
            workers.add(t);
            t.start();
        }
        for (Thread t : workers) {
            t.join(5000);
        }
        assertNull(error.get());

        final CapturedRequest[] refreshReqs = transport.getCapturedRequestsAndClear();
        assertEquals("Exactly one refresh-ahead RPC should fire", 1, refreshReqs.length);
        final Set<String> primaryOnly = Set.of(primaryAllocationId(shardId));
        respond(refreshReqs[0], Map.of(shardId, primaryOnly));
        assertEquals(0, service.asyncRefreshInFlightCount());

        // Advance past original expiry: refreshed entry stays live and primary-only skips refresh-ahead.
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(750));
        assertEquals(Map.of(shardId, primaryOnly), resolve(service, List.of(shardId), state));
        assertEquals("Primary-only cached entry must not trigger refresh-ahead", 0, transport.capturedRequests().length);
    }

    public void testEmptyAndFailedResponsesApplyNegativeCooldownWithoutClobberingPositive() {
        // 1. Cold miss -> RPC failure -> 200ms negative cooldown suppresses tight-loop retries.
        assertEquals(Collections.emptyMap(), resolve(service, List.of(shardId), state));
        final CapturedRequest[] req1 = transport.getCapturedRequestsAndClear();
        assertEquals(1, req1.length);
        fail(req1[0], new TransportException("primary-failure"));
        assertEquals(0, service.asyncRefreshInFlightCount());

        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(100));
        for (int i = 0; i < 3; i++) {
            assertEquals(Collections.emptyMap(), resolve(service, List.of(shardId), state));
        }
        assertEquals("Negative cooldown must suppress retries during 200ms window", 0, transport.capturedRequests().length);

        // 2. After 200ms cooldown expires, next miss refreshes and caches positive copies.
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(150));
        final Set<String> eligible = allAllocationIds(shardId);
        warmCache(shardId, eligible);

        // 3. Refresh-ahead empty response must NOT clobber unexpired positive entry.
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(850));
        assertEquals(Map.of(shardId, eligible), resolve(service, List.of(shardId), state));
        final CapturedRequest[] refreshReq = transport.getCapturedRequestsAndClear();
        assertEquals(1, refreshReq.length);
        respond(refreshReq[0], Collections.emptyMap());

        assertEquals(Map.of(shardId, eligible), resolve(service, List.of(shardId), state));
    }

    public void testDeterministicMicroBatchingCoalesceCapacityChunkingCloseAndRejection() {
        final List<AbstractRunnable> scheduledDispatches = new ArrayList<>();
        final AtomicInteger cancelledTimers = new AtomicInteger();
        final AtomicBoolean rejectNextSchedule = new AtomicBoolean(false);
        final WarmEligibilityService deterministicService = new WarmEligibilityService(
            transportService,
            clusterService,
            settings,
            NoopMetricsRegistry.INSTANCE,
            null,
            clockNanos::get
        ) {
            @Override
            void executeEligibilityBatch(AbstractRunnable task) {
                task.run();
            }

            @Override
            Scheduler.ScheduledCancellable scheduleEligibilityBatch(AbstractRunnable task, long delayNanos) {
                if (rejectNextSchedule.getAndSet(false)) {
                    task.onRejection(new OpenSearchRejectedExecutionException("search-full"));
                    return new Scheduler.ScheduledCancellable() {
                        @Override
                        public boolean cancel() {
                            return false;
                        }

                        @Override
                        public boolean isCancelled() {
                            return true;
                        }

                        @Override
                        public long getDelay(TimeUnit unit) {
                            return 0L;
                        }

                        @Override
                        public int compareTo(Delayed o) {
                            return 0;
                        }
                    };
                }
                scheduledDispatches.add(task);
                return new Scheduler.ScheduledCancellable() {
                    private boolean cancelled;

                    @Override
                    public boolean cancel() {
                        if (cancelled == false) {
                            cancelled = true;
                            cancelledTimers.incrementAndGet();
                            return true;
                        }
                        return false;
                    }

                    @Override
                    public boolean isCancelled() {
                        return cancelled;
                    }

                    @Override
                    public long getDelay(TimeUnit unit) {
                        return 0L;
                    }

                    @Override
                    public int compareTo(Delayed o) {
                        return 0;
                    }
                };
            }
        };
        deterministicService.start();

        // 70 shards hosted on one primary node.
        final int totalShards = WarmEligibilityService.MAX_ASYNC_COALESCE_BATCH_SIZE + 6;
        state = singleNodePrimaryState("burst-index", totalShards, "primary-1");
        final List<ShardId> shards = new ArrayList<>(totalShards);
        for (int i = 0; i < totalShards; i++) {
            shards.add(state.routingTable().index("burst-index").shard(i).shardId());
        }

        // 1. Idle node sends shard 0 immediately without scheduling a timer.
        resolve(deterministicService, List.of(shards.get(0)), state);
        assertEquals(0, scheduledDispatches.size());
        final CapturedRequest[] idleReq = transport.getCapturedRequestsAndClear();
        assertEquals(1, idleReq.length);
        assertEquals(List.of(shards.get(0)), ((GetEligibleCopiesRequest) idleReq[0].request).getShardIds());
        respond(idleReq[0], Map.of(shards.get(0), allAllocationIds(shards.get(0))));

        // 2. Shards 1..3 arrive 1ms later (inside 50ms window): queued behind ONE deterministic dispatch timer.
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1));
        for (int i = 1; i <= 3; i++) {
            resolve(deterministicService, List.of(shards.get(i)), state);
        }
        assertEquals(0, transport.capturedRequests().length);
        assertEquals(1, scheduledDispatches.size());

        // Trigger the dispatch explicitly -> all 3 shards go out in ONE batched RPC.
        scheduledDispatches.remove(0).run();
        final CapturedRequest[] coalescedReq = transport.getCapturedRequestsAndClear();
        assertEquals(1, coalescedReq.length);
        assertEquals(
            Set.of(shards.get(1), shards.get(2), shards.get(3)),
            Set.copyOf(((GetEligibleCopiesRequest) coalescedReq[0].request).getShardIds())
        );
        respond(coalescedReq[0], Collections.emptyMap());

        // 3. Capacity dispatch (>= 64) cancels pending timer and splits > 64 shards into 2 chunks.
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1));
        resolve(deterministicService, List.of(shards.get(4)), state);
        assertEquals(1, scheduledDispatches.size());
        assertEquals(0, transport.capturedRequests().length);

        resolve(deterministicService, shards.subList(5, totalShards), state);
        assertEquals("Capacity dispatch must cancel pending timer", 1, cancelledTimers.get());
        final CapturedRequest[] capReqs = transport.getCapturedRequestsAndClear();
        assertEquals("66 targets must split into 64 + 2", 2, capReqs.length);
        assertEquals(
            WarmEligibilityService.MAX_ASYNC_COALESCE_BATCH_SIZE,
            ((GetEligibleCopiesRequest) capReqs[0].request).getShardIds().size()
        );
        assertEquals(2, ((GetEligibleCopiesRequest) capReqs[1].request).getShardIds().size());
        // Running stale cancelled dispatch runnable must be a no-op.
        scheduledDispatches.remove(0).run();
        assertEquals(0, transport.capturedRequests().length);
        respond(capReqs[0], Collections.emptyMap());
        respond(capReqs[1], Collections.emptyMap());
        assertEquals(0, deterministicService.asyncRefreshInFlightCount());

        // 4. Scheduling rejection on GENERIC pool drains pending targets and releases tokens.
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(300));
        resolve(deterministicService, List.of(shards.get(1)), state);
        respond(transport.getCapturedRequestsAndClear()[0], Collections.emptyMap());
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1));
        rejectNextSchedule.set(true);
        resolve(deterministicService, List.of(shards.get(2)), state);
        assertEquals("Rejected dispatch must release claimed tokens", 0, deterministicService.asyncRefreshInFlightCount());

        // 5. Node departure while targets are queued closes batcher, cancels timer, and releases tokens.
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1));
        resolve(deterministicService, List.of(shards.get(3)), state);
        assertEquals(1, deterministicService.asyncRefreshInFlightCount());
        assertEquals(1, deterministicService.asyncNodeBatcherCount());
        final ClusterState previous = state;
        state = ClusterState.builder(state).nodes(DiscoveryNodes.builder(state.nodes()).remove("primary-1")).build();
        deterministicService.clusterChanged(new ClusterChangedEvent("node-left", state, previous));
        assertEquals(0, deterministicService.asyncNodeBatcherCount());
        assertEquals("Departed node batcher drain must release tokens", 0, deterministicService.asyncRefreshInFlightCount());
        assertEquals(0, transport.capturedRequests().length);

        // 6. close() cancels pending timers, clears cache/batchers/tokens, and suppresses future dispatches.
        state = singleNodePrimaryState("close-idx", 3, "primary-close");
        final ShardId c0 = state.routingTable().index("close-idx").shard(0).shardId();
        final ShardId c1 = state.routingTable().index("close-idx").shard(1).shardId();
        resolve(deterministicService, List.of(c0), state);
        respond(transport.getCapturedRequestsAndClear()[0], Map.of(c0, allAllocationIds(c0)));
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1));
        resolve(deterministicService, List.of(c1), state);
        assertEquals(1, deterministicService.asyncNodeBatcherCount());
        assertTrue(deterministicService.cachedEntryCount() > 0);
        final int cancelledBeforeClose = cancelledTimers.get();
        deterministicService.close();
        assertEquals(cancelledBeforeClose + 1, cancelledTimers.get());
        assertEquals(0, deterministicService.asyncNodeBatcherCount());
        assertEquals(0, deterministicService.asyncRefreshInFlightCount());
        assertEquals(0, deterministicService.cachedEntryCount());
        assertEquals(Collections.emptyMap(), resolve(deterministicService, List.of(c0), state));
        assertEquals(0, transport.capturedRequests().length);
    }

    public void testIncarnationAwareTokenReplacementAndLateResponseGuards() {
        // Keep old RPC pending across term bump, settings bump, relocation, and rejoin: each must
        // immediately replace the obsolete token (no 5s wait) and reject late old responses.
        resolve(service, List.of(shardId), state);
        final CapturedRequest reqTerm1 = transport.getCapturedRequestsAndClear()[0];
        assertEquals(1, service.asyncRefreshInFlightCount());

        // 1. Primary term bump WITHOUT calling clusterChanged: immediate replacement refresh.
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
        final long currentTerm = state.metadata().index("index").primaryTerm(0);
        final IndexMetadata bumpedTerm = IndexMetadata.builder(state.metadata().index("index")).primaryTerm(0, currentTerm + 1L).build();
        state = ClusterState.builder(state).metadata(Metadata.builder(state.metadata()).put(bumpedTerm, false)).build();
        resolve(service, List.of(shardId), state);
        final CapturedRequest reqTerm2 = transport.getCapturedRequestsAndClear()[0];
        // Late old response from term 1 arrives while term 2 is STILL pending -> ignored and preserves term 2 token!
        respond(reqTerm1, Map.of(shardId, allAllocationIds(shardId)));
        assertEquals(0, service.cachedEntryCount());
        assertEquals("Late old callback must not remove replacement token", 1, service.asyncRefreshInFlightCount());
        respond(reqTerm2, Map.of(shardId, allAllocationIds(shardId)));
        assertEquals(1, service.cachedEntryCount());

        // 2. Settings version bump with pending RPC.
        clockNanos.addAndGet(TimeUnit.SECONDS.toNanos(2));
        resolve(service, List.of(shardId), state);
        final CapturedRequest reqSettingsOld = transport.getCapturedRequestsAndClear()[0];
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
        final IndexMetadata bumpedSettings = IndexMetadata.builder(state.metadata().index("index"))
            .settingsVersion(state.metadata().index("index").getSettingsVersion() + 1)
            .build();
        state = ClusterState.builder(state).metadata(Metadata.builder(state.metadata()).put(bumpedSettings, false)).build();
        resolve(service, List.of(shardId), state);
        final CapturedRequest reqSettingsNew = transport.getCapturedRequestsAndClear()[0];
        respond(reqSettingsOld, Map.of(shardId, allAllocationIds(shardId)));
        assertEquals("Late old settings response must not publish stale entry", 1, service.asyncRefreshInFlightCount());
        respond(reqSettingsNew, Map.of(shardId, allAllocationIds(shardId)));
        assertEquals(0, service.asyncRefreshInFlightCount());

        // 3. Primary relocation with pending RPC.
        clockNanos.addAndGet(TimeUnit.SECONDS.toNanos(2));
        resolve(service, List.of(shardId), state);
        final CapturedRequest reqOldAlloc = transport.getCapturedRequestsAndClear()[0];
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
        final ShardRouting oldPrimary = state.routingTable().index("index").shard(0).primaryShard();
        final ShardRouting newPrimary = TestShardRouting.newShardRouting(
            shardId,
            oldPrimary.currentNodeId(),
            true,
            ShardRoutingState.STARTED
        );
        final IndexShardRoutingTable.Builder relocated = new IndexShardRoutingTable.Builder(shardId).addShard(newPrimary);
        for (ShardRouting replica : state.routingTable().index("index").shard(0).replicaShards()) {
            relocated.addShard(replica);
        }
        state = ClusterState.builder(state)
            .routingTable(
                RoutingTable.builder(state.routingTable())
                    .add(new IndexRoutingTable.Builder(shardId.getIndex()).addIndexShard(relocated.build()).build())
                    .build()
            )
            .build();
        resolve(service, List.of(shardId), state);
        final CapturedRequest reqNewAlloc = transport.getCapturedRequestsAndClear()[0];
        respond(reqOldAlloc, Map.of(shardId, Set.of(oldPrimary.allocationId().getId())));
        assertEquals(1, service.asyncRefreshInFlightCount());
        respond(reqNewAlloc, Map.of(shardId, Set.of(newPrimary.allocationId().getId())));
        assertEquals(0, service.asyncRefreshInFlightCount());

        // 4. Disabling index.warm.replica_reads.enabled evicts cache via clusterChanged.
        final ClusterState beforeDisableState = state;
        final IndexMetadata beforeDisable = state.metadata().index("index");
        final IndexMetadata disabledIndex = IndexMetadata.builder(beforeDisable)
            .settings(
                Settings.builder().put(beforeDisable.getSettings()).put(IndexSettings.INDEX_WARM_REPLICA_READS_ENABLED.getKey(), false)
            )
            .settingsVersion(beforeDisable.getSettingsVersion() + 1)
            .build();
        state = ClusterState.builder(state).metadata(Metadata.builder(state.metadata()).put(disabledIndex, false)).build();
        service.clusterChanged(new ClusterChangedEvent("disable_warm_replica_reads", state, beforeDisableState));
        assertEquals(0, service.cachedEntryCount());

        // 5. Post-publish staleness race: clusterService.state() advances between initial check and post-publish check.
        state = ClusterStateCreationUtils.state("index", false, ShardRoutingState.STARTED, ShardRoutingState.STARTED);
        shardId = state.routingTable().index("index").shard(0).shardId();
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
        final ClusterState liveState = state;
        final ClusterState deletedState = ClusterState.builder(liveState)
            .metadata(Metadata.builder(liveState.metadata()).remove("index"))
            .build();
        resolve(service, List.of(shardId), liveState);
        final CapturedRequest postPublishReq = transport.getCapturedRequestsAndClear()[0];
        when(clusterService.state()).thenReturn(liveState, deletedState);
        respond(postPublishReq, Map.of(shardId, allAllocationIds(shardId)));
        assertEquals("Post-publish recheck must remove concurrently deleted shard", 0, service.cachedEntryCount());
    }

    public void testOutOfOrderSampleGuardWithLongTtlAndPendingReplacementToken() {
        // Use 30s TTL so request 1 (at t=100s) is still TTL-valid at t=106s after token deadline expires!
        setEligibleCacheTtl(TimeValue.timeValueSeconds(30));

        resolve(service, List.of(shardId), state);
        final CapturedRequest req1 = transport.getCapturedRequestsAndClear()[0];

        // Advance past 5.1s token deadline so request 2 starts at t=106s.
        clockNanos.addAndGet(TimeUnit.SECONDS.toNanos(6));
        resolve(service, List.of(shardId), state);
        final CapturedRequest req2 = transport.getCapturedRequestsAndClear()[0];

        // Request 2 finishes first at t=106.1s with primary-only.
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(100));
        final Set<String> newerSet = Set.of(primaryAllocationId(shardId));
        respond(req2, Map.of(shardId, newerSet));

        // Request 1 (sent at t=100s, still TTL-valid until t=130s!) arrives late with older replica set.
        // Sample-order guard must reject overwriting the newer t=106s entry!
        respond(req1, Map.of(shardId, allAllocationIds(shardId)));
        assertEquals(
            "Older still-TTL-valid sample must not overwrite newer sample",
            Map.of(shardId, newerSet),
            resolve(service, List.of(shardId), state)
        );

        // Conservative send-anchored expiry: advance to t=136s (30s after sendStartNanos=106s, only 29.9s after response).
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(29_900));
        assertEquals("Expiry must anchor to sendStartNanos", Collections.emptyMap(), resolve(service, List.of(shardId), state));
    }

    public void testDynamicTtlShrinkAndZeroTtlKillSwitchTakeEffectImmediately() {
        final Set<String> eligible = allAllocationIds(shardId);
        warmCache(shardId, eligible);

        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(300));
        setEligibleCacheTtl(TimeValue.timeValueMillis(200));

        assertEquals(Collections.emptyMap(), resolve(service, List.of(shardId), state));
        final CapturedRequest[] shrinkReqs = transport.getCapturedRequestsAndClear();
        assertEquals(1, shrinkReqs.length);
        respond(shrinkReqs[0], Map.of(shardId, eligible));
        assertEquals(1, service.cachedEntryCount());

        // Setting eligible_cache_ttl=0 acts as an immediate cluster-wide kill switch (zero RPCs, routes PRIMARY_FIRST),
        // and clusterChanged clears cached entries from the disabled generation.
        setEligibleCacheTtl(TimeValue.ZERO);
        assertEquals(Collections.emptyMap(), resolve(service, List.of(shardId), state));
        assertEquals("ttl=0 kill switch must send zero RPCs", 0, transport.capturedRequests().length);
        final ClusterState metadataBump = ClusterState.builder(state)
            .metadata(
                Metadata.builder(state.metadata())
                    .persistentSettings(
                        Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "0s").build()
                    )
            )
            .build();
        service.clusterChanged(new ClusterChangedEvent("ttl-zero", metadataBump, state));
        assertEquals(0, service.cachedEntryCount());
    }

    public void testSystemContextIsolationAndTaskIdStripping() throws Exception {
        final AtomicBoolean sawSystemContext = new AtomicBoolean(false);
        final AtomicReference<String> sawCallerHeader = new AtomicReference<>("unset");
        final AtomicReference<Object> sawTaskId = new AtomicReference<>("unset");
        final AtomicReference<Thread> sawThread = new AtomicReference<>();
        final CountDownLatch ctxSent = new CountDownLatch(1);
        final CapturingTransport localTransport = new CapturingTransport();
        final DiscoveryNode coordinator = new DiscoveryNode("coordinator-ctx", buildNewFakeTransportAddress(), Version.CURRENT);
        final TransportInterceptor ctxCapture = new TransportInterceptor() {
            @Override
            public AsyncSender interceptSender(AsyncSender sender) {
                return new AsyncSender() {
                    @Override
                    public <T extends TransportResponse> void sendRequest(
                        Transport.Connection connection,
                        String action,
                        TransportRequest request,
                        TransportRequestOptions options,
                        TransportResponseHandler<T> handler
                    ) {
                        final ThreadContext tc = threadPool.getThreadContext();
                        sawThread.set(Thread.currentThread());
                        sawSystemContext.set(tc.isSystemContext());
                        sawCallerHeader.set(tc.getHeader("x-caller"));
                        sawTaskId.set(tc.getTransient(TaskResourceTrackingService.TASK_ID));
                        sender.sendRequest(connection, action, request, options, handler);
                        ctxSent.countDown();
                    }
                };
            }
        };
        final TransportService ctxTransportService = localTransport.createTransportService(
            Settings.EMPTY,
            threadPool,
            ctxCapture,
            address -> coordinator,
            null,
            Set.of(),
            NoopTracer.INSTANCE
        );
        ctxTransportService.start();
        ctxTransportService.acceptIncomingRequests();
        try (
            WarmEligibilityService ctxService = new WarmEligibilityService(
                ctxTransportService,
                clusterService,
                settings,
                NoopMetricsRegistry.INSTANCE,
                null,
                clockNanos::get
            )
        ) {
            ctxService.start();
            final Thread callerThread = Thread.currentThread();
            try (ThreadContext.StoredContext ignored = threadPool.getThreadContext().stashContext()) {
                threadPool.getThreadContext().putHeader("x-caller", "user-req");
                threadPool.getThreadContext().putTransient(TaskResourceTrackingService.TASK_ID, 99L);
                resolve(ctxService, List.of(shardId), state);
                assertEquals("user-req", threadPool.getThreadContext().getHeader("x-caller"));
                assertEquals(Long.valueOf(99L), threadPool.getThreadContext().getTransient(TaskResourceTrackingService.TASK_ID));
            }
            assertTrue("Immediate flush must dispatch on GENERIC", ctxSent.await(5, TimeUnit.SECONDS));
            assertNotSame("Immediate flush must not run on the search routing thread", callerThread, sawThread.get());
            assertTrue("Immediate flush must run on GENERIC thread pool", sawThread.get().getName().contains("[generic]"));
            assertTrue("Outgoing async RPC must run under system context", sawSystemContext.get());
            assertNull("Caller header must be stripped", sawCallerHeader.get());
            assertNull("Caller TASK_ID must be stripped", sawTaskId.get());
            localTransport.getCapturedRequestsAndClear();
        } finally {
            ctxTransportService.close();
        }
    }

    public void testGenericScheduleAndNodeBackoff() throws Exception {
        // 1. Verify BOTH immediate flush (generic().execute) and coalesced timer (schedule) use ThreadPool.Names.GENERIC.
        final AtomicReference<String> scheduledPool = new AtomicReference<>();
        final AtomicInteger genericImmediateSubmits = new AtomicInteger();
        final ThreadPool spyPool = spy(threadPool);
        final java.util.concurrent.ExecutorService realGeneric = threadPool.generic();
        final java.util.concurrent.ExecutorService spyGeneric = spy(realGeneric);
        doAnswer(inv -> {
            genericImmediateSubmits.incrementAndGet();
            realGeneric.execute(inv.getArgument(0));
            return null;
        }).when(spyGeneric).execute(any(Runnable.class));
        when(spyPool.generic()).thenReturn(spyGeneric);
        doAnswer(inv -> {
            scheduledPool.set(inv.getArgument(2));
            return inv.callRealMethod();
        }).when(spyPool).schedule(any(), any(), any());
        final CapturingTransport poolCheckCap = new CapturingTransport();
        final DiscoveryNode poolCheckCoord = new DiscoveryNode("coord-pool-check", buildNewFakeTransportAddress(), Version.CURRENT);
        final TransportService poolCheckTs = poolCheckCap.createTransportService(
            Settings.EMPTY,
            threadPool,
            TransportService.NOOP_TRANSPORT_INTERCEPTOR,
            addr -> poolCheckCoord,
            null,
            Set.of(),
            NoopTracer.INSTANCE
        );
        poolCheckTs.start();
        poolCheckTs.acceptIncomingRequests();
        final TransportService spyPoolCheckTs = spy(poolCheckTs);
        when(spyPoolCheckTs.getThreadPool()).thenReturn(spyPool);
        try (
            WarmEligibilityService poolCheckSvc = new WarmEligibilityService(
                spyPoolCheckTs,
                clusterService,
                settings,
                NoopMetricsRegistry.INSTANCE,
                null,
                clockNanos::get
            )
        ) {
            poolCheckSvc.start();
            state = singleNodePrimaryState("pool-check", 6, "remote-p1");
            final ShardId s0 = state.routingTable().index("pool-check").shard(0).shardId();
            final ShardId s1 = state.routingTable().index("pool-check").shard(1).shardId();
            resolve(poolCheckSvc, List.of(s0), state);
            assertEquals("Immediate idle flush must execute on GENERIC", 1, genericImmediateSubmits.get());
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1));
            resolve(poolCheckSvc, List.of(s1), state);
            assertEquals("Coalesced batch must schedule on GENERIC", ThreadPool.Names.GENERIC, scheduledPool.get());
            assertBusy(() -> assertTrue(poolCheckCap.capturedRequests().length >= 1));
            poolCheckCap.getCapturedRequestsAndClear();
        } finally {
            poolCheckTs.close();
        }

        // 2. Lock-free per-node failure backoff: 3 consecutive failures open backoff, suppressing other shards
        // on that node until window expires; then one recovery probe succeeds and clears backoff.
        state = singleNodePrimaryState("backoff-idx", 6, "flaky-node");
        final List<ShardId> bShards = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            bShards.add(state.routingTable().index("backoff-idx").shard(i).shardId());
        }
        for (int i = 0; i < 3; i++) {
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            resolve(service, List.of(bShards.get(i)), state);
            final CapturedRequest[] reqs = transport.getCapturedRequestsAndClear();
            assertEquals(1, reqs.length);
            fail(reqs[0], new TransportException("node-stalled-" + i));
        }
        // Shard 4 on the same node is suppressed while backed off (ttl=1s backoff).
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
        resolve(service, List.of(bShards.get(4)), state);
        assertEquals("Backed-off node must suppress new RPCs", 0, transport.capturedRequests().length);
        assertEquals(0, service.asyncRefreshInFlightCount());

        // Advance past 1s backoff: shard 4 sends ONE recovery probe; shard 5 stays suppressed past 1s TTL while
        // the 5s probe RPC is still unanswered (true single-probe recovery against black-holed nodes).
        clockNanos.addAndGet(TimeUnit.SECONDS.toNanos(1));
        resolve(service, List.of(bShards.get(4)), state);
        final CapturedRequest[] probeReqs = transport.getCapturedRequestsAndClear();
        assertEquals("Expired backoff must allow one recovery probe", 1, probeReqs.length);
        clockNanos.addAndGet(TimeUnit.SECONDS.toNanos(2));
        resolve(service, List.of(bShards.get(5)), state);
        assertEquals("Concurrent shard must stay suppressed across full 5s probe lease", 0, transport.capturedRequests().length);

        // Probe succeeds past TTL (elapsed 2s > 1s TTL): does NOT clear backoff and stores short cooldown.
        respond(probeReqs[0], Map.of(bShards.get(4), allAllocationIds(bShards.get(4))));
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
        resolve(service, List.of(bShards.get(5)), state);
        assertEquals("Past-TTL response must not clear node backoff", 0, transport.capturedRequests().length);

        // Advance past full probe lease (remaining ~3.1s): new timely probe succeeds and closes backoff immediately.
        clockNanos.addAndGet(TimeUnit.SECONDS.toNanos(4));
        resolve(service, List.of(bShards.get(4)), state);
        final CapturedRequest[] timelyProbe = transport.getCapturedRequestsAndClear();
        assertEquals(1, timelyProbe.length);
        respond(timelyProbe[0], Map.of(bShards.get(4), allAllocationIds(bShards.get(4))));
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
        resolve(service, List.of(bShards.get(5)), state);
        final CapturedRequest[] recoveredReqs = transport.getCapturedRequestsAndClear();
        assertEquals("Timely successful probe must close backoff immediately", 1, recoveredReqs.length);
        respond(recoveredReqs[0], Map.of(bShards.get(5), allAllocationIds(bShards.get(5))));
        assertEquals(0, service.asyncRefreshInFlightCount());
    }

    public void testSmallTtlBackoffSingleCopySkipMultiNodeFanOutAndNodeRestart() {
        // 1. Small TTL (< 5ms, no coalescing) still engages per-node failure backoff after 3 failures.
        setEligibleCacheTtl(TimeValue.timeValueMillis(4));
        state = singleNodePrimaryState("small-ttl", 5, "tiny-ttl-node");
        final List<ShardId> tinyShards = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            tinyShards.add(state.routingTable().index("small-ttl").shard(i).shardId());
        }
        for (int i = 0; i < 3; i++) {
            resolve(service, List.of(tinyShards.get(i)), state);
            final CapturedRequest[] reqs = transport.getCapturedRequestsAndClear();
            assertEquals(1, reqs.length);
            fail(reqs[0], new TransportException("small-ttl-fail-" + i));
        }
        resolve(service, List.of(tinyShards.get(4)), state);
        assertEquals("Small positive TTL (< 5ms) must still engage per-node backoff", 0, transport.capturedRequests().length);
        setEligibleCacheTtl(TimeValue.timeValueSeconds(1));

        // 2. Single-copy shard (replicas == 0) skips eligibility RPC completely.
        final DiscoveryNode soleNode = new DiscoveryNode("sole-p1", buildNewFakeTransportAddress(), Version.CURRENT);
        final IndexMetadata noRepMeta = IndexMetadata.builder("zero-rep")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            )
            .build();
        final ShardId soleShard = new ShardId(noRepMeta.getIndex(), 0);
        state = ClusterState.builder(ClusterState.EMPTY_STATE)
            .nodes(DiscoveryNodes.builder().add(soleNode))
            .metadata(Metadata.builder().put(noRepMeta, false))
            .routingTable(
                RoutingTable.builder()
                    .add(
                        new IndexRoutingTable.Builder(noRepMeta.getIndex()).addIndexShard(
                            new IndexShardRoutingTable.Builder(soleShard).addShard(
                                TestShardRouting.newShardRouting(soleShard, soleNode.getId(), true, ShardRoutingState.STARTED)
                            ).build()
                        ).build()
                    )
                    .build()
            )
            .build();
        assertEquals(Collections.emptyMap(), resolve(service, List.of(soleShard), state));
        assertEquals("Single-copy shard must not send eligibility RPC", 0, transport.capturedRequests().length);

        // 3. Multi-node fan-out + node restart (same nodeId, new ephemeralId) isolates backoff and closes old batcher.
        final DiscoveryNode nodeA = new DiscoveryNode(
            "node-a",
            "node-a",
            "eph-1",
            "localhost",
            "127.0.0.1",
            buildNewFakeTransportAddress(),
            Collections.emptyMap(),
            Collections.emptySet(),
            Version.CURRENT
        );
        final DiscoveryNode nodeB = new DiscoveryNode(
            "node-b",
            "node-b",
            "eph-b",
            "localhost",
            "127.0.0.1",
            buildNewFakeTransportAddress(),
            Collections.emptyMap(),
            Collections.emptySet(),
            Version.CURRENT
        );
        final IndexMetadata multiMeta = IndexMetadata.builder("multi-node")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 2)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
            )
            .build();
        final ShardId sh0 = new ShardId(multiMeta.getIndex(), 0);
        final ShardId sh1 = new ShardId(multiMeta.getIndex(), 1);
        state = ClusterState.builder(ClusterState.EMPTY_STATE)
            .nodes(DiscoveryNodes.builder().add(nodeA).add(nodeB))
            .metadata(Metadata.builder().put(multiMeta, false))
            .routingTable(
                RoutingTable.builder()
                    .add(
                        new IndexRoutingTable.Builder(multiMeta.getIndex()).addIndexShard(
                            new IndexShardRoutingTable.Builder(sh0).addShard(
                                TestShardRouting.newShardRouting(sh0, nodeA.getId(), true, ShardRoutingState.STARTED)
                            ).addShard(TestShardRouting.newShardRouting(sh0, nodeB.getId(), false, ShardRoutingState.STARTED)).build()
                        )
                            .addIndexShard(
                                new IndexShardRoutingTable.Builder(sh1).addShard(
                                    TestShardRouting.newShardRouting(sh1, nodeB.getId(), true, ShardRoutingState.STARTED)
                                ).addShard(TestShardRouting.newShardRouting(sh1, nodeA.getId(), false, ShardRoutingState.STARTED)).build()
                            )
                            .build()
                    )
                    .build()
            )
            .build();
        resolve(service, List.of(sh0, sh1), state);
        final CapturedRequest[] multiReqs = transport.getCapturedRequestsAndClear();
        assertEquals("Two primary nodes must produce two separate RPCs", 2, multiReqs.length);

        // Node A restarts with a new ephemeralId while its old RPC is still in flight.
        final ClusterState beforeRestart = state;
        final DiscoveryNode nodeARestarted = new DiscoveryNode(
            "node-a",
            "node-a",
            "eph-2",
            "localhost",
            "127.0.0.1",
            buildNewFakeTransportAddress(),
            Collections.emptyMap(),
            Collections.emptySet(),
            Version.CURRENT
        );
        state = ClusterState.builder(state).nodes(DiscoveryNodes.builder(state.nodes()).remove(nodeA.getId()).add(nodeARestarted)).build();
        service.clusterChanged(new ClusterChangedEvent("node-a-restarted", state, beforeRestart));
        // Next search for sh0 immediately dispatches to restarted incarnation without waiting for old RPC.
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
        resolve(service, List.of(sh0), state);
        final CapturedRequest[] restartedReqs = transport.getCapturedRequestsAndClear();
        assertEquals(1, restartedReqs.length);
        // Late failures from old incarnation must not poison restarted incarnation's batcher.
        for (CapturedRequest oldReq : multiReqs) {
            fail(oldReq, new TransportException("old-incarnation-fail"));
        }
        respond(restartedReqs[0], Map.of(sh0, allAllocationIds(sh0)));
        assertEquals(Map.of(sh0, allAllocationIds(sh0)), resolve(service, List.of(sh0), state));
        assertEquals(0, service.asyncRefreshInFlightCount());
    }

    public void testSendExceptionReleasesInFlightTokens() {
        final CapturingTransport throwingCapture = new CapturingTransport();
        final TransportService throwingTransport = new TransportService(
            Settings.EMPTY,
            throwingCapture,
            threadPool,
            new TransportInterceptor() {
                @Override
                public AsyncSender interceptSender(AsyncSender sender) {
                    return new AsyncSender() {
                        @Override
                        public <T extends TransportResponse> void sendRequest(
                            Transport.Connection connection,
                            String action,
                            TransportRequest request,
                            TransportRequestOptions options,
                            TransportResponseHandler<T> handler
                        ) {
                            throw new RuntimeException("boom");
                        }
                    };
                }
            },
            x -> state.nodes().getLocalNode(),
            null,
            Collections.emptySet(),
            NoopTracer.INSTANCE
        );
        throwingTransport.start();
        throwingTransport.acceptIncomingRequests();
        try (
            WarmEligibilityService throwingService = newInlineImmediateService(
                throwingTransport,
                clusterService,
                settings,
                NoopMetricsRegistry.INSTANCE,
                null,
                clockNanos::get
            )
        ) {
            throwingService.start();
            assertEquals(Collections.emptyMap(), resolve(throwingService, List.of(shardId), state));
            assertEquals("In-flight token must be released when sendRequest throws", 0, throwingService.asyncRefreshInFlightCount());
        } finally {
            throwingTransport.close();
        }
    }

    public void testDirectLocalLookupFixedTtlAndInFlightCap() throws Exception {
        // 1. Direct localEligibleLookup resolves local primaries with zero transport requests and honors ttl=0 kill switch.
        final DiscoveryNode localNode = transportService.getLocalNode();
        final DiscoveryNode remoteNode = new DiscoveryNode("remote-r1", buildNewFakeTransportAddress(), Version.CURRENT);
        final IndexMetadata localMeta = IndexMetadata.builder("direct-local")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
            )
            .build();
        final ShardId localSid = new ShardId(localMeta.getIndex(), 0);
        final ShardRouting localP = TestShardRouting.newShardRouting(localSid, localNode.getId(), true, ShardRoutingState.STARTED);
        final ShardRouting remoteR = TestShardRouting.newShardRouting(localSid, remoteNode.getId(), false, ShardRoutingState.STARTED);
        final ClusterState localState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .nodes(DiscoveryNodes.builder().localNodeId(localNode.getId()).add(localNode).add(remoteNode))
            .metadata(Metadata.builder().put(localMeta, false))
            .routingTable(
                RoutingTable.builder()
                    .add(
                        new IndexRoutingTable.Builder(localMeta.getIndex()).addIndexShard(
                            new IndexShardRoutingTable.Builder(localSid).addShard(localP).addShard(remoteR).build()
                        ).build()
                    )
                    .build()
            )
            .build();
        final Set<String> bothCopies = Set.of(localP.allocationId().getId(), remoteR.allocationId().getId());
        final AtomicInteger localCalls = new AtomicInteger();
        try (
            WarmEligibilityService directService = new WarmEligibilityService(
                transportService,
                clusterService,
                settings,
                NoopMetricsRegistry.INSTANCE,
                sid -> {
                    localCalls.incrementAndGet();
                    return bothCopies;
                },
                clockNanos::get
            )
        ) {
            directService.start();
            assertEquals(Map.of(localSid, bothCopies), resolve(directService, List.of(localSid), localState));
            assertEquals(1, localCalls.get());
            assertEquals(0, transport.capturedRequests().length);
            assertEquals(0, directService.cachedEntryCount());

            setEligibleCacheTtl(TimeValue.ZERO);
            assertEquals(Collections.emptyMap(), resolve(directService, List.of(localSid), localState));
            assertEquals("ttl=0 kill switch must bypass local lookup too", 1, localCalls.get());
            setEligibleCacheTtl(TimeValue.timeValueSeconds(1));
        }

        // 2. Primary-only cached entries honor exact configured TTL (no hidden adaptive multiplier) and RPC counter increments.
        state = ClusterStateCreationUtils.state("index", false, ShardRoutingState.STARTED, ShardRoutingState.STARTED);
        shardId = state.routingTable().index("index").shard(0).shardId();
        final Set<String> primaryOnly = Set.of(primaryAllocationId(shardId));
        final AtomicInteger rpcsSentCount = new AtomicInteger();
        final Counter sentCounter = mock(Counter.class);
        doAnswer(inv -> {
            rpcsSentCount.incrementAndGet();
            return null;
        }).when(sentCounter).add(anyDouble());
        final MetricsRegistry countingMetrics = mock(MetricsRegistry.class);
        when(countingMetrics.createCounter(anyString(), anyString(), anyString())).thenAnswer(inv -> {
            final String name = inv.getArgument(0);
            return "warm.replica_reads.eligibility_rpc.count".equals(name) ? sentCounter : mock(Counter.class);
        });
        try (
            WarmEligibilityService countedSvc = newInlineImmediateService(
                transportService,
                clusterService,
                settings,
                countingMetrics,
                null,
                clockNanos::get
            )
        ) {
            countedSvc.start();
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            assertEquals(Collections.emptyMap(), resolve(countedSvc, List.of(shardId), state));
            assertEquals(1, rpcsSentCount.get());
            respond(transport.getCapturedRequestsAndClear()[0], Map.of(shardId, primaryOnly));

            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(900));
            assertEquals(Map.of(shardId, primaryOnly), resolve(countedSvc, List.of(shardId), state));
            assertEquals(0, transport.capturedRequests().length);

            // Past 1s TTL -> immediately expires and refetches without hidden backoff.
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(200));
            assertEquals(Collections.emptyMap(), resolve(countedSvc, List.of(shardId), state));
            assertEquals(2, rpcsSentCount.get());
            respond(transport.getCapturedRequestsAndClear()[0], Map.of(shardId, primaryOnly));

            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1100));
            assertEquals(
                "Second primary-only entry must still expire at exact 1s TTL",
                Collections.emptyMap(),
                resolve(countedSvc, List.of(shardId), state)
            );
            assertEquals(3, rpcsSentCount.get());
            respond(transport.getCapturedRequestsAndClear()[0], Map.of(shardId, primaryOnly));
        }

        // 3. Per-node in-flight RPC cap (4): 5th concurrent RPC to a stalled node is suppressed until one finishes.
        state = singleNodePrimaryState("inflight-cap", 6, "stalled-primary");
        final List<ShardId> capShards = new ArrayList<>(6);
        for (int i = 0; i < 6; i++) {
            capShards.add(state.routingTable().index("inflight-cap").shard(i).shardId());
        }
        final List<CapturedRequest> inFlightReqs = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            resolve(service, List.of(capShards.get(i)), state);
            final CapturedRequest[] r = transport.getCapturedRequestsAndClear();
            assertEquals(1, r.length);
            inFlightReqs.add(r[0]);
        }
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
        resolve(service, List.of(capShards.get(4)), state);
        assertEquals("5th concurrent RPC to same node must be suppressed by in-flight cap", 0, transport.capturedRequests().length);
        respond(inFlightReqs.remove(0), Map.of(capShards.get(0), allAllocationIds(capShards.get(0))));
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
        resolve(service, List.of(capShards.get(4)), state);
        final CapturedRequest[] fifthReq = transport.getCapturedRequestsAndClear();
        assertEquals("Completing one RPC must free an in-flight slot immediately", 1, fifthReq.length);
        inFlightReqs.add(fifthReq[0]);
        for (CapturedRequest pendingReq : inFlightReqs) {
            respond(pendingReq, Collections.emptyMap());
        }
        assertEquals(0, service.asyncRefreshInFlightCount());

        // 4. Superseded pre-relocation response (older sendStartNanos, same term/settings, different allocId)
        // must never overwrite or erase a newer relocated primary's cached entry.
        state = ClusterStateCreationUtils.state("reloc-race", false, ShardRoutingState.STARTED, ShardRoutingState.STARTED);
        final ShardId relocSid = state.routingTable().index("reloc-race").shard(0).shardId();
        final ClusterState preRelocState = state;
        final ShardRouting oldP = preRelocState.routingTable().index("reloc-race").shard(0).primaryShard();
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
        resolve(service, List.of(relocSid), preRelocState);
        final CapturedRequest preRelocReq = transport.getCapturedRequestsAndClear()[0];

        // Relocate primary (new allocationId, same primaryTerm and settingsVersion) and publish newer entry.
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
        final ShardRouting newP = TestShardRouting.newShardRouting(relocSid, oldP.currentNodeId(), true, ShardRoutingState.STARTED);
        final IndexShardRoutingTable.Builder relocTable = new IndexShardRoutingTable.Builder(relocSid).addShard(newP);
        for (ShardRouting rep : preRelocState.routingTable().index("reloc-race").shard(0).replicaShards()) {
            relocTable.addShard(rep);
        }
        final ClusterState postRelocState = ClusterState.builder(preRelocState)
            .routingTable(
                RoutingTable.builder(preRelocState.routingTable())
                    .add(new IndexRoutingTable.Builder(relocSid.getIndex()).addIndexShard(relocTable.build()).build())
                    .build()
            )
            .build();
        state = postRelocState;
        resolve(service, List.of(relocSid), postRelocState);
        final CapturedRequest postRelocReq = transport.getCapturedRequestsAndClear()[0];
        final Set<String> postRelocEligible = Set.of(newP.allocationId().getId());
        respond(postRelocReq, Map.of(relocSid, postRelocEligible));

        // Simulate paused pre-relocation response seeing preRelocState on initial read, then postRelocState on post-check.
        when(clusterService.state()).thenReturn(preRelocState, postRelocState);
        respond(preRelocReq, Map.of(relocSid, Set.of(oldP.allocationId().getId())));
        when(clusterService.state()).thenAnswer(inv -> state);
        assertEquals(
            "Superseded pre-relocation response must not erase newer relocated primary entry",
            Map.of(relocSid, postRelocEligible),
            resolve(service, List.of(relocSid), postRelocState)
        );

        // 5. Throwing localEligibleLookup degrades gracefully to PRIMARY_FIRST without failing the search.
        try (
            WarmEligibilityService throwingLocalSvc = new WarmEligibilityService(
                transportService,
                clusterService,
                settings,
                NoopMetricsRegistry.INSTANCE,
                sid -> {
                    throw new IllegalStateException("injected-local-failure");
                },
                clockNanos::get
            )
        ) {
            throwingLocalSvc.start();
            assertEquals(
                "Throwing local lookup must degrade to empty map",
                Collections.emptyMap(),
                resolve(throwingLocalSvc, List.of(localSid), localState)
            );
        }

        // 6. Disconnected-node multi-batch dispatch (> 64*4 shards) stops immediately once failure threshold (3) opens backoff.
        state = singleNodePrimaryState("disconnect-stop", 320, "disconnected-primary");
        final List<ShardId> disconnectShards = new ArrayList<>(320);
        for (int i = 0; i < 320; i++) {
            disconnectShards.add(state.routingTable().index("disconnect-stop").shard(i).shardId());
        }
        final AtomicInteger inlineFailCalls = new AtomicInteger();
        final CapturingTransport disconnectCap = new CapturingTransport();
        final TransportInterceptor disconnectInterceptor = new TransportInterceptor() {
            @Override
            public AsyncSender interceptSender(AsyncSender sender) {
                return new AsyncSender() {
                    @Override
                    public <T extends TransportResponse> void sendRequest(
                        Transport.Connection connection,
                        String action,
                        TransportRequest request,
                        TransportRequestOptions options,
                        TransportResponseHandler<T> handler
                    ) {
                        if (SegmentReplicationSourceService.Actions.GET_ELIGIBLE_COPIES.equals(action)) {
                            inlineFailCalls.incrementAndGet();
                            handler.handleException(new TransportException("node-disconnected"));
                            return;
                        }
                        sender.sendRequest(connection, action, request, options, handler);
                    }
                };
            }
        };
        final DiscoveryNode disconnectCoord = new DiscoveryNode("coord-disconnect", buildNewFakeTransportAddress(), Version.CURRENT);
        final TransportService inlineFailingTs = disconnectCap.createTransportService(
            Settings.EMPTY,
            threadPool,
            disconnectInterceptor,
            addr -> disconnectCoord,
            null,
            Set.of(),
            NoopTracer.INSTANCE
        );
        inlineFailingTs.start();
        inlineFailingTs.acceptIncomingRequests();
        try (
            WarmEligibilityService disconnectSvc = newInlineImmediateService(
                inlineFailingTs,
                clusterService,
                settings,
                NoopMetricsRegistry.INSTANCE,
                null,
                clockNanos::get
            )
        ) {
            disconnectSvc.start();
            resolve(disconnectSvc, disconnectShards, state);
            assertEquals("Multi-batch dispatch must stop once inline failures open node backoff at threshold 3", 3, inlineFailCalls.get());
            assertEquals(
                "Unsent batches must release their single-flight tokens when backoff stops dispatch",
                0,
                disconnectSvc.asyncRefreshInFlightCount()
            );
        } finally {
            inlineFailingTs.close();
        }
    }

    public void testKillSwitchCycleRejectsPreDisableInFlightQueuedAndCachedState() {
        final ClusterSettings realClusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        final WarmReplicaReadSettings realSettings = new WarmReplicaReadSettings(Settings.EMPTY, realClusterSettings);
        final List<AbstractRunnable> scheduledBatches = new ArrayList<>();
        final AtomicInteger cancelledTimers = new AtomicInteger();
        try (
            WarmEligibilityService fencedService = new WarmEligibilityService(
                transportService,
                clusterService,
                realSettings,
                NoopMetricsRegistry.INSTANCE,
                null,
                clockNanos::get
            ) {
                @Override
                void executeEligibilityBatch(AbstractRunnable task) {
                    task.run();
                }

                @Override
                Scheduler.ScheduledCancellable scheduleEligibilityBatch(AbstractRunnable task, long delayNanos) {
                    scheduledBatches.add(task);
                    return new Scheduler.ScheduledCancellable() {
                        private boolean cancelled;

                        @Override
                        public boolean cancel() {
                            if (cancelled == false) {
                                cancelled = true;
                                cancelledTimers.incrementAndGet();
                                return true;
                            }
                            return false;
                        }

                        @Override
                        public boolean isCancelled() {
                            return cancelled;
                        }

                        @Override
                        public long getDelay(TimeUnit unit) {
                            return 0L;
                        }

                        @Override
                        public int compareTo(Delayed o) {
                            return 0;
                        }
                    };
                }
            }
        ) {
            fencedService.start();
            state = singleNodePrimaryState("kill-switch-cycle", 4, "primary-ks");
            final ShardId s0 = state.routingTable().index("kill-switch-cycle").shard(0).shardId();
            final ShardId s1 = state.routingTable().index("kill-switch-cycle").shard(1).shardId();
            final ShardId s2 = state.routingTable().index("kill-switch-cycle").shard(2).shardId();
            final Set<String> allS0 = allAllocationIds(s0);
            final Set<String> primaryOnlyS0 = Set.of(primaryAllocationId(s0));

            // Warm s2 in gen=0, hold an in-flight RPC on s0, queue s1 behind a coalesced timer,
            // and capture a positive-TTL RefreshBatch before disable.
            resolve(fencedService, List.of(s2), state);
            respondAllShardsInRequest(transport.getCapturedRequestsAndClear()[0]);
            assertEquals(Map.of(s2, allAllocationIds(s2)), resolve(fencedService, List.of(s2), state));
            final WarmEligibilityService.RefreshBatch pausedPositiveBatch = fencedService.newRefreshBatch();

            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            resolve(fencedService, List.of(s0), state);
            final CapturedRequest preDisableReq = transport.getCapturedRequestsAndClear()[0];
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1));
            resolve(fencedService, List.of(s1), state);
            assertEquals("s1 must be queued behind coalesced timer", 1, scheduledBatches.size());

            // 1. Cycle TTL 1s -> 0s -> 1s with ZERO clusterChanged events during 0s:
            // generation fencing alone must invalidate cached s2 (even via pausedPositiveBatch), queued s1, and held RPC s0.
            realClusterSettings.applySettings(
                Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "0s").build()
            );
            assertFalse(fencedService.isEnabled());
            assertNull(
                "Paused positive RefreshBatch must see live TTL=0 kill switch",
                fencedService.resolveEligible(
                    state.routingTable().shardRoutingTable(s2),
                    state.metadata().index(s2.getIndex()),
                    state,
                    pausedPositiveBatch
                )
            );
            final WarmEligibilityService.RefreshBatch staleZeroBatch = fencedService.newRefreshBatch();
            realClusterSettings.applySettings(
                Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "1s").build()
            );
            assertTrue(fencedService.isEnabled());
            assertNull(
                "Paused positive RefreshBatch must NOT read pre-disable cached s2 after 1s->0s->1s",
                fencedService.resolveEligible(
                    state.routingTable().shardRoutingTable(s2),
                    state.metadata().index(s2.getIndex()),
                    state,
                    pausedPositiveBatch
                )
            );

            // Running the stale pre-disable timer must drop s1 and dispatch zero RPCs.
            scheduledBatches.remove(0).run();
            assertEquals(0, transport.capturedRequests().length);

            // clusterChanged at ttl > 0 prunes leftover old-generation cache entries (s2) and tokens.
            final ClusterState reenabledMetaState = ClusterState.builder(state)
                .metadata(
                    Metadata.builder(state.metadata())
                        .persistentSettings(
                            Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "1s").build()
                        )
                )
                .build();
            fencedService.clusterChanged(new ClusterChangedEvent("prune-old-gen", reenabledMetaState, state));
            assertEquals("clusterChanged at ttl>0 must prune old-gen cached s2", 0, fencedService.cachedEntryCount());
            assertEquals("clusterChanged at ttl>0 must prune old-gen tokens", 0, fencedService.asyncRefreshInFlightCount());

            // Pre-disable cached s2 must be treated as a miss after 1s -> 0s -> 1s.
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            assertEquals(Collections.emptyMap(), resolve(fencedService, List.of(s2), state));
            respondAllShardsInRequest(transport.getCapturedRequestsAndClear()[0]);

            // New search on s0 must NOT join the pre-disable token; it must issue a fresh RPC.
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            assertEquals(Collections.emptyMap(), resolve(fencedService, List.of(s0), state));
            final CapturedRequest[] postReenableReqs = transport.getCapturedRequestsAndClear();
            assertEquals("Post-re-enable search must dispatch a fresh RPC instead of joining old token", 1, postReenableReqs.length);

            // Pre-disable response returns after re-enable: MUST be rejected and must not populate s0.
            respond(preDisableReq, Map.of(s0, allS0));
            assertEquals(
                "Pre-disable response must not populate cache after 1s->0s->1s",
                Collections.emptyMap(),
                resolve(fencedService, List.of(s0), state)
            );

            // Fresh post-re-enable response populates cache normally.
            respond(postReenableReqs[0], Map.of(s0, primaryOnlyS0));
            assertEquals(Map.of(s0, primaryOnlyS0), resolve(fencedService, List.of(s0), state));

            // RefreshBatch captured during disable reads live TTL/generation after re-enable without corrupting state.
            assertEquals(
                primaryOnlyS0,
                fencedService.resolveEligible(
                    state.routingTable().shardRoutingTable(s0),
                    state.metadata().index(s0.getIndex()),
                    state,
                    staleZeroBatch
                )
            );
            fencedService.triggerRefreshBatch(staleZeroBatch);
            assertEquals(0, transport.capturedRequests().length);
            assertEquals(Map.of(s0, primaryOnlyS0), resolve(fencedService, List.of(s0), state));

            // 2. clusterChanged at TTL=0 cancels queued timers, clears cache, and prunes old-gen tokens.
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1));
            resolve(fencedService, List.of(s1), state);
            assertEquals(1, scheduledBatches.size());
            realClusterSettings.applySettings(
                Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "0s").build()
            );
            final ClusterState disabledState = ClusterState.builder(state)
                .metadata(
                    Metadata.builder(state.metadata())
                        .persistentSettings(
                            Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "0s").build()
                        )
                )
                .build();
            fencedService.clusterChanged(new ClusterChangedEvent("disable", disabledState, state));
            assertEquals(0, fencedService.cachedEntryCount());
            assertEquals(0, fencedService.asyncRefreshInFlightCount());
            assertEquals("clusterChanged at TTL=0 must cancel queued timer", 1, cancelledTimers.get());
        }

        // 3. Disabling TTL between chunk sends inside dispatchAsyncBatches aborts remaining chunks and releases tokens.
        final ClusterSettings midChunkCs = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        final WarmReplicaReadSettings midChunkSettings = new WarmReplicaReadSettings(Settings.EMPTY, midChunkCs);
        final AtomicInteger chunksSent = new AtomicInteger();
        final CapturingTransport midChunkCap = new CapturingTransport();
        final TransportInterceptor midChunkInterceptor = new TransportInterceptor() {
            @Override
            public AsyncSender interceptSender(AsyncSender sender) {
                return new AsyncSender() {
                    @Override
                    public <T extends TransportResponse> void sendRequest(
                        Transport.Connection connection,
                        String action,
                        TransportRequest request,
                        TransportRequestOptions options,
                        TransportResponseHandler<T> handler
                    ) {
                        if (SegmentReplicationSourceService.Actions.GET_ELIGIBLE_COPIES.equals(action)) {
                            if (chunksSent.incrementAndGet() == 1) {
                                // Toggle TTL 1s -> 0s -> 1s right after the first 64-shard chunk sends.
                                midChunkCs.applySettings(
                                    Settings.builder()
                                        .put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "0s")
                                        .build()
                                );
                                midChunkCs.applySettings(
                                    Settings.builder()
                                        .put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "1s")
                                        .build()
                                );
                            }
                        }
                        sender.sendRequest(connection, action, request, options, handler);
                    }
                };
            }
        };
        final DiscoveryNode midChunkCoord = new DiscoveryNode("coord-midchunk", buildNewFakeTransportAddress(), Version.CURRENT);
        final TransportService midChunkTs = midChunkCap.createTransportService(
            Settings.EMPTY,
            threadPool,
            midChunkInterceptor,
            addr -> midChunkCoord,
            null,
            Set.of(),
            NoopTracer.INSTANCE
        );
        midChunkTs.start();
        midChunkTs.acceptIncomingRequests();
        try (
            WarmEligibilityService midChunkSvc = newInlineImmediateService(
                midChunkTs,
                clusterService,
                midChunkSettings,
                NoopMetricsRegistry.INSTANCE,
                null,
                clockNanos::get
            )
        ) {
            midChunkSvc.start();
            state = singleNodePrimaryState("mid-chunk-toggle", 192, "primary-midchunk");
            final List<ShardId> midShards = new ArrayList<>(192);
            for (int i = 0; i < 192; i++) {
                midShards.add(state.routingTable().index("mid-chunk-toggle").shard(i).shardId());
            }
            resolve(midChunkSvc, midShards, state);
            assertEquals("Remaining chunks must stop immediately once TTL cycles mid-dispatch", 1, chunksSent.get());
            assertEquals(
                "Unsent chunks (128 shards) must release their tokens immediately",
                WarmEligibilityService.MAX_ASYNC_COALESCE_BATCH_SIZE,
                midChunkSvc.asyncRefreshInFlightCount()
            );
            final CapturedRequest[] midReqs = midChunkCap.getCapturedRequestsAndClear();
            assertEquals(1, midReqs.length);
            midChunkCap.handleResponse(midReqs[0].requestId, new GetEligibleCopiesResponse(Collections.emptyMap()));
            assertEquals(0, midChunkSvc.asyncRefreshInFlightCount());
        } finally {
            midChunkTs.close();
        }
    }

    public void testWideSearchBeyondCapDeterministicFifoDeferralAndPruning() {
        final int cap = WarmEligibilityService.MAX_ASYNC_COALESCE_BATCH_SIZE * WarmEligibilityService.MAX_IN_FLIGHT_RPCS_PER_NODE;

        // 1. 333 cold shards on one primary node repeated at 0.9s (refresh-ahead band): all 333 covered in 2 waves.
        final int denseCount = 333;
        state = singleNodePrimaryState("dense-333", denseCount, "primary-333");
        final List<ShardId> denseShards = new ArrayList<>(denseCount);
        for (int i = 0; i < denseCount; i++) {
            denseShards.add(state.routingTable().index("dense-333").shard(i).shardId());
        }
        final Set<ShardId> seen333 = new HashSet<>();
        for (int wave = 0; wave < 2; wave++) {
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(900));
            resolve(service, denseShards, state);
            final CapturedRequest[] reqs = transport.getCapturedRequestsAndClear();
            assertTrue("Must never exceed 4 RPCs per wave", reqs.length <= WarmEligibilityService.MAX_IN_FLIGHT_RPCS_PER_NODE);
            for (CapturedRequest req : reqs) {
                seen333.addAll(((GetEligibleCopiesRequest) req.request).getShardIds());
                respondAllShardsInRequest(req);
            }
            assertEquals(0, service.asyncRefreshInFlightCount());
            assertEquals(0, service.totalInFlightRpcs());
        }
        assertEquals("All 333 shards must be refreshed within ceil(333/256)=2 waves", denseCount, seen333.size());
        assertEquals(
            "333 - 256 = 77 remaining refresh-ahead shards deferred for wave 3",
            denseCount - cap,
            service.deferredOverflowCount()
        );

        // 2. 900 cold shards repeated at 1.5s (> TTL): all 900 covered in exactly ceil(900/256) = 4 waves.
        final int wideCount = 900;
        state = singleNodePrimaryState("wide-900", wideCount, "primary-900");
        final List<ShardId> wideShards = new ArrayList<>(wideCount);
        for (int i = 0; i < wideCount; i++) {
            wideShards.add(state.routingTable().index("wide-900").shard(i).shardId());
        }
        final Set<ShardId> seen900 = new HashSet<>();
        for (int wave = 0; wave < 4; wave++) {
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1500));
            resolve(service, wideShards, state);
            final CapturedRequest[] reqs = transport.getCapturedRequestsAndClear();
            assertEquals(WarmEligibilityService.MAX_IN_FLIGHT_RPCS_PER_NODE, reqs.length);
            for (CapturedRequest req : reqs) {
                seen900.addAll(((GetEligibleCopiesRequest) req.request).getShardIds());
                respondAllShardsInRequest(req);
            }
            assertEquals(0, service.asyncRefreshInFlightCount());
            assertEquals(0, service.totalInFlightRpcs());
        }
        assertEquals("All 900 shards must be covered in exactly 4 waves", wideCount, seen900.size());

        // 3. Alternating 1536 (A), 1536 (B), and 100 (C) cohorts with full cache eviction on every wave:
        // FIFO deferral memory guarantees 100% deterministic coverage in ceil(1536/256) = 6 waves with zero resonance.
        final int halfCohort = 768;
        final int cohortSize = halfCohort * 2; // 1536 = 6 * 256
        final DiscoveryNode altPrimary = new DiscoveryNode("primary-alt", buildNewFakeTransportAddress(), Version.CURRENT);
        final DiscoveryNode altReplica = new DiscoveryNode("replica-alt", buildNewFakeTransportAddress(), Version.CURRENT);
        final Metadata.Builder altMetaBuilder = Metadata.builder();
        final RoutingTable.Builder altRtBuilder = RoutingTable.builder();
        final List<ShardId> shardsA = new ArrayList<>(cohortSize);
        final List<ShardId> shardsB = new ArrayList<>(cohortSize);
        final List<ShardId> shardsC = new ArrayList<>(100);
        for (String idxName : List.of("alt-a-0", "alt-a-1", "alt-b-0", "alt-b-1", "alt-c")) {
            final int count = idxName.equals("alt-c") ? 100 : halfCohort;
            final IndexMetadata md = IndexMetadata.builder(idxName)
                .settings(
                    Settings.builder()
                        .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, count)
                        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
                )
                .build();
            altMetaBuilder.put(md, false);
            final IndexRoutingTable.Builder irt = new IndexRoutingTable.Builder(md.getIndex());
            final List<ShardId> targetList = idxName.startsWith("alt-a") ? shardsA : (idxName.startsWith("alt-b") ? shardsB : shardsC);
            for (int i = 0; i < count; i++) {
                final ShardId sid = new ShardId(md.getIndex(), i);
                targetList.add(sid);
                irt.addIndexShard(
                    new IndexShardRoutingTable.Builder(sid).addShard(
                        TestShardRouting.newShardRouting(sid, altPrimary.getId(), true, ShardRoutingState.STARTED)
                    ).addShard(TestShardRouting.newShardRouting(sid, altReplica.getId(), false, ShardRoutingState.STARTED)).build()
                );
            }
            altRtBuilder.add(irt.build());
        }
        state = ClusterState.builder(ClusterState.EMPTY_STATE)
            .nodes(
                DiscoveryNodes.builder()
                    .localNodeId(transportService.getLocalNode().getId())
                    .add(transportService.getLocalNode())
                    .add(altPrimary)
                    .add(altReplica)
            )
            .metadata(altMetaBuilder)
            .routingTable(altRtBuilder.build())
            .build();

        final Set<ShardId> seenA = new HashSet<>();
        final Set<ShardId> seenB = new HashSet<>();
        final int expectedWaves = cohortSize / cap; // 6
        for (int wave = 0; wave < expectedWaves; wave++) {
            for (List<ShardId> cohort : List.of(shardsA, shardsB, shardsC)) {
                // Advance past TTL and fire metadata churn so cache is fully evicted every wave.
                clockNanos.addAndGet(TimeUnit.SECONDS.toNanos(7));
                final ClusterState churnState = ClusterState.builder(state)
                    .metadata(
                        Metadata.builder(state.metadata())
                            .persistentSettings(
                                Settings.builder().put("cluster.routing.allocation.balance.shard", 0.45f + wave * 0.01f).build()
                            )
                    )
                    .build();
                service.clusterChanged(new ClusterChangedEvent("evict-" + wave, churnState, state));
                state = churnState;
                resolve(service, cohort, state);
                final CapturedRequest[] reqs = transport.getCapturedRequestsAndClear();
                assertTrue(reqs.length <= WarmEligibilityService.MAX_IN_FLIGHT_RPCS_PER_NODE);
                for (CapturedRequest req : reqs) {
                    for (ShardId sid : ((GetEligibleCopiesRequest) req.request).getShardIds()) {
                        if (sid.getIndexName().startsWith("alt-a")) {
                            seenA.add(sid);
                        } else if (sid.getIndexName().startsWith("alt-b")) {
                            seenB.add(sid);
                        }
                    }
                    respondAllShardsInRequest(req);
                }
            }
        }
        assertEquals("Alternating 1536-shard cohort A must reach 100% deterministically in 6 waves", cohortSize, seenA.size());
        assertEquals("Alternating 1536-shard cohort B must reach 100% deterministically in 6 waves", cohortSize, seenB.size());

        // 4. Deleting indices prunes their dead shard IDs from deferredOverflowShards on clusterChanged
        // so dead shards cannot permanently saturate the 4,096-entry hint set; TTL=0s also clears remaining hints.
        assertTrue(service.deferredOverflowCount() > 0);
        final ClusterState emptyIndicesState = ClusterState.builder(state)
            .metadata(Metadata.EMPTY_METADATA)
            .routingTable(RoutingTable.EMPTY_ROUTING_TABLE)
            .build();
        service.clusterChanged(new ClusterChangedEvent("delete-all", emptyIndicesState, state));
        assertEquals("Deleted shards must be pruned from deferredOverflowShards", 0, service.deferredOverflowCount());

        // 5. Saturated fairness beyond MAX_DEFERRED_OVERFLOW_SHARDS (5,000 shards = 5 x 1,000 on one node):
        // preserving oldest hints + rotating untracked excess guarantees 100% coverage with zero permanent starvation.
        final int satIndices = 5;
        final int satShardsPerIndex = 1000;
        final int satCount = satIndices * satShardsPerIndex;
        final DiscoveryNode satPrimary = new DiscoveryNode("primary-sat", buildNewFakeTransportAddress(), Version.CURRENT);
        final DiscoveryNode satReplica = new DiscoveryNode("replica-sat", buildNewFakeTransportAddress(), Version.CURRENT);
        final Metadata.Builder satMetaBuilder = Metadata.builder();
        final RoutingTable.Builder satRtBuilder = RoutingTable.builder();
        final List<ShardId> satShards = new ArrayList<>(satCount);
        for (int idx = 0; idx < satIndices; idx++) {
            final IndexMetadata md = IndexMetadata.builder("sat-idx-" + idx)
                .settings(
                    Settings.builder()
                        .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, satShardsPerIndex)
                        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
                )
                .build();
            satMetaBuilder.put(md, false);
            final IndexRoutingTable.Builder irt = new IndexRoutingTable.Builder(md.getIndex());
            for (int s = 0; s < satShardsPerIndex; s++) {
                final ShardId sid = new ShardId(md.getIndex(), s);
                satShards.add(sid);
                irt.addIndexShard(
                    new IndexShardRoutingTable.Builder(sid).addShard(
                        TestShardRouting.newShardRouting(sid, satPrimary.getId(), true, ShardRoutingState.STARTED)
                    ).addShard(TestShardRouting.newShardRouting(sid, satReplica.getId(), false, ShardRoutingState.STARTED)).build()
                );
            }
            satRtBuilder.add(irt.build());
        }
        final ClusterState satState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .nodes(
                DiscoveryNodes.builder()
                    .localNodeId(transportService.getLocalNode().getId())
                    .add(transportService.getLocalNode())
                    .add(satPrimary)
                    .add(satReplica)
            )
            .metadata(satMetaBuilder)
            .routingTable(satRtBuilder.build())
            .build();
        state = satState;
        final Set<ShardId> seen5000 = new HashSet<>(satCount);
        for (int wave = 0; wave < 150 && seen5000.size() < satCount; wave++) {
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1500));
            resolve(service, satShards, satState);
            final CapturedRequest[] reqs = transport.getCapturedRequestsAndClear();
            assertEquals(WarmEligibilityService.MAX_IN_FLIGHT_RPCS_PER_NODE, reqs.length);
            for (CapturedRequest req : reqs) {
                seen5000.addAll(((GetEligibleCopiesRequest) req.request).getShardIds());
                respondAllShardsInRequest(req);
            }
        }
        assertEquals("All 5,000 shards must be refreshed without permanent cycle starvation", satCount, seen5000.size());
        assertTrue("Deferred hint set must stay bounded at 4,096", service.deferredOverflowCount() <= 4096);
        setEligibleCacheTtl(TimeValue.ZERO);
        final ClusterState ksState = ClusterState.builder(satState)
            .metadata(
                Metadata.builder(satState.metadata())
                    .transientSettings(
                        Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "0s").build()
                    )
            )
            .build();
        service.clusterChanged(new ClusterChangedEvent("ks-clear", ksState, satState));
        assertEquals("TTL=0s kill switch must clear deferredOverflowShards", 0, service.deferredOverflowCount());
        setEligibleCacheTtl(TimeValue.timeValueSeconds(1));
    }

    public void testBackoffHealthProbeAndDeferredFairnessInvariants() {
        final ClusterSettings realCs = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        final WarmReplicaReadSettings realSettings = new WarmReplicaReadSettings(Settings.EMPTY, realCs);
        try (
            WarmEligibilityService svc = newInlineImmediateService(
                transportService,
                clusterService,
                realSettings,
                NoopMetricsRegistry.INSTANCE,
                null,
                clockNanos::get
            )
        ) {
            svc.start();
            state = singleNodePrimaryState("tla-health", 320, "node-h1");
            final List<ShardId> shards = new ArrayList<>(320);
            for (int i = 0; i < 320; i++) {
                shards.add(state.routingTable().index("tla-health").shard(i).shardId());
            }

            // 1. Bug 1: Failing old-gen RPCs after 1s -> 0s -> 1s must NOT poison new generation's backoff.
            final List<CapturedRequest> oldGenReqs = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
                resolve(svc, List.of(shards.get(i)), state);
                oldGenReqs.add(transport.getCapturedRequestsAndClear()[0]);
            }
            realCs.applySettings(
                Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "0s").build()
            );
            realCs.applySettings(
                Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "1s").build()
            );
            for (CapturedRequest oldReq : oldGenReqs) {
                fail(oldReq, new TransportException("old-gen-fail"));
            }
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            resolve(svc, List.of(shards.get(3)), state);
            final CapturedRequest[] postCycleReqs = transport.getCapturedRequestsAndClear();
            assertEquals("Old-gen failures must not open backoff in new generation", 1, postCycleReqs.length);
            respondAllShardsInRequest(postCycleReqs[0]);

            // 2. Bug 2 + Inv_SingleProbeInFlight:
            // - 3 failures open 1s backoff.
            // - While half-open probe is on wire even past 5.05s, no second probe may launch.
            // - Fast probe failure sets exponential 2s backoff (NOT stuck at 5.05s).
            // - Late (>TTL) probe response keeps backoff closed at +110ms but allows next probe after computed backoff.
            for (int i = 0; i < 3; i++) {
                clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
                resolve(svc, List.of(shards.get(10 + i)), state);
                fail(transport.getCapturedRequestsAndClear()[0], new TransportException("trip-" + i));
            }
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1050));
            resolve(svc, List.of(shards.get(13)), state);
            final CapturedRequest probe1 = transport.getCapturedRequestsAndClear()[0];

            // Even 6 seconds later (> 5.05s timeout), while probe1 is unanswered, a second probe is forbidden.
            clockNanos.addAndGet(TimeUnit.SECONDS.toNanos(6));
            resolve(svc, List.of(shards.get(14)), state);
            assertEquals(
                "Second concurrent probe must be blocked while first probe is still on wire",
                0,
                transport.capturedRequests().length
            );

            // Fast failure of probe1 (4th failure -> 2s backoff, not 5.05s).
            fail(probe1, new TransportException("probe1-fast-fail"));
            clockNanos.addAndGet(TimeUnit.SECONDS.toNanos(1));
            resolve(svc, List.of(shards.get(14)), state);
            assertEquals("Node must still be backed off at 1s (< 2s exponential backoff)", 0, transport.capturedRequests().length);
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1100));
            resolve(svc, List.of(shards.get(14)), state);
            final CapturedRequest[] probe2Arr = transport.getCapturedRequestsAndClear();
            assertEquals("Failed probe must re-open after 2s exponential backoff, not 5.05s", 1, probe2Arr.length);

            // Late response (> 1s TTL) to probe2 keeps backoff closed at +110ms and re-arms computed backoff (2s for 4 fails).
            clockNanos.addAndGet(TimeUnit.SECONDS.toNanos(2));
            respondAllShardsInRequest(probe2Arr[0]);
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            resolve(svc, List.of(shards.get(15)), state);
            assertEquals("Late probe response must not open floodgates immediately", 0, transport.capturedRequests().length);
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(2050));
            resolve(svc, List.of(shards.get(15)), state);
            final CapturedRequest[] probe3Arr = transport.getCapturedRequestsAndClear();
            assertEquals("Late probe response must release probe lock after computed backoff (not 5.05s)", 1, probe3Arr.length);

            // 3. Recovery epoch fence: pre-recovery failure after probe3 succeeds must not re-open backoff.
            respondAllShardsInRequest(probe3Arr[0]);
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            resolve(svc, List.of(shards.get(16)), state);
            final CapturedRequest preRecoveryReq = transport.getCapturedRequestsAndClear()[0];
            // Trigger 3 failures on shards 17..19 to enter backoff, then recover via probe4.
            for (int i = 0; i < 3; i++) {
                clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
                resolve(svc, List.of(shards.get(17 + i)), state);
                fail(transport.getCapturedRequestsAndClear()[0], new TransportException("pre-rec-" + i));
            }
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1050));
            resolve(svc, List.of(shards.get(20)), state);
            respondAllShardsInRequest(transport.getCapturedRequestsAndClear()[0]);
            // Now node is recovered (epoch advanced); failing preRecoveryReq from old epoch must be ignored.
            fail(preRecoveryReq, new TransportException("stale-epoch-fail"));
            for (int i = 0; i < 2; i++) {
                clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
                resolve(svc, List.of(shards.get(21 + i)), state);
                fail(transport.getCapturedRequestsAndClear()[0], new TransportException("new-epoch-fail-" + i));
            }
            // Only 2 failures occurred in the new epoch (< threshold 3), so backoff must NOT be open yet!
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            resolve(svc, List.of(shards.get(23)), state);
            final CapturedRequest[] newEpochThirdArr = transport.getCapturedRequestsAndClear();
            assertEquals("Stale pre-recovery failure must not count toward new epoch's backoff threshold", 1, newEpochThirdArr.length);
            respondAllShardsInRequest(newEpochThirdArr[0]);

            // 4. Half-open probe MUST prioritize deferred overflow shards even when
            // target count is 128 (<= 4 * 64 = 256, where old freeSlots*64 guard skipped prioritization!), AND
            // must record its unsent remainder into deferredOverflowShards.
            clockNanos.addAndGet(TimeUnit.SECONDS.toNanos(2));
            resolve(svc, shards, state);
            final CapturedRequest[] overflowWave = transport.getCapturedRequestsAndClear();
            assertEquals(WarmEligibilityService.MAX_IN_FLIGHT_RPCS_PER_NODE, overflowWave.length);
            assertEquals("64 overflow shards must be deferred", 64, svc.deferredOverflowCount());
            for (CapturedRequest req : overflowWave) {
                fail(req, new TransportException("wave-fail"));
            }
            // Expire backoff (4 failures -> 2s backoff) and send a 128-shard wave ([0..63] + deferred [256..319]).
            clockNanos.addAndGet(TimeUnit.SECONDS.toNanos(3));
            final List<ShardId> probe128Wave = new ArrayList<>(128);
            probe128Wave.addAll(shards.subList(0, 64));
            probe128Wave.addAll(shards.subList(256, 320));
            resolve(svc, probe128Wave, state);
            final CapturedRequest[] probeWave = transport.getCapturedRequestsAndClear();
            assertEquals("Half-open probe must send exactly 1 batch of 64 shards", 1, probeWave.length);
            final List<ShardId> probeShards = ((GetEligibleCopiesRequest) probeWave[0].request).getShardIds();
            assertEquals(WarmEligibilityService.MAX_ASYNC_COALESCE_BATCH_SIZE, probeShards.size());
            for (ShardId sid : probeShards) {
                assertTrue("128-shard half-open probe must prioritize deferred tail shards [256..319], got " + sid.id(), sid.id() >= 256);
            }
            assertEquals(
                "Half-open probe must record its 64 unsent shards [0..63] into deferredOverflowShards",
                64,
                svc.deferredOverflowCount()
            );
            respondAllShardsInRequest(probeWave[0]);

            // 5. Kill-switch cycle resets prior generation's open node backoff immediately.
            clockNanos.addAndGet(TimeUnit.SECONDS.toNanos(2));
            for (int i = 0; i < 3; i++) {
                clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
                resolve(svc, List.of(shards.get(200 + i)), state);
                fail(transport.getCapturedRequestsAndClear()[0], new TransportException("pre-ks-fail-" + i));
            }
            realCs.applySettings(
                Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "0s").build()
            );
            realCs.applySettings(
                Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "1s").build()
            );
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            resolve(svc, List.of(shards.get(204)), state);
            final CapturedRequest[] afterKsReset = transport.getCapturedRequestsAndClear();
            assertEquals("1s->0s->1s kill-switch cycle must reset stale-generation node backoff", 1, afterKsReset.length);
            respondAllShardsInRequest(afterKsReset[0]);
            assertEquals(0, svc.asyncRefreshInFlightCount());
            assertEquals(0, svc.totalInFlightRpcs());
        }
    }

    public void testPausedBatchClockTokenRegressionNodeIncarnationAndBatcherCreatorSafety() {
        // 1. Bug 4: Paused RefreshBatch uses live nanoTime, never serving an already-expired cached entry.
        final Set<String> allCopies = allAllocationIds(shardId);
        warmCache(shardId, allCopies);
        final WarmEligibilityService.RefreshBatch pausedBatch = service.newRefreshBatch();
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1100));
        assertNull(
            "Paused RefreshBatch must check live nanoTime and reject expired cached entry",
            service.resolveEligible(
                state.routingTable().shardRoutingTable(shardId),
                state.metadata().index(shardId.getIndex()),
                state,
                pausedBatch
            )
        );
        service.triggerRefreshBatch(pausedBatch);
        respondAllShardsInRequest(transport.getCapturedRequestsAndClear()[0]);

        // 2. Stale-state search must NOT overwrite a live newer-term token or launch a stale RPC.
        clockNanos.addAndGet(TimeUnit.SECONDS.toNanos(2));
        final ClusterState staleTermState = state;
        final long baseTerm = staleTermState.metadata().index("index").primaryTerm(0);
        final IndexMetadata newerTermMeta = IndexMetadata.builder(staleTermState.metadata().index("index"))
            .primaryTerm(0, baseTerm + 1L)
            .build();
        final ClusterState newerTermState = ClusterState.builder(staleTermState)
            .metadata(Metadata.builder(staleTermState.metadata()).put(newerTermMeta, false))
            .build();
        state = newerTermState;
        resolve(service, List.of(shardId), newerTermState);
        final CapturedRequest newerTermReq = transport.getCapturedRequestsAndClear()[0];
        // Stale caller holding staleTermState resolves & triggers refresh while newerTermReq is live.
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
        resolve(service, List.of(shardId), staleTermState);
        assertEquals(
            "Stale-term caller must not overwrite newer-term token or dispatch a stale RPC",
            0,
            transport.capturedRequests().length
        );
        assertEquals(1, service.asyncRefreshInFlightCount());
        respond(newerTermReq, Map.of(shardId, allCopies));
        assertEquals(Map.of(shardId, allCopies), resolve(service, List.of(shardId), newerTermState));

        // 2b. Non-authoritative target check exercised directly (with NO live token AND with same-term relocation).
        clockNanos.addAndGet(TimeUnit.SECONDS.toNanos(2));
        assertEquals(0, service.asyncRefreshInFlightCount());
        resolve(service, List.of(shardId), staleTermState);
        assertEquals(
            "Stale-term caller must be rejected by isTargetAuthoritative even with no live token",
            0,
            transport.capturedRequests().length
        );
        assertEquals(0, service.asyncRefreshInFlightCount());

        // Same-term relocation: stale old-alloc caller must not displace live new-alloc token.
        final ShardRouting oldP = newerTermState.routingTable().index("index").shard(0).primaryShard();
        final ShardRouting newP = TestShardRouting.newShardRouting(shardId, oldP.currentNodeId(), true, ShardRoutingState.STARTED);
        final IndexShardRoutingTable.Builder relocTable = new IndexShardRoutingTable.Builder(shardId).addShard(newP);
        for (ShardRouting rep : newerTermState.routingTable().index("index").shard(0).replicaShards()) {
            relocTable.addShard(rep);
        }
        final ClusterState relocState = ClusterState.builder(newerTermState)
            .routingTable(
                RoutingTable.builder(newerTermState.routingTable())
                    .add(new IndexRoutingTable.Builder(shardId.getIndex()).addIndexShard(relocTable.build()).build())
                    .build()
            )
            .build();
        state = relocState;
        resolve(service, List.of(shardId), relocState);
        final CapturedRequest newAllocReq = transport.getCapturedRequestsAndClear()[0];
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
        resolve(service, List.of(shardId), newerTermState);
        assertEquals("Stale same-term old-alloc caller must not displace live new-alloc token", 0, transport.capturedRequests().length);
        final Set<String> newAllocEligible = Set.of(newP.allocationId().getId());
        respond(newAllocReq, Map.of(shardId, newAllocEligible));
        assertEquals(Map.of(shardId, newAllocEligible), resolve(service, List.of(shardId), relocState));

        // 3. Node restart preserving (term, settingsVersion, primaryAllocId) must:
        // (a) block BOTH live eph2State AND stale caller eph1State from serving eph-1 cached entries,
        // (b) evict BOTH old cached entry AND active in-flight token on nodesChanged-only clusterChanged, and
        // (c) prevent a stale-incarnation caller from overwriting/closing the new incarnation's live batcher.
        final DiscoveryNode pEph1 = new DiscoveryNode(
            "restart-node",
            "restart-node",
            "eph-1",
            "localhost",
            "127.0.0.1",
            buildNewFakeTransportAddress(),
            Collections.emptyMap(),
            Collections.emptySet(),
            Version.CURRENT
        );
        final DiscoveryNode rNode = new DiscoveryNode("restart-rep", buildNewFakeTransportAddress(), Version.CURRENT);
        final IndexMetadata restartMeta = IndexMetadata.builder("incarnation-idx")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 2)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
            )
            .build();
        final ShardId rs0 = new ShardId(restartMeta.getIndex(), 0);
        final ShardId rs1 = new ShardId(restartMeta.getIndex(), 1);
        final ShardRouting p0 = TestShardRouting.newShardRouting(rs0, pEph1.getId(), true, ShardRoutingState.STARTED);
        final ShardRouting r0 = TestShardRouting.newShardRouting(rs0, rNode.getId(), false, ShardRoutingState.STARTED);
        final ShardRouting p1 = TestShardRouting.newShardRouting(rs1, pEph1.getId(), true, ShardRoutingState.STARTED);
        final ShardRouting r1 = TestShardRouting.newShardRouting(rs1, rNode.getId(), false, ShardRoutingState.STARTED);
        final ClusterState eph1State = ClusterState.builder(ClusterState.EMPTY_STATE)
            .nodes(DiscoveryNodes.builder().add(pEph1).add(rNode))
            .metadata(Metadata.builder().put(restartMeta, false))
            .routingTable(
                RoutingTable.builder()
                    .add(
                        new IndexRoutingTable.Builder(restartMeta.getIndex()).addIndexShard(
                            new IndexShardRoutingTable.Builder(rs0).addShard(p0).addShard(r0).build()
                        ).addIndexShard(new IndexShardRoutingTable.Builder(rs1).addShard(p1).addShard(r1).build()).build()
                    )
                    .build()
            )
            .build();
        state = eph1State;
        final Set<String> rs0Copies = Set.of(p0.allocationId().getId(), r0.allocationId().getId());
        warmCache(rs0, rs0Copies);
        assertEquals(Map.of(rs0, rs0Copies), resolve(service, List.of(rs0), eph1State));

        // Node restarts with eph-2 while keeping identical (term, settingsVersion, primaryAllocId).
        final DiscoveryNode pEph2 = new DiscoveryNode(
            "restart-node",
            "restart-node",
            "eph-2",
            "localhost",
            "127.0.0.1",
            buildNewFakeTransportAddress(),
            Collections.emptyMap(),
            Collections.emptySet(),
            Version.CURRENT
        );
        final ClusterState eph2State = ClusterState.builder(eph1State)
            .nodes(DiscoveryNodes.builder(eph1State.nodes()).remove(pEph1.getId()).add(pEph2))
            .build();
        state = eph2State;

        // Stale caller holding eph1State MUST NOT serve eph-1 cached entry once live state is eph2State.
        assertEquals(
            "Stale caller state must not authorize old-incarnation cache hit after live node restart",
            Collections.emptyMap(),
            resolve(service, List.of(rs0), eph1State)
        );
        assertEquals(0, transport.capturedRequests().length);

        // Even BEFORE clusterChanged fires, resolveEligible against eph2State must treat eph-1 cached entry as stale!
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
        assertEquals(
            "Cached entry from old node ephemeralId must not be served after node restart",
            Collections.emptyMap(),
            resolve(service, List.of(rs0), eph2State)
        );
        final CapturedRequest eph2Req = transport.getCapturedRequestsAndClear()[0];
        assertEquals("eph-2", eph2Req.node.getEphemeralId());

        // Flip live ClusterState from eph-1 -> eph-2 inside clusterService.state() right as stale caller enters
        // getOrCreateAsyncBatcher's compute() (detected via stack frame, not brittle call counts!).
        final int batchersBeforeRace = service.asyncNodeBatcherCount();
        final AtomicBoolean flippedInsideCompute = new AtomicBoolean(false);
        when(clusterService.state()).thenAnswer(inv -> {
            for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
                if (frame.getMethodName().contains("getOrCreateAsyncBatcher")) {
                    if (flippedInsideCompute.compareAndSet(false, true)) {
                        return eph1State; // pass outer isCurrentNodeIncarnation check
                    }
                    return eph2State; // inside compute(): live state already moved to eph-2!
                }
            }
            return eph1State; // allow isTargetAuthoritative to pass so caller reaches getOrCreateAsyncBatcher
        });
        resolve(service, List.of(rs1), eph1State);
        when(clusterService.state()).thenAnswer(inv -> state);
        assertTrue("Test must deterministically exercise getOrCreateAsyncBatcher inner compute guard", flippedInsideCompute.get());
        assertEquals("Stale-ephemeral caller must not dispatch or destroy live eph-2 batcher", 0, transport.capturedRequests().length);
        assertEquals("Live eph-2 batcher must remain intact", batchersBeforeRace, service.asyncNodeBatcherCount());
        assertEquals(1, service.asyncRefreshInFlightCount()); // only rs0's eph-2 token remains in flight

        // Complete eph-2 rs0 RPC, start an eph-2 rs1 RPC (so BOTH a cached entry AND an active token exist!),
        // then fire nodesChanged-only clusterChanged (eph-2 -> eph-3) and verify BOTH are evicted immediately!
        respond(eph2Req, Map.of(rs0, rs0Copies));
        assertEquals(Map.of(rs0, rs0Copies), resolve(service, List.of(rs0), eph2State));
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
        resolve(service, List.of(rs1), eph2State);
        final CapturedRequest eph2Rs1Req = transport.getCapturedRequestsAndClear()[0];
        assertEquals("rs1 must have an active eph-2 token before nodes-only event", 1, service.asyncRefreshInFlightCount());

        final DiscoveryNode pEph3 = new DiscoveryNode(
            "restart-node",
            "restart-node",
            "eph-3",
            "localhost",
            "127.0.0.1",
            buildNewFakeTransportAddress(),
            Collections.emptyMap(),
            Collections.emptySet(),
            Version.CURRENT
        );
        final ClusterState eph3State = ClusterState.builder(eph2State)
            .nodes(DiscoveryNodes.builder(eph2State.nodes()).remove(pEph2.getId()).add(pEph3))
            .build();
        state = eph3State;
        final ClusterChangedEvent nodesOnlyEvent = new ClusterChangedEvent("nodes-only-restart", eph3State, eph2State);
        assertTrue(nodesOnlyEvent.nodesChanged());
        assertFalse(nodesOnlyEvent.metadataChanged());
        assertFalse(nodesOnlyEvent.routingTableChanged());
        service.clusterChanged(nodesOnlyEvent);
        assertEquals("nodesChanged-only event must evict old-incarnation cached entries", 0, service.cachedEntryCount());
        assertEquals(
            "nodesChanged-only event must evict active old-incarnation tokens immediately",
            0,
            service.asyncRefreshInFlightCount()
        );
        // Late response from eph-2 must be rejected by applyAsyncRefreshResponse source-incarnation guard.
        respond(eph2Rs1Req, Map.of(rs1, allAllocationIds(rs1)));
        assertEquals(0, service.cachedEntryCount());
    }

    public void testProbeExceptionSafetyGenOverwriteLocalRecheckSettingsBoundsAndLifecycle() throws Exception {
        final ClusterSettings realCs = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        final WarmReplicaReadSettings realSettings = new WarmReplicaReadSettings(Settings.EMPTY, realCs);

        // 1. Exception in applyAsyncRefreshResponse (success path) AND in metrics (failure path)
        // must release probeInFlight and inFlightRpcs so the node NEVER wedges permanently.
        final AtomicBoolean failMetricsAdd = new AtomicBoolean(false);
        final Counter guardedCounter = mock(Counter.class);
        doAnswer(inv -> {
            if (failMetricsAdd.get()) {
                throw new RuntimeException("injected-metrics-failure");
            }
            return null;
        }).when(guardedCounter).add(anyDouble());
        final MetricsRegistry flakyMetrics = mock(MetricsRegistry.class);
        when(flakyMetrics.createCounter(anyString(), anyString(), anyString())).thenReturn(guardedCounter);

        try (
            WarmEligibilityService svc = newInlineImmediateService(
                transportService,
                clusterService,
                realSettings,
                flakyMetrics,
                null,
                clockNanos::get
            )
        ) {
            svc.start();
            state = singleNodePrimaryState("probe-exc", 20, "node-exc");
            final List<ShardId> shards = new ArrayList<>(20);
            for (int i = 0; i < 20; i++) {
                shards.add(state.routingTable().index("probe-exc").shard(i).shardId());
            }
            for (int i = 0; i < 3; i++) {
                clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
                resolve(svc, List.of(shards.get(i)), state);
                fail(transport.getCapturedRequestsAndClear()[0], new TransportException("trip-" + i));
            }
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1050));
            resolve(svc, List.of(shards.get(3)), state);
            final CapturedRequest probe1 = transport.getCapturedRequestsAndClear()[0];
            // RuntimeException inside applyAsyncRefreshResponse is isolated (not routed into onFailure)
            // while releasing probe & slot cleanly.
            final AtomicBoolean throwOnClusterState = new AtomicBoolean(true);
            doAnswer(inv -> {
                if (throwOnClusterState.get()) {
                    throw new RuntimeException("injected-apply-boom");
                }
                return state;
            }).when(clusterService).state();
            try {
                respondAllShardsInRequest(probe1);
            } finally {
                throwOnClusterState.set(false);
            }
            assertEquals("Slot must be released after success-path exception", 0, svc.totalInFlightRpcs());
            assertEquals("Token must be released after success-path exception", 0, svc.asyncRefreshInFlightCount());
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1050));
            resolve(svc, List.of(shards.get(4)), state);
            final CapturedRequest[] probe2Arr = transport.getCapturedRequestsAndClear();
            assertEquals("Node must NOT be wedged after probe success-path exception", 1, probe2Arr.length);

            // Failure-path exception (eligibilityRpcFailures.add throws): permit and token still release!
            failMetricsAdd.set(true);
            try {
                fail(probe2Arr[0], new TransportException("probe2-fail"));
            } catch (RuntimeException expected) {
                // expected from injected metrics failure
            } finally {
                failMetricsAdd.set(false);
            }
            assertEquals(0, svc.totalInFlightRpcs());
            assertEquals(0, svc.asyncRefreshInFlightCount());
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(2050));
            resolve(svc, List.of(shards.get(5)), state);
            final CapturedRequest[] probe3Arr = transport.getCapturedRequestsAndClear();
            assertEquals("Node must NOT be wedged after probe failure-path exception", 1, probe3Arr.length);
            respondAllShardsInRequest(probe3Arr[0]);
        }

        // 2. Pre-disable claimant pausing AFTER gen=0 snapshot before asyncRefreshInFlight.compute
        // must NEVER overwrite a live gen=1 token!
        final AtomicBoolean injectGenCycleBeforeCompute = new AtomicBoolean(false);
        final AtomicReference<WarmEligibilityService> hookSvcRef = new AtomicReference<>();
        final AtomicReference<ShardId> hookShardRef = new AtomicReference<>();
        try (
            WarmEligibilityService hookSvc = newInlineImmediateService(
                transportService,
                clusterService,
                realSettings,
                NoopMetricsRegistry.INSTANCE,
                null,
                () -> {
                    if (injectGenCycleBeforeCompute.get()) {
                        for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
                            if ("triggerAsyncRefreshes".equals(frame.getMethodName())
                                && injectGenCycleBeforeCompute.compareAndSet(true, false)) {
                                realCs.applySettings(
                                    Settings.builder()
                                        .put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "0s")
                                        .build()
                                );
                                realCs.applySettings(
                                    Settings.builder()
                                        .put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "1s")
                                        .build()
                                );
                                resolve(hookSvcRef.get(), List.of(hookShardRef.get()), state);
                                break;
                            }
                        }
                    }
                    return clockNanos.get();
                }
            )
        ) {
            hookSvc.start();
            state = singleNodePrimaryState("gen-overwrite", 2, "node-go");
            final ShardId goShard = state.routingTable().index("gen-overwrite").shard(0).shardId();
            hookSvcRef.set(hookSvc);
            hookShardRef.set(goShard);
            injectGenCycleBeforeCompute.set(true);
            resolve(hookSvc, List.of(goShard), state);
            assertFalse("Hook must have fired inside triggerAsyncRefreshes", injectGenCycleBeforeCompute.get());
            final CapturedRequest[] reqs = transport.getCapturedRequestsAndClear();
            assertEquals("Only the gen=1 RPC must be dispatched (gen=0 claimant blocked)", 1, reqs.length);
            assertEquals("gen=1 single-flight token must remain intact", 1, hookSvc.asyncRefreshInFlightCount());
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            resolve(hookSvc, List.of(goShard), state);
            assertEquals("Subsequent gen=1 search must join existing gen=1 token", 0, transport.capturedRequests().length);
            respondAllShardsInRequest(reqs[0]);
            assertEquals(0, hookSvc.asyncRefreshInFlightCount());
        }

        // 3. Local-primary lookup toggling TTL to 0s (and 1s->0s->1s) mid-lookup must return null.
        final DiscoveryNode localNode = transportService.getLocalNode();
        final DiscoveryNode remoteRep = new DiscoveryNode("remote-r-local", buildNewFakeTransportAddress(), Version.CURRENT);
        final IndexMetadata localMeta = IndexMetadata.builder("local-recheck")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
            )
            .build();
        final ShardId localSid = new ShardId(localMeta.getIndex(), 0);
        final ShardRouting localP = TestShardRouting.newShardRouting(localSid, localNode.getId(), true, ShardRoutingState.STARTED);
        final ShardRouting localR = TestShardRouting.newShardRouting(localSid, remoteRep.getId(), false, ShardRoutingState.STARTED);
        final ClusterState localState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .nodes(DiscoveryNodes.builder().localNodeId(localNode.getId()).add(localNode).add(remoteRep))
            .metadata(Metadata.builder().put(localMeta, false))
            .routingTable(
                RoutingTable.builder()
                    .add(
                        new IndexRoutingTable.Builder(localMeta.getIndex()).addIndexShard(
                            new IndexShardRoutingTable.Builder(localSid).addShard(localP).addShard(localR).build()
                        ).build()
                    )
                    .build()
            )
            .build();
        final Set<String> localBoth = Set.of(localP.allocationId().getId(), localR.allocationId().getId());
        final AtomicBoolean cycleBackToPositive = new AtomicBoolean(false);
        try (
            WarmEligibilityService localSvc = new WarmEligibilityService(
                transportService,
                clusterService,
                realSettings,
                NoopMetricsRegistry.INSTANCE,
                sid -> {
                    realCs.applySettings(
                        Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "0s").build()
                    );
                    if (cycleBackToPositive.get()) {
                        realCs.applySettings(
                            Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "1s").build()
                        );
                    }
                    return localBoth;
                },
                clockNanos::get
            )
        ) {
            localSvc.start();
            assertEquals(
                "Local lookup disabled mid-call must return empty",
                Collections.emptyMap(),
                resolve(localSvc, List.of(localSid), localState)
            );
            realCs.applySettings(
                Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "1s").build()
            );
            cycleBackToPositive.set(true);
            assertEquals(
                "Local lookup across 1s->0s->1s cycle mid-call must return empty",
                Collections.emptyMap(),
                resolve(localSvc, List.of(localSid), localState)
            );
        }

        // 4. Setting validation enforces [0, 1h] bounds cleanly, and 0s bumps enablementGeneration.
        expectThrows(
            IllegalArgumentException.class,
            () -> realCs.applySettings(
                Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "2h").build()
            )
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> realCs.applySettings(
                Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "-1s").build()
            )
        );
        final long genBeforeZero = realSettings.getTtlState().enablementGeneration();
        realCs.applySettings(Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "1h").build());
        assertEquals(WarmReplicaReadSettings.MAX_ELIGIBLE_CACHE_TTL, realSettings.getTtlState().ttl());
        assertEquals(genBeforeZero, realSettings.getTtlState().enablementGeneration());
        realCs.applySettings(Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "0ms").build());
        assertEquals(TimeValue.ZERO, realSettings.getTtlState().ttl());
        assertEquals(genBeforeZero + 1L, realSettings.getTtlState().enablementGeneration());
        realCs.applySettings(Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "1s").build());

        // 5. AbstractLifecycleComponent lifecycle: INITIALIZED is disabled, start() registers listener,
        // stop() removes listener and clears state, stop()->start() cleanly restarts, close()->start() throws.
        final ClusterService lifecycleCs = mock(ClusterService.class);
        when(lifecycleCs.isStateInitialised()).thenReturn(true);
        when(lifecycleCs.state()).thenAnswer(inv -> state);
        final WarmEligibilityService lifeSvc = newInlineImmediateService(
            transportService,
            lifecycleCs,
            realSettings,
            NoopMetricsRegistry.INSTANCE,
            null,
            clockNanos::get
        );
        try {
            assertFalse("INITIALIZED service must report disabled before start()", lifeSvc.isEnabled());
            org.mockito.Mockito.verify(lifecycleCs, org.mockito.Mockito.times(0)).addListener(lifeSvc);

            lifeSvc.start();
            assertTrue(lifeSvc.isEnabled());
            org.mockito.Mockito.verify(lifecycleCs, org.mockito.Mockito.times(1)).addListener(lifeSvc);

            final ClusterState sTwoIdx = twoIndexState("keep-idx", "drop-idx", "node-inc");
            state = sTwoIdx;
            final ShardId keepShard = sTwoIdx.routingTable().index("keep-idx").shard(0).shardId();
            final ShardId dropShard = sTwoIdx.routingTable().index("drop-idx").shard(0).shardId();
            final Set<String> keepCopies = allAllocationIds(keepShard);
            final Set<String> dropCopies = allAllocationIds(dropShard);
            resolve(lifeSvc, List.of(keepShard, dropShard), sTwoIdx);
            respond(transport.getCapturedRequestsAndClear()[0], Map.of(keepShard, keepCopies, dropShard, dropCopies));
            assertEquals(Map.of(keepShard, keepCopies, dropShard, dropCopies), resolve(lifeSvc, List.of(keepShard, dropShard), sTwoIdx));

            // Incremental clusterChanged: delete drop-idx while keeping keep-idx intact.
            final ClusterState sOneIdx = ClusterState.builder(sTwoIdx)
                .metadata(Metadata.builder(sTwoIdx.metadata()).remove("drop-idx"))
                .routingTable(RoutingTable.builder(sTwoIdx.routingTable()).remove("drop-idx").build())
                .build();
            state = sOneIdx;
            lifeSvc.clusterChanged(new ClusterChangedEvent("delete-drop-idx", sOneIdx, sTwoIdx));
            assertEquals(1, lifeSvc.cachedEntryCount());
            assertEquals(Map.of(keepShard, keepCopies), resolve(lifeSvc, List.of(keepShard), sOneIdx));
            assertEquals(0, transport.getCapturedRequestsAndClear().length);

            // Real ThreadPool.schedule coalesced dispatch strips caller headers and TASK_ID.
            final ClusterState sSched = singleNodePrimaryState("sched-ctx", 2, "node-sched");
            state = sSched;
            final ShardId sc0 = sSched.routingTable().index("sched-ctx").shard(0).shardId();
            final ShardId sc1 = sSched.routingTable().index("sched-ctx").shard(1).shardId();
            final CountDownLatch delayedSent = new CountDownLatch(1);
            final AtomicReference<Boolean> wireIsSystem = new AtomicReference<>();
            final AtomicReference<String> wireCallerHdr = new AtomicReference<>();
            final AtomicReference<Object> wireTaskId = new AtomicReference<>();
            final AtomicReference<Object> wireCustomTransient = new AtomicReference<>();
            final CapturingTransport schedCapture = new CapturingTransport();
            final TransportInterceptor schedInterceptor = new TransportInterceptor() {
                @Override
                public AsyncSender interceptSender(AsyncSender sender) {
                    return new AsyncSender() {
                        @Override
                        public <T extends TransportResponse> void sendRequest(
                            Transport.Connection connection,
                            String action,
                            TransportRequest request,
                            TransportRequestOptions options,
                            TransportResponseHandler<T> handler
                        ) {
                            if (request instanceof GetEligibleCopiesRequest req && req.getShardIds().contains(sc1)) {
                                final ThreadContext tc = threadPool.getThreadContext();
                                wireIsSystem.set(tc.isSystemContext());
                                wireCallerHdr.set(tc.getHeader("x-caller"));
                                wireTaskId.set(tc.getTransient(TaskResourceTrackingService.TASK_ID));
                                wireCustomTransient.set(tc.getTransient("x-custom-transient"));
                                delayedSent.countDown();
                            }
                            sender.sendRequest(connection, action, request, options, handler);
                        }
                    };
                }
            };
            final TransportService schedTransport = schedCapture.createTransportService(
                Settings.EMPTY,
                threadPool,
                schedInterceptor,
                boundAddress -> state.nodes().getLocalNode(),
                null,
                Collections.emptySet(),
                NoopTracer.INSTANCE
            );
            schedTransport.start();
            schedTransport.acceptIncomingRequests();
            realCs.applySettings(
                Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "20ms").build()
            );
            try (
                WarmEligibilityService schedSvc = new WarmEligibilityService(
                    schedTransport,
                    clusterService,
                    realSettings,
                    NoopMetricsRegistry.INSTANCE,
                    null,
                    clockNanos::get
                )
            ) {
                schedSvc.start();
                final ThreadContext tc = threadPool.getThreadContext();
                try (ThreadContext.StoredContext ignored = tc.stashContext()) {
                    tc.putHeader("x-caller", "user-req");
                    tc.addResponseHeader("x-resp", "user-resp");
                    tc.putTransient(TaskResourceTrackingService.TASK_ID, 42L);
                    tc.putTransient("x-custom-transient", "leak-me");
                    resolve(schedSvc, List.of(sc0), sSched);
                    resolve(schedSvc, List.of(sc1), sSched);
                }
                assertTrue("Real scheduled batch must dispatch on GENERIC timer", delayedSent.await(5, TimeUnit.SECONDS));
                assertEquals(Boolean.TRUE, wireIsSystem.get());
                assertNull("Caller header must not leak", wireCallerHdr.get());
                assertNull("TASK_ID must not leak", wireTaskId.get());
                assertNull("Custom transient must not leak", wireCustomTransient.get());
            } finally {
                realCs.applySettings(
                    Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "1s").build()
                );
                schedTransport.close();
            }

            // stop() disables, removes listener, clears cache; stop()->start() cleanly re-registers listener
            // and fences pre-stop RPC responses from repopulating the restarted cache.
            state = sOneIdx;
            clockNanos.addAndGet(TimeUnit.SECONDS.toNanos(2));
            resolve(lifeSvc, List.of(keepShard), sOneIdx);
            final CapturedRequest preStopReq = transport.getCapturedRequestsAndClear()[0];
            lifeSvc.stop();
            assertFalse("Stopped WarmEligibilityService must report disabled", lifeSvc.isEnabled());
            assertEquals(0, lifeSvc.cachedEntryCount());
            org.mockito.Mockito.verify(lifecycleCs, org.mockito.Mockito.times(1)).removeListener(lifeSvc);

            lifeSvc.start();
            assertTrue("Restarted service after stop() must be enabled", lifeSvc.isEnabled());
            org.mockito.Mockito.verify(lifecycleCs, org.mockito.Mockito.times(2)).addListener(lifeSvc);
            respond(preStopReq, Map.of(keepShard, keepCopies));
            assertEquals("Pre-stop RPC callback must not repopulate cache after stop()->start()", 0, lifeSvc.cachedEntryCount());
            assertTrue(
                "Coordinator batch cap must never exceed primary inline limit",
                WarmEligibilityService.MAX_ASYNC_COALESCE_BATCH_SIZE <= SegmentReplicationSourceService.MAX_SHARDS_PER_ELIGIBLE_REQUEST
            );
        } finally {
            lifeSvc.close();
        }
        expectThrows(IllegalStateException.class, lifeSvc::start);

        // 5b. Unsent refresh-ahead resets refreshAheadStarted so the next search inside the window retries,
        // and an exception thrown by nanoTime right after acquiring a permit releases both slot and token.
        state = singleNodePrimaryState("ra-and-setup", 6, "node-ras");
        final List<ShardId> rasShards = new ArrayList<>(6);
        for (int i = 0; i < 6; i++) {
            rasShards.add(state.routingTable().index("ra-and-setup").shard(i).shardId());
        }
        final AtomicBoolean throwInSendSetup = new AtomicBoolean(false);
        try (
            WarmEligibilityService rasSvc = newInlineImmediateService(
                transportService,
                clusterService,
                realSettings,
                NoopMetricsRegistry.INSTANCE,
                null,
                () -> {
                    if (throwInSendSetup.get()) {
                        for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
                            if ("sendAsyncRefreshBatch".equals(frame.getMethodName()) && throwInSendSetup.compareAndSet(true, false)) {
                                throw new IllegalStateException("injected-send-setup-boom");
                            }
                        }
                    }
                    return clockNanos.get();
                }
            )
        ) {
            rasSvc.start();
            // Warm shard 0, advance into refresh-ahead window, fill all 4 permits with shards 1..4 so shard 0's
            // refresh-ahead is dropped unsent (and reset), then free one permit and confirm shard 0 retries!
            resolve(rasSvc, List.of(rasShards.get(0)), state);
            respondAllShardsInRequest(transport.getCapturedRequestsAndClear()[0]);
            final List<CapturedRequest> heldReqs = new ArrayList<>();
            for (int i = 1; i <= 4; i++) {
                clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
                resolve(rasSvc, List.of(rasShards.get(i)), state);
                heldReqs.add(transport.getCapturedRequestsAndClear()[0]);
            }
            // Advance shard 0 into refresh-ahead window (total ~850ms elapsed) while 4 permits are busy.
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(410));
            assertEquals(Map.of(rasShards.get(0), allAllocationIds(rasShards.get(0))), resolve(rasSvc, List.of(rasShards.get(0)), state));
            assertEquals("Refresh-ahead blocked while 4 permits busy", 0, transport.capturedRequests().length);
            respondAllShardsInRequest(heldReqs.remove(0));
            // Next search inside remaining refresh-ahead window must retry refresh-ahead cleanly.
            assertEquals(Map.of(rasShards.get(0), allAllocationIds(rasShards.get(0))), resolve(rasSvc, List.of(rasShards.get(0)), state));
            final CapturedRequest[] retriedRa = transport.getCapturedRequestsAndClear();
            assertEquals("Unsent refresh-ahead flag must reset and retry once a slot frees", 1, retriedRa.length);
            respondAllShardsInRequest(retriedRa[0]);
            for (CapturedRequest r : heldReqs) {
                respondAllShardsInRequest(r);
            }
            assertEquals(0, rasSvc.totalInFlightRpcs());
            assertEquals(0, rasSvc.asyncRefreshInFlightCount());

            // Inject exception inside sendAsyncRefreshBatch setup right after tryAcquireBatchDispatchPermit.
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            throwInSendSetup.set(true);
            resolve(rasSvc, List.of(rasShards.get(5)), state);
            assertFalse("Hook must have fired inside sendAsyncRefreshBatch", throwInSendSetup.get());
            assertEquals("Setup exception must release in-flight RPC slot", 0, rasSvc.totalInFlightRpcs());
            assertEquals("Setup exception must release in-flight token", 0, rasSvc.asyncRefreshInFlightCount());
        }

        // 6. Multi-threaded concurrency stress on synchronized batcher health, permits, and kill-switch cycles.
        realCs.applySettings(Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "1s").build());
        try (
            WarmEligibilityService stressSvc = new WarmEligibilityService(
                transportService,
                clusterService,
                realSettings,
                NoopMetricsRegistry.INSTANCE,
                null,
                clockNanos::get
            )
        ) {
            stressSvc.start();
            state = singleNodePrimaryState("mt-stress", 16, "node-mt");
            final List<ShardId> mtShards = new ArrayList<>(16);
            for (int i = 0; i < 16; i++) {
                mtShards.add(state.routingTable().index("mt-stress").shard(i).shardId());
            }
            final int numThreads = 6;
            final CyclicBarrier startBarrier = new CyclicBarrier(numThreads);
            final CountDownLatch doneLatch = new CountDownLatch(numThreads);
            final AtomicReference<Throwable> firstError = new AtomicReference<>();
            final Thread[] workers = new Thread[numThreads];
            for (int t = 0; t < numThreads; t++) {
                final int tid = t;
                workers[t] = new Thread(() -> {
                    try {
                        startBarrier.await(10, TimeUnit.SECONDS);
                        for (int iter = 0; iter < 50; iter++) {
                            if (tid == 0 && iter % 10 == 0) {
                                realCs.applySettings(
                                    Settings.builder()
                                        .put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "0s")
                                        .build()
                                );
                                realCs.applySettings(
                                    Settings.builder()
                                        .put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "1s")
                                        .build()
                                );
                            } else {
                                clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
                                resolve(stressSvc, List.of(mtShards.get((tid + iter) % mtShards.size())), state);
                                for (CapturedRequest req : transport.getCapturedRequestsAndClear()) {
                                    if ((iter + tid) % 3 == 0) {
                                        fail(req, new TransportException("stress-fail"));
                                    } else {
                                        respondAllShardsInRequest(req);
                                    }
                                }
                            }
                        }
                    } catch (Throwable ex) {
                        firstError.compareAndSet(null, ex);
                    } finally {
                        doneLatch.countDown();
                    }
                }, "warm-elig-stress-" + tid);
                workers[t].start();
            }
            assertTrue(doneLatch.await(30, TimeUnit.SECONDS));
            for (Thread worker : workers) {
                worker.join(5000);
            }
            assertBusy(() -> {
                for (CapturedRequest req : transport.getCapturedRequestsAndClear()) {
                    respondAllShardsInRequest(req);
                }
                assertEquals("Zero leaked in-flight RPC slots after stress", 0, stressSvc.totalInFlightRpcs());
                assertEquals("Zero leaked single-flight tokens after stress", 0, stressSvc.asyncRefreshInFlightCount());
            });
            assertNull("Concurrent health/slot/kill-switch stress must throw zero errors", firstError.get());
        }
    }

    public void testImmediateFlushRunsOnGenericAndCleansUpOnRejection() throws Exception {
        // 1. All 3 immediate-flush paths (idle node, full 64-shard buffer, and sub-1ms coalesce window)
        // must run off the search routing thread on ThreadPool.Names.GENERIC.
        final List<Thread> observedThreads = Collections.synchronizedList(new ArrayList<>());
        final AtomicReference<CountDownLatch> expectedSendLatch = new AtomicReference<>(new CountDownLatch(1));
        final CapturingTransport genericCap = new CapturingTransport();
        final TransportInterceptor threadCaptureInterceptor = new TransportInterceptor() {
            @Override
            public AsyncSender interceptSender(AsyncSender sender) {
                return new AsyncSender() {
                    @Override
                    public <T extends TransportResponse> void sendRequest(
                        Transport.Connection connection,
                        String action,
                        TransportRequest request,
                        TransportRequestOptions options,
                        TransportResponseHandler<T> handler
                    ) {
                        if (SegmentReplicationSourceService.Actions.GET_ELIGIBLE_COPIES.equals(action)) {
                            observedThreads.add(Thread.currentThread());
                            sender.sendRequest(connection, action, request, options, handler);
                            expectedSendLatch.get().countDown();
                            return;
                        }
                        sender.sendRequest(connection, action, request, options, handler);
                    }
                };
            }
        };
        final DiscoveryNode coord = new DiscoveryNode("coord-imm-gen", buildNewFakeTransportAddress(), Version.CURRENT);
        final TransportService genericTs = genericCap.createTransportService(
            Settings.EMPTY,
            threadPool,
            threadCaptureInterceptor,
            addr -> coord,
            null,
            Set.of(),
            NoopTracer.INSTANCE
        );
        genericTs.start();
        genericTs.acceptIncomingRequests();
        final ClusterSettings cs = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        final WarmReplicaReadSettings wrSettings = new WarmReplicaReadSettings(Settings.EMPTY, cs);
        final Thread callerThread = Thread.currentThread();
        try (
            WarmEligibilityService realSvc = new WarmEligibilityService(
                genericTs,
                clusterService,
                wrSettings,
                NoopMetricsRegistry.INSTANCE,
                null,
                clockNanos::get
            )
        ) {
            realSvc.start();
            state = singleNodePrimaryState("imm-gen", 70, "node-imm-gen");
            final List<ShardId> shards = new ArrayList<>(70);
            for (int i = 0; i < 70; i++) {
                shards.add(state.routingTable().index("imm-gen").shard(i).shardId());
            }

            // 1a. Idle node immediate flush
            expectedSendLatch.set(new CountDownLatch(1));
            resolve(realSvc, List.of(shards.get(0)), state);
            assertTrue("Idle-node flush must execute on GENERIC", expectedSendLatch.get().await(5, TimeUnit.SECONDS));
            assertEquals(1, observedThreads.size());
            assertNotSame("Idle-node flush must not run on caller thread", callerThread, observedThreads.get(0));
            assertTrue(observedThreads.get(0).getName().contains("[generic]"));
            final CapturedRequest[] idleReqs = genericCap.getCapturedRequestsAndClear();
            assertEquals(1, idleReqs.length);
            genericCap.handleResponse(idleReqs[0].requestId, new GetEligibleCopiesResponse(Collections.emptyMap()));

            // 1b. Full coalescing buffer (>= 64 shards) immediate flush within coalesce window
            observedThreads.clear();
            expectedSendLatch.set(new CountDownLatch(1));
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1));
            resolve(realSvc, shards.subList(1, 65), state);
            assertTrue("Full-buffer flush must execute on GENERIC", expectedSendLatch.get().await(5, TimeUnit.SECONDS));
            assertEquals(1, observedThreads.size());
            assertNotSame("Full-buffer flush must not run on caller thread", callerThread, observedThreads.get(0));
            assertTrue(observedThreads.get(0).getName().contains("[generic]"));
            final CapturedRequest[] fullBufReqs = genericCap.getCapturedRequestsAndClear();
            assertEquals(1, fullBufReqs.length);
            genericCap.handleResponse(fullBufReqs[0].requestId, new GetEligibleCopiesResponse(Collections.emptyMap()));

            // 1c. Sub-1ms coalescing window (ttl = 4ms -> coalesceWindow < 1ms) immediate flush
            cs.applySettings(Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "4ms").build());
            observedThreads.clear();
            expectedSendLatch.set(new CountDownLatch(1));
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(10));
            resolve(realSvc, List.of(shards.get(66)), state);
            assertTrue("Sub-1ms TTL flush must execute on GENERIC", expectedSendLatch.get().await(5, TimeUnit.SECONDS));
            assertEquals(1, observedThreads.size());
            assertNotSame("Sub-1ms TTL flush must not run on caller thread", callerThread, observedThreads.get(0));
            assertTrue(observedThreads.get(0).getName().contains("[generic]"));
            final CapturedRequest[] tinyTtlReqs = genericCap.getCapturedRequestsAndClear();
            assertEquals(1, tinyTtlReqs.length);
            genericCap.handleResponse(tinyTtlReqs[0].requestId, new GetEligibleCopiesResponse(Collections.emptyMap()));
            assertBusy(() -> {
                for (CapturedRequest r : genericCap.getCapturedRequestsAndClear()) {
                    genericCap.handleResponse(r.requestId, new GetEligibleCopiesResponse(Collections.emptyMap()));
                }
                assertEquals(0, realSvc.asyncRefreshInFlightCount());
                assertEquals(0, realSvc.totalInFlightRpcs());
            });
        } finally {
            genericTs.close();
        }

        // 2. GENERIC rejection (onRejection), sync execute() throw, onRejection+throw, and Error must release
        // all claimed tokens AND reset refresh-ahead cleanly.
        cs.applySettings(Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "1s").build());
        final AtomicReference<String> executeMode = new AtomicReference<>("inline");
        final List<AbstractRunnable> queuedImmediate = new ArrayList<>();
        final AtomicBoolean throwPreSendInDispatch = new AtomicBoolean(false);
        try (
            WarmEligibilityService rejectSvc = new WarmEligibilityService(
                transportService,
                clusterService,
                wrSettings,
                NoopMetricsRegistry.INSTANCE,
                null,
                () -> {
                    if (throwPreSendInDispatch.get()) {
                        for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
                            if ("dispatchAsyncBatches".equals(frame.getMethodName()) && throwPreSendInDispatch.compareAndSet(true, false)) {
                                throw new IllegalStateException("injected-pre-send-boom");
                            }
                        }
                    }
                    return clockNanos.get();
                }
            ) {
                @Override
                void executeEligibilityBatch(AbstractRunnable task) {
                    switch (executeMode.get()) {
                        case "reject":
                            task.onRejection(new OpenSearchRejectedExecutionException("generic-full"));
                            break;
                        case "throw":
                            throw new OpenSearchRejectedExecutionException("sync-generic-throw");
                        case "reject_and_throw":
                            task.onRejection(new OpenSearchRejectedExecutionException("generic-full"));
                            throw new OpenSearchRejectedExecutionException("generic-full-rethrow");
                        case "error":
                            throw new AssertionError("injected-execute-error");
                        case "queue":
                            queuedImmediate.add(task);
                            break;
                        default:
                            task.run();
                            break;
                    }
                }
            }
        ) {
            rejectSvc.start();
            state = singleNodePrimaryState("imm-reject", 6, "node-imm-rej");
            final ShardId r0 = state.routingTable().index("imm-reject").shard(0).shardId();
            final ShardId r1 = state.routingTable().index("imm-reject").shard(1).shardId();
            final ShardId r2 = state.routingTable().index("imm-reject").shard(2).shardId();
            final ShardId r3 = state.routingTable().index("imm-reject").shard(3).shardId();

            // 2a. Cold miss rejected via onRejection releases token immediately.
            executeMode.set("reject");
            resolve(rejectSvc, List.of(r0), state);
            assertEquals(0, transport.capturedRequests().length);
            assertEquals("Rejected immediate flush must release single-flight token", 0, rejectSvc.asyncRefreshInFlightCount());

            // 2b. Cold miss with synchronous execute() throw releases token immediately.
            executeMode.set("throw");
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            resolve(rejectSvc, List.of(r1), state);
            assertEquals(0, transport.capturedRequests().length);
            assertEquals("Sync execute() throw must release single-flight token", 0, rejectSvc.asyncRefreshInFlightCount());

            // 2c. Warm r0, enter refresh-ahead window, reject immediate flush -> refreshAhead resets so retry sends!
            executeMode.set("inline");
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            resolve(rejectSvc, List.of(r0), state);
            respondAllShardsInRequest(transport.getCapturedRequestsAndClear()[0]);

            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(800));
            executeMode.set("reject");
            assertEquals(Map.of(r0, allAllocationIds(r0)), resolve(rejectSvc, List.of(r0), state));
            assertEquals(0, transport.capturedRequests().length);
            assertEquals(0, rejectSvc.asyncRefreshInFlightCount());

            executeMode.set("inline");
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            assertEquals(Map.of(r0, allAllocationIds(r0)), resolve(rejectSvc, List.of(r0), state));
            final CapturedRequest[] retryReqs = transport.getCapturedRequestsAndClear();
            assertEquals("Reset refresh-ahead must retry after rejection clears", 1, retryReqs.length);
            respondAllShardsInRequest(retryReqs[0]);
            assertEquals(0, rejectSvc.asyncRefreshInFlightCount());

            // 2d. onRejection followed by sync throw releases once cleanly without leaking.
            executeMode.set("reject_and_throw");
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            resolve(rejectSvc, List.of(r2), state);
            assertEquals(0, transport.capturedRequests().length);
            assertEquals(0, rejectSvc.asyncRefreshInFlightCount());

            // 2e. Error thrown by executeEligibilityBatch releases tokens and propagates Error.
            executeMode.set("error");
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            final AssertionError thrownErr = expectThrows(AssertionError.class, () -> resolve(rejectSvc, List.of(r2), state));
            assertEquals("injected-execute-error", thrownErr.getMessage());
            assertEquals(0, transport.capturedRequests().length);
            assertEquals("Error from executeEligibilityBatch must release single-flight token", 0, rejectSvc.asyncRefreshInFlightCount());

            // 3. Pre-send RuntimeException inside dispatchAsyncBatches (reachedSendPhase == false / validatedIdx cleanup)
            // releases all claimed targets cleanly.
            executeMode.set("inline");
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            throwPreSendInDispatch.set(true);
            resolve(rejectSvc, List.of(r2, r3), state);
            assertFalse("Pre-send hook must have fired inside dispatchAsyncBatches", throwPreSendInDispatch.get());
            assertEquals(0, transport.capturedRequests().length);
            assertEquals("Pre-send exception must release all claimed tokens", 0, rejectSvc.asyncRefreshInFlightCount());

            // 4. Queued immediate tasks fenced cleanly across 1s->0s->1s, stop()->start() (even with a live
            // restarted replacement batcher for the same node!), and close().
            executeMode.set("queue");
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            resolve(rejectSvc, List.of(r2), state);
            assertEquals(1, queuedImmediate.size());
            cs.applySettings(Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "0s").build());
            cs.applySettings(Settings.builder().put(WarmReplicaReadSettings.WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.getKey(), "1s").build());
            queuedImmediate.remove(0).run();
            assertEquals("Queued immediate task from pre-disable gen must send 0 RPCs", 0, transport.capturedRequests().length);
            assertEquals(0, rejectSvc.asyncRefreshInFlightCount());

            // Queue task in epoch E, then stop()->start() into epoch E+1 and create a replacement batcher on the same node.
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            resolve(rejectSvc, List.of(r2), state);
            assertEquals(1, queuedImmediate.size());
            final AbstractRunnable preStopTask = queuedImmediate.remove(0);
            rejectSvc.stop();
            rejectSvc.start();
            // Create a fresh replacement batcher in epoch E+1 for the exact same node.
            executeMode.set("inline");
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            resolve(rejectSvc, List.of(r3), state);
            final CapturedRequest epochPlus1Req = transport.getCapturedRequestsAndClear()[0];
            // Now run the stale pre-stop task: lifecycleEpoch fencing must reject it and leave epoch E+1 batcher/slots untouched!
            preStopTask.run();
            assertEquals("Pre-stop queued task must not adopt restarted batcher or send RPCs", 0, transport.capturedRequests().length);
            assertEquals("Epoch E+1 in-flight slot count must remain 1", 1, rejectSvc.totalInFlightRpcs());
            respondAllShardsInRequest(epochPlus1Req);
            assertEquals(0, rejectSvc.totalInFlightRpcs());
            assertEquals(0, rejectSvc.asyncRefreshInFlightCount());

            // Also pause mid-dispatch inside dispatchValidatedBatches (AFTER token validation + batcher lookup,
            // right before tryAcquireBatchDispatchPermit) and run stop()->start() + replacement batcher creation.
            final AtomicBoolean restartInsideValidatedBatches = new AtomicBoolean(false);
            final AtomicReference<WarmEligibilityService> midRestartSvcRef = new AtomicReference<>();
            final ShardId r4 = state.routingTable().index("imm-reject").shard(4).shardId();
            try (
                WarmEligibilityService midRestartSvc = newInlineImmediateService(
                    transportService,
                    clusterService,
                    wrSettings,
                    NoopMetricsRegistry.INSTANCE,
                    null,
                    () -> {
                        if (restartInsideValidatedBatches.get()) {
                            for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
                                if ("dispatchValidatedBatches".equals(frame.getMethodName())
                                    && restartInsideValidatedBatches.compareAndSet(true, false)) {
                                    midRestartSvcRef.get().stop();
                                    midRestartSvcRef.get().start();
                                    resolve(midRestartSvcRef.get(), List.of(r4), state);
                                    break;
                                }
                            }
                        }
                        return clockNanos.get();
                    }
                )
            ) {
                midRestartSvcRef.set(midRestartSvc);
                midRestartSvc.start();
                clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
                restartInsideValidatedBatches.set(true);
                resolve(midRestartSvc, List.of(r2), state);
                assertFalse("Mid-dispatch restart hook must have fired", restartInsideValidatedBatches.get());
                final CapturedRequest[] postRestartReqs = transport.getCapturedRequestsAndClear();
                assertEquals("Only the post-restart epoch RPC (r4) may be sent", 1, postRestartReqs.length);
                assertEquals(List.of(r4), ((GetEligibleCopiesRequest) postRestartReqs[0].request).getShardIds());
                assertEquals(1, midRestartSvc.totalInFlightRpcs());
                respondAllShardsInRequest(postRestartReqs[0]);
                assertEquals(0, midRestartSvc.totalInFlightRpcs());
                assertEquals(0, midRestartSvc.asyncRefreshInFlightCount());
            }

            // Queue task, then close() before it runs: must release cleanly and send 0 RPCs.
            executeMode.set("queue");
            clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
            resolve(rejectSvc, List.of(r1), state);
            assertEquals(1, queuedImmediate.size());
            final AbstractRunnable preCloseTask = queuedImmediate.remove(0);
            rejectSvc.close();
            preCloseTask.run();
            assertEquals(0, transport.capturedRequests().length);
            assertEquals(0, rejectSvc.totalInFlightRpcs());
            assertEquals(0, rejectSvc.asyncRefreshInFlightCount());
        }
    }

    private void respondAllShardsInRequest(CapturedRequest req) {
        final GetEligibleCopiesRequest getReq = (GetEligibleCopiesRequest) req.request;
        final Map<ShardId, Set<String>> map = new HashMap<>(getReq.getShardIds().size());
        for (ShardId sid : getReq.getShardIds()) {
            map.put(sid, allAllocationIds(sid));
        }
        respond(req, map);
    }

    private void warmCache(ShardId targetShard, Set<String> eligible) {
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(110));
        assertEquals(Collections.emptyMap(), resolve(service, List.of(targetShard), state));
        final CapturedRequest[] reqs = transport.getCapturedRequestsAndClear();
        assertEquals(1, reqs.length);
        respond(reqs[0], Map.of(targetShard, eligible));
    }

    private ClusterState twoIndexState(String indexA, String indexB, String primaryNodeId) {
        final DiscoveryNode pNode = new DiscoveryNode(primaryNodeId, buildNewFakeTransportAddress(), Version.CURRENT);
        final DiscoveryNode rNode = new DiscoveryNode("replica-1", buildNewFakeTransportAddress(), Version.CURRENT);
        final IndexMetadata metaA = IndexMetadata.builder(indexA)
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
            )
            .build();
        final IndexMetadata metaB = IndexMetadata.builder(indexB)
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
            )
            .build();
        final ShardId sidA = new ShardId(metaA.getIndex(), 0);
        final IndexShardRoutingTable.Builder sbA = new IndexShardRoutingTable.Builder(sidA);
        sbA.addShard(TestShardRouting.newShardRouting(sidA, primaryNodeId, true, ShardRoutingState.STARTED));
        sbA.addShard(TestShardRouting.newShardRouting(sidA, rNode.getId(), false, ShardRoutingState.STARTED));
        final ShardId sidB = new ShardId(metaB.getIndex(), 0);
        final IndexShardRoutingTable.Builder sbB = new IndexShardRoutingTable.Builder(sidB);
        sbB.addShard(TestShardRouting.newShardRouting(sidB, primaryNodeId, true, ShardRoutingState.STARTED));
        sbB.addShard(TestShardRouting.newShardRouting(sidB, rNode.getId(), false, ShardRoutingState.STARTED));
        return ClusterState.builder(ClusterState.EMPTY_STATE)
            .nodes(DiscoveryNodes.builder().add(pNode).add(rNode))
            .metadata(Metadata.builder().put(metaA, false).put(metaB, false))
            .routingTable(
                RoutingTable.builder()
                    .add(new IndexRoutingTable.Builder(metaA.getIndex()).addIndexShard(sbA.build()).build())
                    .add(new IndexRoutingTable.Builder(metaB.getIndex()).addIndexShard(sbB.build()).build())
                    .build()
            )
            .build();
    }

    private ClusterState singleNodePrimaryState(String indexName, int numShards, String primaryNodeId) {
        final DiscoveryNode pNode = new DiscoveryNode(primaryNodeId, buildNewFakeTransportAddress(), Version.CURRENT);
        final DiscoveryNode rNode = new DiscoveryNode("replica-1", buildNewFakeTransportAddress(), Version.CURRENT);
        final IndexMetadata indexMetadata = IndexMetadata.builder(indexName)
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, numShards)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
            )
            .build();
        final IndexRoutingTable.Builder routingBuilder = new IndexRoutingTable.Builder(indexMetadata.getIndex());
        for (int s = 0; s < numShards; s++) {
            final ShardId sid = new ShardId(indexMetadata.getIndex(), s);
            final IndexShardRoutingTable.Builder sb = new IndexShardRoutingTable.Builder(sid);
            sb.addShard(TestShardRouting.newShardRouting(sid, primaryNodeId, true, ShardRoutingState.STARTED));
            sb.addShard(TestShardRouting.newShardRouting(sid, rNode.getId(), false, ShardRoutingState.STARTED));
            routingBuilder.addIndexShard(sb.build());
        }
        return ClusterState.builder(ClusterState.EMPTY_STATE)
            .nodes(DiscoveryNodes.builder().add(pNode).add(rNode))
            .metadata(Metadata.builder().put(indexMetadata, false))
            .routingTable(RoutingTable.builder().add(routingBuilder.build()).build())
            .build();
    }

    private String primaryAllocationId(ShardId sid) {
        return state.routingTable().index(sid.getIndexName()).shard(sid.id()).primaryShard().allocationId().getId();
    }

    private Set<String> allAllocationIds(ShardId sid) {
        final List<ShardRouting> active = state.routingTable().index(sid.getIndexName()).shard(sid.id()).activeShards();
        final Set<String> ids = new HashSet<>();
        for (ShardRouting routing : active) {
            ids.add(routing.allocationId().getId());
        }
        return Set.copyOf(ids);
    }

    private void respond(CapturedRequest captured, Map<ShardId, Set<String>> eligibleByShard) {
        transport.handleResponse(captured.requestId, new GetEligibleCopiesResponse(eligibleByShard));
    }

    private void fail(CapturedRequest captured, TransportException ex) {
        transport.handleError(captured.requestId, ex);
    }
}
