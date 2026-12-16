/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.indices.replication;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.opensearch.action.ActionListenerResponseHandler;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.ClusterStateListener;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.IndexShardRoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.Nullable;
import org.opensearch.common.Randomness;
import org.opensearch.common.lifecycle.AbstractLifecycleComponent;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.AbstractRunnable;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.common.util.concurrent.ThreadContextAccess;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.indices.WarmReplicaReadSettings;
import org.opensearch.tasks.TaskResourceTrackingService;
import org.opensearch.telemetry.metrics.Counter;
import org.opensearch.telemetry.metrics.MetricsRegistry;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportRequestOptions;
import org.opensearch.transport.TransportService;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Synchronously resolves the set of shard copies that may serve a search for Writable Warm indices.
 *
 * <p>For a warm index the primary tracks how far each in-sync replica has caught up. The coordinator
 * obtains the <em>eligible set</em> (the primary itself plus in-sync replicas that are not behind the
 * primary checkpoint) so {@link org.opensearch.cluster.routing.WarmReplicaReadOperationRouting} can route searches
 * among caught-up copies.
 *
 * <p>Resolution is always synchronous and non-blocking on the search path:
 * <ul>
 *   <li>When {@code cluster.warm.replica_reads.eligible_cache_ttl == 0}, the service acts as a
 *       cluster-wide kill switch, clearing cached entries and returning {@code null} (delegating to
 *       upstream {@code PRIMARY_FIRST} routing) with zero eligibility RPCs.</li>
 *   <li>When the primary shard is hosted on the local coordinator node, eligibility resolves directly
 *       in memory via the configured local-shard lookup with zero transport overhead, cache churn,
 *       or timers.</li>
 *   <li>For remote primaries, a fresh cache hit returns the cached eligible set immediately. If a
 *       multi-copy entry is nearing expiry (within {@code min(200ms, ttl / 4)}), one caller triggers
 *       a single-flight asynchronous refresh-ahead while searches continue using the still-valid
 *       replicas.</li>
 *   <li>A cold or expired miss returns {@code null} immediately (routing {@code PRIMARY_FIRST} with
 *       zero wait) while scheduling a coalesced background {@code get_eligible_copies} request to
 *       warm the cache for subsequent searches.</li>
 *   <li>Background refreshes are adaptively micro-batched per primary node and dispatched off the search
 *       routing thread on {@link ThreadPool.Names#GENERIC} under a clean system context with
 *       {@link TaskResourceTrackingService#TASK_ID} cleared: idle nodes, full 64-shard batches, and
 *       sub-millisecond coalescing windows submit immediately, while smaller bursts coalesce over
 *       {@code min(100ms, ttl / 5)}.</li>
 *   <li>Empty, failed, or past-TTL async responses store a short negative cooldown ({@code min(200ms, ttl)})
 *       without overwriting an unexpired positive entry. Remote primary nodes cap concurrent in-flight
 *       eligibility RPCs (4), prioritize previously deferred overflow shards via a bounded FIFO ordering
 *       hint (4,096 cap) so wide searches above the cap do not starve tail shards, and back off with
 *       single-probe recovery after repeated transport failures.</li>
 *   <li>Cached entries anchor expiry conservatively to request send time ({@code sendStartNanos + ttl})
 *       and revalidate serving status, primary term, settings version, and primary allocation ID on
 *       publish and on every cluster state update.</li>
 * </ul>
 *
 * @opensearch.internal
 */
public class WarmEligibilityService extends AbstractLifecycleComponent implements ClusterStateListener {

    private static final Logger logger = LogManager.getLogger(WarmEligibilityService.class);
    private static final String COUNTER_UNIT = "1";
    private static final List<String> CLEAR_TASK_ID = List.of(TaskResourceTrackingService.TASK_ID);
    private static final long MAX_REFRESH_AHEAD_NANOS = TimeUnit.MILLISECONDS.toNanos(200);
    private static final long MAX_ASYNC_COALESCE_WINDOW_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    private static final long MIN_ASYNC_COALESCE_WINDOW_NANOS = TimeUnit.MILLISECONDS.toNanos(1);
    private static final long EMPTY_RESPONSE_COOLDOWN_NANOS = TimeUnit.MILLISECONDS.toNanos(200);
    private static final long ASYNC_REFRESH_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(5);
    private static final int NODE_FAILURE_BACKOFF_THRESHOLD = 3;
    // Package-private for testing.
    static final int MAX_IN_FLIGHT_RPCS_PER_NODE = 4;
    private static final int MAX_DEFERRED_OVERFLOW_SHARDS = 4096;
    private static final long MIN_NODE_BACKOFF_NANOS = TimeUnit.MILLISECONDS.toNanos(200);
    private static final TransportRequestOptions ASYNC_REFRESH_OPTIONS = TransportRequestOptions.builder()
        .withTimeout(TimeValue.timeValueNanos(ASYNC_REFRESH_TIMEOUT_NANOS))
        .build();
    // Package-private for testing; bounds per-message work on primary ThreadPool.Names.SAME handlers.
    static final int MAX_ASYNC_COALESCE_BATCH_SIZE = 64;

    private final TransportService transportService;
    private final ClusterService clusterService;
    private final WarmReplicaReadSettings settings;
    @Nullable
    private final Function<ShardId, Set<String>> localEligibleLookup;
    private final LongSupplier nanoTime;
    private final ConcurrentMap<ShardId, CachedEntry> cache = new ConcurrentHashMap<>();
    // Per-shard incarnation-aware single-flight token preventing duplicate background refreshes.
    private final ConcurrentMap<ShardId, AsyncInFlightToken> asyncRefreshInFlight = new ConcurrentHashMap<>();
    // Per-primary-node adaptive micro-batcher keyed by nodeId.
    private final ConcurrentMap<String, AsyncNodeBatcher> asyncNodeBatchers = new ConcurrentHashMap<>();
    private final Counter cacheHits;
    private final Counter cacheMisses;
    private final Counter eligibilityRpcsSent;
    private final Counter eligibilityRpcFailures;
    // Incremented on doStop()/doClose() (under lifecycle monitor) to fence pre-stop callbacks across stop()->start().
    private volatile long lifecycleEpoch;

    public WarmEligibilityService(
        TransportService transportService,
        ClusterService clusterService,
        WarmReplicaReadSettings settings,
        MetricsRegistry metricsRegistry,
        @Nullable Function<ShardId, Set<String>> localEligibleLookup
    ) {
        this(transportService, clusterService, settings, metricsRegistry, localEligibleLookup, System::nanoTime);
    }

    // Package-private for deterministic clock and local-lookup control in unit tests.
    WarmEligibilityService(
        TransportService transportService,
        ClusterService clusterService,
        WarmReplicaReadSettings settings,
        MetricsRegistry metricsRegistry,
        @Nullable Function<ShardId, Set<String>> localEligibleLookup,
        LongSupplier nanoTime
    ) {
        this.transportService = transportService;
        this.clusterService = Objects.requireNonNull(clusterService, "clusterService");
        this.settings = Objects.requireNonNull(settings, "settings");
        this.localEligibleLookup = localEligibleLookup;
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        this.cacheHits = metricsRegistry.createCounter(
            "warm.replica_reads.eligible_cache.hits.count",
            "Counter for warm replica-read eligible-set hits (remote cache hits and local-primary resolutions)",
            COUNTER_UNIT
        );
        this.cacheMisses = metricsRegistry.createCounter(
            "warm.replica_reads.eligible_cache.misses.count",
            "Counter for warm replica-read eligible-set misses (remote cache misses/cooldowns and unavailable local primaries)",
            COUNTER_UNIT
        );
        this.eligibilityRpcsSent = metricsRegistry.createCounter(
            "warm.replica_reads.eligibility_rpc.count",
            "Counter for warm replica-read eligibility RPCs sent to primaries",
            COUNTER_UNIT
        );
        this.eligibilityRpcFailures = metricsRegistry.createCounter(
            "warm.replica_reads.eligibility_rpc.failure.count",
            "Counter for failed or timed-out warm replica-read eligibility queries to primaries",
            COUNTER_UNIT
        );
    }

    /**
     * Returns {@code true} when this service is started and {@code cluster.warm.replica_reads.eligible_cache_ttl > 0}.
     */
    public boolean isEnabled() {
        return lifecycle.started() && settings.getTtlState().ttl().nanos() > 0L;
    }

    @Override
    protected void doStart() {
        clusterService.addListener(this);
    }

    @Override
    protected void doStop() {
        shutdownService();
    }

    @Override
    protected void doClose() {
        shutdownService();
    }

    private void shutdownService() {
        lifecycleEpoch++;
        clusterService.removeListener(this);
        for (Iterator<Map.Entry<String, AsyncNodeBatcher>> it = asyncNodeBatchers.entrySet().iterator(); it.hasNext();) {
            final Map.Entry<String, AsyncNodeBatcher> entry = it.next();
            final AsyncNodeBatcher batcher = entry.getValue();
            if (asyncNodeBatchers.remove(entry.getKey(), batcher)) {
                closeAndDrainAsyncBatcher(batcher);
            }
        }
        cache.clear();
        asyncRefreshInFlight.clear();
    }

    /**
     * Evict stale cache entries, prune expired or obsolete in-flight tokens, and close micro-batchers
     * for departed or rejoined node incarnations when cluster state changes.
     */
    @Override
    public void clusterChanged(ClusterChangedEvent event) {
        if (lifecycle.started() == false) {
            return;
        }
        final boolean nodesChanged = event.nodesChanged();
        final boolean metadataOrRoutingChanged = event.metadataChanged() || event.routingTableChanged();
        if (nodesChanged == false && metadataOrRoutingChanged == false) {
            return;
        }
        final ClusterState state = event.state();
        if (nodesChanged) {
            pruneDepartedNodeBatchers(state);
            if (metadataOrRoutingChanged == false) {
                pruneDepartedNodeState(state);
                return;
            }
        }
        final WarmReplicaReadSettings.TtlState ttlState = settings.getTtlState();
        final long ttlNanos = ttlState.ttl().nanos();
        final long currentGen = ttlState.enablementGeneration();
        if (ttlNanos <= 0L) {
            if (cache.isEmpty() == false) {
                cache.clear();
            }
            if (asyncRefreshInFlight.isEmpty() == false) {
                asyncRefreshInFlight.entrySet().removeIf(entry -> entry.getValue().enablementGeneration < currentGen);
            }
            for (AsyncNodeBatcher batcher : asyncNodeBatchers.values()) {
                drainObsoleteBatcherState(batcher, currentGen, true);
            }
            return;
        }
        final ClusterState previousState = event.previousState();
        final long now = nanoTime.getAsLong();
        if (cache.isEmpty() == false) {
            cache.entrySet().removeIf(entry -> {
                final CachedEntry cached = entry.getValue();
                if (cached.enablementGeneration != currentGen || effectiveExpiryNanos(cached, ttlNanos) - now <= 0L) {
                    return true;
                }
                final ShardId shardId = entry.getKey();
                if (nodesChanged == false && isShardIndexAffected(event, previousState, state, shardId) == false) {
                    return false;
                }
                return isStale(state, shardId, cached);
            });
        }
        if (asyncRefreshInFlight.isEmpty() == false) {
            asyncRefreshInFlight.entrySet().removeIf(entry -> {
                final AsyncInFlightToken token = entry.getValue();
                if (token.enablementGeneration != currentGen || token.deadlineNanos - now <= 0L) {
                    return true;
                }
                final ShardId shardId = entry.getKey();
                if (nodesChanged == false && isShardIndexAffected(event, previousState, state, shardId) == false) {
                    return false;
                }
                final IndexMetadata indexMetadata = state.metadata().index(shardId.getIndex());
                if (isServingShard(indexMetadata, shardId.id()) == false) {
                    return true;
                }
                final ShardRouting primary = primaryShard(state, shardId);
                if (primary == null || primary.allocationId() == null || primary.currentNodeId() == null) {
                    return true;
                }
                final DiscoveryNode primaryNode = state.nodes().get(primary.currentNodeId());
                return primaryNode == null
                    || token.matches(
                        now,
                        currentGen,
                        indexMetadata.primaryTerm(shardId.id()),
                        indexMetadata.getSettingsVersion(),
                        primary.allocationId().getId(),
                        primaryNode
                    ) == false;
            });
        }
        for (Map.Entry<String, AsyncNodeBatcher> entry : asyncNodeBatchers.entrySet()) {
            final String batcherNodeId = entry.getKey();
            final AsyncNodeBatcher batcher = entry.getValue();
            drainObsoleteBatcherState(batcher, currentGen, false);
            pruneObsoleteDeferredHints(batcherNodeId, batcher, event, previousState, state, nodesChanged);
        }
    }

    private static void pruneObsoleteDeferredHints(
        String batcherNodeId,
        AsyncNodeBatcher batcher,
        ClusterChangedEvent event,
        ClusterState previousState,
        ClusterState state,
        boolean nodesChanged
    ) {
        final List<ShardId> snapshot;
        synchronized (batcher) {
            if (batcher.deferredOverflowShards.isEmpty()) {
                return;
            }
            snapshot = new ArrayList<>(batcher.deferredOverflowShards);
        }
        List<ShardId> obsolete = null;
        for (int i = 0; i < snapshot.size(); i++) {
            final ShardId sid = snapshot.get(i);
            if (nodesChanged == false && isShardIndexAffected(event, previousState, state, sid) == false) {
                continue;
            }
            final IndexMetadata md = state.metadata().index(sid.getIndex());
            final ShardRouting primary = isServingShard(md, sid.id()) ? primaryShard(state, sid) : null;
            if (primary == null || batcherNodeId.equals(primary.currentNodeId()) == false) {
                if (obsolete == null) {
                    obsolete = new ArrayList<>();
                }
                obsolete.add(sid);
            }
        }
        if (obsolete != null) {
            synchronized (batcher) {
                batcher.deferredOverflowShards.removeAll(obsolete);
            }
        }
    }

    private void pruneDepartedNodeBatchers(ClusterState state) {
        if (asyncNodeBatchers.isEmpty()) {
            return;
        }
        for (Iterator<Map.Entry<String, AsyncNodeBatcher>> it = asyncNodeBatchers.entrySet().iterator(); it.hasNext();) {
            final Map.Entry<String, AsyncNodeBatcher> entry = it.next();
            final AsyncNodeBatcher batcher = entry.getValue();
            final DiscoveryNode current = state.nodes().get(entry.getKey());
            if (current == null || Objects.equals(current.getEphemeralId(), batcher.ephemeralId) == false) {
                if (asyncNodeBatchers.remove(entry.getKey(), batcher)) {
                    closeAndDrainAsyncBatcher(batcher);
                }
            }
        }
    }

    private void pruneDepartedNodeState(ClusterState state) {
        if (cache.isEmpty() == false) {
            cache.entrySet().removeIf(entry -> {
                final CachedEntry cached = entry.getValue();
                final DiscoveryNode current = state.nodes().get(cached.primaryNodeId);
                return current == null || Objects.equals(current.getEphemeralId(), cached.primaryEphemeralId) == false;
            });
        }
        if (asyncRefreshInFlight.isEmpty() == false) {
            asyncRefreshInFlight.entrySet().removeIf(entry -> {
                final AsyncInFlightToken token = entry.getValue();
                final DiscoveryNode current = state.nodes().get(token.primaryNodeId);
                return current == null || Objects.equals(current.getEphemeralId(), token.ephemeralId) == false;
            });
        }
    }

    private static boolean isShardIndexAffected(
        ClusterChangedEvent event,
        ClusterState previousState,
        ClusterState state,
        ShardId shardId
    ) {
        if (event.indexRoutingTableChanged(shardId.getIndexName())) {
            return true;
        }
        final IndexMetadata current = state.metadata().index(shardId.getIndex());
        return current == null || previousState.metadata().index(shardId.getIndex()) != current;
    }

    private void drainObsoleteBatcherState(AsyncNodeBatcher batcher, long minGen, boolean clearDeferred) {
        Scheduler.ScheduledCancellable timerToCancel = null;
        List<ClaimedAsyncTarget> removed = null;
        synchronized (batcher) {
            if (batcher.health.enablementGen < minGen) {
                batcher.health = NodeHealth.healthy(minGen, batcher.health.recoveryEpoch + 1L);
            }
            if (batcher.pending.isEmpty() == false) {
                for (Iterator<ClaimedAsyncTarget> it = batcher.pending.iterator(); it.hasNext();) {
                    final ClaimedAsyncTarget entry = it.next();
                    if (entry.token.enablementGeneration < minGen) {
                        it.remove();
                        if (removed == null) {
                            removed = new ArrayList<>();
                        }
                        removed.add(entry);
                    }
                }
                if (batcher.pending.isEmpty() && batcher.scheduled) {
                    batcher.scheduled = false;
                    batcher.scheduleGen++;
                    timerToCancel = batcher.timer;
                    batcher.timer = null;
                }
            }
            if (clearDeferred && batcher.deferredOverflowShards.isEmpty() == false) {
                batcher.deferredOverflowShards.clear();
            }
        }
        if (timerToCancel != null) {
            timerToCancel.cancel();
        }
        if (removed != null) {
            releaseUnsentTargets(removed);
        }
    }

    private static boolean isServingShard(@Nullable IndexMetadata indexMetadata, int shardId) {
        return indexMetadata != null && shardId >= 0 && shardId < indexMetadata.getNumberOfShards();
    }

    private static long effectiveExpiryNanos(CachedEntry entry, long currentTtlNanos) {
        if (entry.eligibleAllocationIds.isEmpty()) {
            // Negative cooldowns never serve replicas; keep their bounded cooldown even if the originating
            // RPC completed after its TTL.
            return entry.expiryNanos;
        }
        final long dynamicExpiryNanos = entry.sampleNanos + currentTtlNanos;
        return dynamicExpiryNanos - entry.expiryNanos < 0L ? dynamicExpiryNanos : entry.expiryNanos;
    }

    private static boolean isStale(ClusterState state, ShardId shardId, CachedEntry entry) {
        final IndexMetadata indexMetadata = state.metadata().index(shardId.getIndex());
        final ShardRouting primary = primaryShard(state, shardId);
        return isStale(indexMetadata, primary, state.nodes(), shardId.id(), entry);
    }

    private static boolean isStale(
        @Nullable IndexMetadata indexMetadata,
        @Nullable ShardRouting primary,
        DiscoveryNodes nodes,
        int shardId,
        CachedEntry entry
    ) {
        if (isServingShard(indexMetadata, shardId) == false
            || indexMetadata.primaryTerm(shardId) != entry.primaryTerm
            || indexMetadata.getSettingsVersion() != entry.settingsVersion) {
            return true;
        }
        if (primary == null || primary.allocationId() == null || primary.currentNodeId() == null) {
            return true;
        }
        final String currentPrimaryAllocId = primary.allocationId().getId();
        if (entry.primaryAllocationId.equals(currentPrimaryAllocId) == false
            || entry.primaryNodeId.equals(primary.currentNodeId()) == false) {
            return true;
        }
        final DiscoveryNode currentPrimaryNode = nodes.get(entry.primaryNodeId);
        if (currentPrimaryNode == null || Objects.equals(entry.primaryEphemeralId, currentPrimaryNode.getEphemeralId()) == false) {
            return true;
        }
        assert entry.eligibleAllocationIds.isEmpty() || entry.eligibleAllocationIds.contains(currentPrimaryAllocId);
        return false;
    }

    /**
     * Reusable per-search collector for multi-shard {@link org.opensearch.cluster.routing.WarmReplicaReadOperationRouting#searchShards}
     * calls so all missed or refresh-ahead shards targeting the same primary node pack into full batches with zero
     * coalescing delay on idle nodes, while allocating nothing on steady-state cache hits.
     *
     * @opensearch.internal
     */
    public static final class RefreshBatch {
        private final @Nullable DiscoveryNode localNode;
        private final @Nullable String localNodeId;
        private int hits;
        private int misses;
        @Nullable
        private List<AsyncRefreshTarget> targets;

        private RefreshBatch(@Nullable DiscoveryNode localNode) {
            this.localNode = localNode;
            this.localNodeId = localNode != null ? localNode.getId() : null;
        }

        private void add(AsyncRefreshTarget target) {
            if (targets == null) {
                targets = new ArrayList<>(4);
            }
            targets.add(target);
        }
    }

    /**
     * Creates a per-search batch context for multi-shard searches. Call {@link #triggerRefreshBatch(RefreshBatch)}
     * once after resolving all shards in the search.
     */
    public RefreshBatch newRefreshBatch() {
        return new RefreshBatch(transportService.getLocalNode());
    }

    // Package-private convenience overload for unit tests.
    @Nullable
    Set<String> resolveEligible(IndexShardRoutingTable shardTable, IndexMetadata indexMetadata, ClusterState state) {
        return resolveEligible(shardTable, indexMetadata, state, null);
    }

    /**
     * Synchronously resolves eligible copy allocation IDs for one warm shard, optionally deferring
     * background refresh dispatch into {@code batch} so a multi-shard search packs all misses for the
     * same primary node into full batches.
     */
    @Nullable
    public Set<String> resolveEligible(
        IndexShardRoutingTable shardTable,
        IndexMetadata indexMetadata,
        ClusterState state,
        @Nullable RefreshBatch batch
    ) {
        if (lifecycle.started() == false) {
            return null;
        }
        final WarmReplicaReadSettings.TtlState ttlState = settings.getTtlState();
        final long ttlNanos = ttlState.ttl().nanos();
        final long enablementGen = ttlState.enablementGeneration();
        if (ttlNanos <= 0L) {
            return null;
        }
        // Sole active/initializing copy already routes directly to the primary via PRIMARY_FIRST; skip cache & RPCs.
        if (shardTable.activeShards().size() + shardTable.getAllInitializingShards().size() <= 1) {
            return null;
        }
        final ShardId shardId = shardTable.shardId();
        final ShardRouting primary = shardTable.primaryShard();
        final DiscoveryNode localNode = batch != null ? batch.localNode : transportService.getLocalNode();
        final String localNodeId = batch != null ? batch.localNodeId : (localNode != null ? localNode.getId() : null);

        // Direct zero-allocation in-memory resolution when the primary shard is local to this coordinator.
        if (localEligibleLookup != null
            && localNodeId != null
            && primary != null
            && primary.active()
            && localNodeId.equals(primary.currentNodeId())
            && primary.allocationId() != null
            && isServingShard(indexMetadata, shardId.id())) {
            final Set<String> localEligible = resolveLocalPrimaryEligible(shardId, primary);
            if (localEligible != null) {
                final WarmReplicaReadSettings.TtlState postLocalState = settings.getTtlState();
                if (lifecycle.started() == false
                    || postLocalState.ttl().nanos() <= 0L
                    || postLocalState.enablementGeneration() != enablementGen) {
                    return null;
                }
                recordHit(batch);
                return localEligible;
            }
            recordMiss(batch);
            return null;
        }

        boolean hasNow = false;
        long observedNow = 0L;

        final CachedEntry entry = cache.get(shardId);
        if (entry != null
            && entry.enablementGeneration == enablementGen
            && isStale(indexMetadata, primary, state.nodes(), shardId.id(), entry) == false) {
            final Set<String> eligible = entry.eligibleAllocationIds;
            if (eligible.isEmpty()) {
                observedNow = nanoTime.getAsLong();
                hasNow = true;
                if (effectiveExpiryNanos(entry, ttlNanos) - observedNow > 0L) {
                    // Negative cooldown after an empty/failed primary response: route PRIMARY_FIRST
                    // without tight-looping background refresh RPCs.
                    recordMiss(batch);
                    return null;
                }
            } else {
                final WarmReplicaReadSettings.TtlState postReadState = settings.getTtlState();
                if (lifecycle.started() == false
                    || postReadState.ttl().nanos() <= 0L
                    || postReadState.enablementGeneration() != enablementGen) {
                    return null;
                }
                if (clusterService.isStateInitialised()) {
                    final ClusterState liveState = clusterService.state();
                    if (liveState != state && isStale(liveState, shardId, entry)) {
                        recordMiss(batch);
                        return null;
                    }
                }
                final long postReadTtlNanos = postReadState.ttl().nanos();
                observedNow = nanoTime.getAsLong();
                hasNow = true;
                final long postRemainingNanos = effectiveExpiryNanos(entry, postReadTtlNanos) - observedNow;
                if (postRemainingNanos > 0L) {
                    final long refreshAheadWindowNanos = Math.min(MAX_REFRESH_AHEAD_NANOS, postReadTtlNanos >>> 2);
                    if (refreshAheadWindowNanos > 0L
                        && postRemainingNanos <= refreshAheadWindowNanos
                        && eligible.size() > 1
                        && entry.isRefreshAheadStarted() == false
                        && primary.active()
                        && primary.currentNodeId() != null) {
                        final DiscoveryNode primaryNode = state.nodes().get(primary.currentNodeId());
                        if (primaryNode != null
                            && primaryNode.equals(localNode) == false
                            && isNodeBackedOff(primaryNode, observedNow, enablementGen) == false
                            && isAsyncRefreshInFlight(
                                shardId,
                                observedNow,
                                enablementGen,
                                entry.primaryTerm,
                                entry.settingsVersion,
                                entry.primaryAllocationId,
                                primaryNode
                            ) == false) {
                            enqueueTarget(
                                batch,
                                new AsyncRefreshTarget(
                                    shardId,
                                    primaryNode,
                                    entry,
                                    entry.primaryTerm,
                                    entry.settingsVersion,
                                    entry.primaryAllocationId
                                )
                            );
                        }
                    }
                    recordHit(batch);
                    return eligible;
                }
            }
        }

        recordMiss(batch);
        if (primary != null
            && primary.active()
            && primary.currentNodeId() != null
            && primary.allocationId() != null
            && isServingShard(indexMetadata, shardId.id())) {
            final DiscoveryNode primaryNode = state.nodes().get(primary.currentNodeId());
            if (primaryNode != null && primaryNode.equals(localNode) == false) {
                final long term = indexMetadata.primaryTerm(shardId.id());
                final long settingsVersion = indexMetadata.getSettingsVersion();
                final String primaryAllocId = primary.allocationId().getId();
                final long missNow = hasNow ? observedNow : nanoTime.getAsLong();
                if (isNodeBackedOff(primaryNode, missNow, enablementGen) == false
                    && isAsyncRefreshInFlight(
                        shardId,
                        missNow,
                        enablementGen,
                        term,
                        settingsVersion,
                        primaryAllocId,
                        primaryNode
                    ) == false) {
                    enqueueTarget(batch, new AsyncRefreshTarget(shardId, primaryNode, null, term, settingsVersion, primaryAllocId));
                }
            }
        }
        return null;
    }

    private void recordHit(@Nullable RefreshBatch batch) {
        if (batch != null) {
            batch.hits++;
        } else {
            cacheHits.add(1.0);
        }
    }

    private void recordMiss(@Nullable RefreshBatch batch) {
        if (batch != null) {
            batch.misses++;
        } else {
            cacheMisses.add(1.0);
        }
    }

    private void enqueueTarget(@Nullable RefreshBatch batch, AsyncRefreshTarget target) {
        if (batch != null) {
            batch.add(target);
        } else {
            triggerSingleAsyncRefresh(target);
        }
    }

    /**
     * Flushes hit/miss metrics and dispatches any remote refresh targets collected during a multi-shard search.
     */
    public void triggerRefreshBatch(RefreshBatch batch) {
        if (batch.hits > 0) {
            cacheHits.add(batch.hits);
        }
        if (batch.misses > 0) {
            cacheMisses.add(batch.misses);
        }
        if (lifecycle.started() && batch.targets != null && batch.targets.isEmpty() == false) {
            try {
                triggerAsyncRefreshes(batch.targets);
            } catch (RuntimeException e) {
                logger.debug("async warm eligibility refresh scheduling failed", e);
            }
        }
    }

    private void triggerSingleAsyncRefresh(AsyncRefreshTarget target) {
        try {
            triggerAsyncRefreshes(Collections.singletonList(target));
        } catch (RuntimeException e) {
            logger.debug("async warm eligibility refresh scheduling failed", e);
        }
    }

    @Nullable
    private Set<String> resolveLocalPrimaryEligible(ShardId shardId, ShardRouting primary) {
        if (localEligibleLookup == null || primary.allocationId() == null) {
            return null;
        }
        try {
            final Set<String> eligible = localEligibleLookup.apply(shardId);
            return (eligible != null && eligible.contains(primary.allocationId().getId())) ? eligible : null;
        } catch (RuntimeException e) {
            logger.debug(() -> new ParameterizedMessage("local warm eligibility lookup failed for shard [{}]", shardId), e);
            return null;
        }
    }

    private boolean isAsyncRefreshInFlight(
        ShardId shardId,
        long now,
        long enablementGen,
        long primaryTerm,
        long settingsVersion,
        String primaryAllocationId,
        DiscoveryNode primaryNode
    ) {
        final AsyncInFlightToken token = asyncRefreshInFlight.get(shardId);
        return token != null && token.matches(now, enablementGen, primaryTerm, settingsVersion, primaryAllocationId, primaryNode);
    }

    private boolean isCurrentNodeIncarnation(String nodeId, String ephemeralId) {
        if (clusterService.isStateInitialised() == false) {
            return true;
        }
        final DiscoveryNode current = clusterService.state().nodes().get(nodeId);
        return current != null && Objects.equals(current.getEphemeralId(), ephemeralId);
    }

    private boolean isTargetAuthoritative(AsyncRefreshTarget target) {
        if (clusterService.isStateInitialised() == false) {
            return true;
        }
        final ClusterState liveState = clusterService.state();
        final IndexMetadata liveMeta = liveState.metadata().index(target.shardId.getIndex());
        if (isServingShard(liveMeta, target.shardId.id()) == false
            || liveMeta.primaryTerm(target.shardId.id()) != target.primaryTerm
            || liveMeta.getSettingsVersion() != target.settingsVersion) {
            return false;
        }
        final ShardRouting livePrimary = primaryShard(liveState, target.shardId);
        if (livePrimary == null
            || livePrimary.active() == false
            || livePrimary.allocationId() == null
            || target.primaryAllocationId.equals(livePrimary.allocationId().getId()) == false
            || target.primaryNode.getId().equals(livePrimary.currentNodeId()) == false) {
            return false;
        }
        final DiscoveryNode livePrimaryNode = liveState.nodes().get(target.primaryNode.getId());
        return livePrimaryNode != null && Objects.equals(livePrimaryNode.getEphemeralId(), target.primaryNode.getEphemeralId());
    }

    private void triggerAsyncRefreshes(List<AsyncRefreshTarget> targets) {
        final WarmReplicaReadSettings.TtlState ttlState = settings.getTtlState();
        final long ttlNanos = ttlState.ttl().nanos();
        if (lifecycle.started() == false || ttlNanos <= 0L) {
            return;
        }
        final long gen = ttlState.enablementGeneration();
        final long currentEpoch = lifecycleEpoch;
        final long refreshAheadWindowNanos = Math.min(MAX_REFRESH_AHEAD_NANOS, ttlNanos >>> 2);
        final long claimNow = nanoTime.getAsLong();
        final long coalesceWindowNanos = Math.min(MAX_ASYNC_COALESCE_WINDOW_NANOS, ttlNanos / 5L);
        final long tokenDeadlineNanos = claimNow + ASYNC_REFRESH_TIMEOUT_NANOS + coalesceWindowNanos + TimeUnit.MILLISECONDS.toNanos(50);
        List<ClaimedAsyncTarget> claimed = null;
        boolean handedOffAll = false;
        try {
            for (int i = 0; i < targets.size(); i++) {
                final AsyncRefreshTarget target = targets.get(i);
                final AsyncInFlightToken newToken = new AsyncInFlightToken(
                    currentEpoch,
                    gen,
                    tokenDeadlineNanos,
                    target.primaryTerm,
                    target.settingsVersion,
                    target.primaryAllocationId,
                    target.primaryNode.getId(),
                    target.primaryNode.getEphemeralId()
                );
                final AsyncInFlightToken activeToken = asyncRefreshInFlight.compute(target.shardId, (sid, existing) -> {
                    final WarmReplicaReadSettings.TtlState liveTtl = settings.getTtlState();
                    if (lifecycle.started() == false
                        || lifecycleEpoch != currentEpoch
                        || liveTtl.ttl().nanos() <= 0L
                        || liveTtl.enablementGeneration() != gen) {
                        return existing;
                    }
                    if (existing != null && existing.enablementGeneration > gen) {
                        return existing;
                    }
                    if (existing != null && existing.enablementGeneration == gen && existing.deadlineNanos - claimNow > 0L) {
                        if (existing.matches(
                            claimNow,
                            gen,
                            target.primaryTerm,
                            target.settingsVersion,
                            target.primaryAllocationId,
                            target.primaryNode
                        )) {
                            return existing;
                        }
                        if (existing.primaryTerm > target.primaryTerm
                            || (existing.primaryTerm == target.primaryTerm && existing.settingsVersion > target.settingsVersion)) {
                            return existing;
                        }
                    }
                    if (isTargetAuthoritative(target) == false) {
                        return existing;
                    }
                    return newToken;
                });
                if (activeToken != newToken) {
                    continue;
                }
                if (target.refreshAheadEntry != null) {
                    if (cache.get(target.shardId) != target.refreshAheadEntry || target.refreshAheadEntry.tryClaimRefreshAhead() == false) {
                        asyncRefreshInFlight.remove(target.shardId, newToken);
                        continue;
                    }
                } else {
                    // Recheck cache after claiming single-flight ownership so concurrent cold-miss callers racing
                    // a fast response (positive or negative cooldown) do not fire duplicate RPCs.
                    final CachedEntry current = cache.get(target.shardId);
                    if (current != null
                        && current.enablementGeneration == gen
                        && current.primaryTerm == target.primaryTerm
                        && current.settingsVersion == target.settingsVersion
                        && target.primaryAllocationId.equals(current.primaryAllocationId)
                        && target.primaryNode.getId().equals(current.primaryNodeId)
                        && Objects.equals(target.primaryNode.getEphemeralId(), current.primaryEphemeralId)) {
                        final long rem = effectiveExpiryNanos(current, ttlNanos) - claimNow;
                        if (current.eligibleAllocationIds.isEmpty() ? rem > 0L : rem > refreshAheadWindowNanos) {
                            asyncRefreshInFlight.remove(target.shardId, newToken);
                            continue;
                        }
                    }
                }
                if (claimed == null) {
                    claimed = new ArrayList<>(targets.size() - i);
                }
                claimed.add(new ClaimedAsyncTarget(target, newToken));
            }
            if (claimed == null) {
                return;
            }
            if (claimed.size() == 1) {
                handedOffAll = true;
                enqueueOrDispatchAsyncNode(claimed.get(0).target.primaryNode, claimed, coalesceWindowNanos);
                return;
            }
            final Map<DiscoveryNode, List<ClaimedAsyncTarget>> byNode = HashMap.newHashMap(Math.min(claimed.size(), 8));
            for (int i = 0; i < claimed.size(); i++) {
                final ClaimedAsyncTarget entry = claimed.get(i);
                byNode.computeIfAbsent(entry.target.primaryNode, k -> new ArrayList<>(2)).add(entry);
            }
            final List<Map.Entry<DiscoveryNode, List<ClaimedAsyncTarget>>> nodeEntries = new ArrayList<>(byNode.entrySet());
            handedOffAll = true;
            int nodeIdx = 0;
            try {
                for (; nodeIdx < nodeEntries.size(); nodeIdx++) {
                    final Map.Entry<DiscoveryNode, List<ClaimedAsyncTarget>> nodeEntry = nodeEntries.get(nodeIdx);
                    enqueueOrDispatchAsyncNode(nodeEntry.getKey(), nodeEntry.getValue(), coalesceWindowNanos);
                }
            } catch (RuntimeException | Error e) {
                for (int j = nodeIdx + 1; j < nodeEntries.size(); j++) {
                    releaseUnsentTargets(nodeEntries.get(j).getValue());
                }
                throw e;
            }
        } catch (RuntimeException e) {
            logger.debug("async warm eligibility refresh dispatch failed", e);
        } finally {
            if (claimed != null && handedOffAll == false) {
                releaseUnsentTargets(claimed);
            }
        }
    }

    @Nullable
    private AsyncNodeBatcher getOrCreateAsyncBatcher(DiscoveryNode node, long expectedEpoch) {
        if (lifecycle.started() == false || lifecycleEpoch != expectedEpoch) {
            return null;
        }
        final String nodeId = node.getId();
        final String ephemeralId = node.getEphemeralId();
        AsyncNodeBatcher batcher = asyncNodeBatchers.get(nodeId);
        if (batcher != null
            && batcher.closed == false
            && batcher.lifecycleEpoch == expectedEpoch
            && Objects.equals(batcher.ephemeralId, ephemeralId)) {
            return batcher;
        }
        if (isCurrentNodeIncarnation(nodeId, ephemeralId) == false) {
            return null;
        }
        final AsyncNodeBatcher[] replaced = new AsyncNodeBatcher[1];
        final long currentGen = settings.getTtlState().enablementGeneration();
        batcher = asyncNodeBatchers.compute(nodeId, (id, existing) -> {
            if (existing != null
                && existing.closed == false
                && existing.lifecycleEpoch == expectedEpoch
                && Objects.equals(existing.ephemeralId, ephemeralId)) {
                return existing;
            }
            if (lifecycle.started() == false || lifecycleEpoch != expectedEpoch || isCurrentNodeIncarnation(nodeId, ephemeralId) == false) {
                return existing;
            }
            replaced[0] = existing;
            return new AsyncNodeBatcher(node, expectedEpoch, currentGen);
        });
        if (replaced[0] != null) {
            closeAndDrainAsyncBatcher(replaced[0]);
        }
        if (batcher == null
            || batcher.closed
            || batcher.lifecycleEpoch != expectedEpoch
            || Objects.equals(batcher.ephemeralId, ephemeralId) == false) {
            return null;
        }
        if (lifecycle.started() == false || lifecycleEpoch != expectedEpoch || isCurrentNodeIncarnation(nodeId, ephemeralId) == false) {
            if (asyncNodeBatchers.remove(nodeId, batcher)) {
                closeAndDrainAsyncBatcher(batcher);
            }
            return null;
        }
        return batcher;
    }

    private void enqueueOrDispatchAsyncNode(DiscoveryNode node, List<ClaimedAsyncTarget> nodeTargets, long coalesceWindowNanos) {
        boolean ownershipTransferred = false;
        try {
            final long batchEpoch = nodeTargets.get(0).token.lifecycleEpoch;
            final AsyncNodeBatcher batcher = getOrCreateAsyncBatcher(node, batchEpoch);
            if (batcher == null) {
                return;
            }
            if (coalesceWindowNanos < MIN_ASYNC_COALESCE_WINDOW_NANOS) {
                ownershipTransferred = true;
                executeImmediateBatchDispatch(node, nodeTargets);
                return;
            }

            List<ClaimedAsyncTarget> toSendNow = null;
            Scheduler.ScheduledCancellable timerToCancel = null;
            long scheduleDelayNanos = 0L;
            long myScheduleGen = 0L;
            final long batchGen = nodeTargets.get(0).token.enablementGeneration;
            synchronized (batcher) {
                final WarmReplicaReadSettings.TtlState curState = settings.getTtlState();
                if (batcher.closed
                    || batcher.lifecycleEpoch != batchEpoch
                    || lifecycleEpoch != batchEpoch
                    || curState.ttl().nanos() <= 0L
                    || curState.enablementGeneration() != batchGen) {
                    return;
                }
                final long now = nanoTime.getAsLong();
                batcher.node = node;
                if (batcher.pending.isEmpty()
                    && batcher.scheduled == false
                    && (batcher.hasSent == false || now - batcher.lastSendNanos >= coalesceWindowNanos)) {
                    // Idle target node: dispatch immediately on GENERIC with zero coalescing delay.
                    batcher.hasSent = true;
                    batcher.lastSendNanos = now;
                    toSendNow = nodeTargets;
                    ownershipTransferred = true;
                } else {
                    batcher.pending.addAll(nodeTargets);
                    ownershipTransferred = true;
                    if (batcher.pending.size() >= MAX_ASYNC_COALESCE_BATCH_SIZE) {
                        toSendNow = drainPending(batcher);
                        batcher.hasSent = true;
                        batcher.lastSendNanos = now;
                        batcher.scheduled = false;
                        batcher.scheduleGen++;
                        timerToCancel = batcher.timer;
                        batcher.timer = null;
                    } else if (batcher.scheduled == false) {
                        final long elapsed = now - batcher.lastSendNanos;
                        final long remaining = elapsed <= 0L ? coalesceWindowNanos : coalesceWindowNanos - elapsed;
                        scheduleDelayNanos = Math.max(MIN_ASYNC_COALESCE_WINDOW_NANOS, Math.min(coalesceWindowNanos, remaining));
                        batcher.scheduled = true;
                        myScheduleGen = ++batcher.scheduleGen;
                    }
                }
            }
            if (timerToCancel != null) {
                timerToCancel.cancel();
            }
            if (toSendNow != null) {
                executeImmediateBatchDispatch(node, toSendNow);
                return;
            }
            if (scheduleDelayNanos > 0L) {
                scheduleBatchDispatch(batcher, scheduleDelayNanos, myScheduleGen);
            }
        } finally {
            if (ownershipTransferred == false) {
                releaseUnsentTargets(nodeTargets);
            }
        }
    }

    // Package-private test seam for deterministic immediate-batch testing without real thread-pool scheduling.
    void executeEligibilityBatch(AbstractRunnable task) {
        transportService.getThreadPool().generic().execute(task);
    }

    // Package-private test seam for deterministic coalesced-batch testing without real scheduler timers.
    Scheduler.ScheduledCancellable scheduleEligibilityBatch(AbstractRunnable task, long delayNanos) {
        return transportService.getThreadPool().schedule(task, TimeValue.timeValueNanos(delayNanos), ThreadPool.Names.GENERIC);
    }

    private void executeImmediateBatchDispatch(DiscoveryNode node, List<ClaimedAsyncTarget> toSendNow) {
        final AtomicBoolean dispatchedOrReleased = new AtomicBoolean(false);
        try {
            runInSystemContextWithoutTask(() -> executeEligibilityBatch(new AbstractRunnable() {
                @Override
                protected void doRun() {
                    if (dispatchedOrReleased.compareAndSet(false, true)) {
                        dispatchAsyncBatches(node, toSendNow);
                    }
                }

                @Override
                public void onRejection(Exception e) {
                    logger.debug("immediate async warm eligibility refresh rejected", e);
                    if (dispatchedOrReleased.compareAndSet(false, true)) {
                        releaseUnsentTargets(toSendNow);
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    logger.debug("immediate async warm eligibility refresh failed", e);
                    if (dispatchedOrReleased.compareAndSet(false, true)) {
                        releaseUnsentTargets(toSendNow);
                    }
                }
            }));
        } catch (RuntimeException e) {
            logger.debug("failed to submit immediate async warm eligibility refresh", e);
            if (dispatchedOrReleased.compareAndSet(false, true)) {
                releaseUnsentTargets(toSendNow);
            }
        } catch (Error err) {
            if (dispatchedOrReleased.compareAndSet(false, true)) {
                releaseUnsentTargets(toSendNow);
            }
            throw err;
        }
    }

    /**
     * Executes {@code action} under a clean system {@link ThreadContext} with {@link TaskResourceTrackingService#TASK_ID}
     * cleared so background eligibility batches are never charged to the triggering search task.
     */
    private <T> T callInSystemContextWithoutTask(Supplier<T> action) {
        final ThreadContext threadContext = transportService.getThreadPool().getThreadContext();
        try (
            ThreadContext.StoredContext clearedTask = threadContext.newStoredContext(false, CLEAR_TASK_ID);
            ThreadContext.StoredContext ignored = threadContext.stashContext()
        ) {
            ThreadContextAccess.doPrivilegedVoid(threadContext::markAsSystemContext);
            return action.get();
        }
    }

    private void runInSystemContextWithoutTask(Runnable action) {
        callInSystemContextWithoutTask(() -> {
            action.run();
            return null;
        });
    }

    private void scheduleBatchDispatch(AsyncNodeBatcher batcher, long scheduleDelayNanos, long gen) {
        try {
            final Scheduler.ScheduledCancellable scheduledTimer = callInSystemContextWithoutTask(
                () -> scheduleEligibilityBatch(new AbstractRunnable() {
                    @Override
                    protected void doRun() {
                        dispatchPendingBatch(batcher, gen);
                    }

                    @Override
                    public void onRejection(Exception e) {
                        logger.debug("coalesced async warm eligibility refresh rejected", e);
                        drainFailedSchedule(batcher, gen);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        logger.debug("coalesced async warm eligibility refresh failed", e);
                        drainFailedSchedule(batcher, gen);
                    }
                }, scheduleDelayNanos)
            );
            boolean cancelNewTimer = false;
            synchronized (batcher) {
                if (batcher.closed || batcher.scheduled == false || batcher.scheduleGen != gen) {
                    cancelNewTimer = true;
                } else {
                    batcher.timer = scheduledTimer;
                }
            }
            if (cancelNewTimer) {
                scheduledTimer.cancel();
            }
        } catch (Exception e) {
            logger.debug("failed to schedule coalesced async warm eligibility refresh", e);
            drainFailedSchedule(batcher, gen);
        }
    }

    private static @Nullable List<ClaimedAsyncTarget> drainPending(AsyncNodeBatcher batcher) {
        assert Thread.holdsLock(batcher);
        if (batcher.pending.isEmpty()) {
            return null;
        }
        final List<ClaimedAsyncTarget> drained = new ArrayList<>(batcher.pending);
        batcher.pending.clear();
        return drained;
    }

    private void closeAndDrainAsyncBatcher(AsyncNodeBatcher batcher) {
        final Scheduler.ScheduledCancellable timerToCancel;
        final List<ClaimedAsyncTarget> drainedPending;
        synchronized (batcher) {
            batcher.closed = true;
            batcher.scheduled = false;
            batcher.scheduleGen++;
            timerToCancel = batcher.timer;
            batcher.timer = null;
            drainedPending = drainPending(batcher);
            batcher.deferredOverflowShards.clear();
        }
        if (timerToCancel != null) {
            timerToCancel.cancel();
        }
        if (drainedPending != null) {
            releaseUnsentTargets(drainedPending);
        }
    }

    private void drainFailedSchedule(AsyncNodeBatcher batcher, long scheduleGen) {
        final List<ClaimedAsyncTarget> drained;
        synchronized (batcher) {
            if (batcher.scheduleGen != scheduleGen) {
                return;
            }
            batcher.scheduled = false;
            batcher.timer = null;
            drained = drainPending(batcher);
        }
        if (drained != null) {
            releaseUnsentTargets(drained);
        }
    }

    private void dispatchPendingBatch(AsyncNodeBatcher batcher, long expectedScheduleGen) {
        final List<ClaimedAsyncTarget> toSend;
        final DiscoveryNode node;
        final boolean isClosed;
        synchronized (batcher) {
            isClosed = batcher.closed;
            if (isClosed == false && (batcher.scheduled == false || batcher.scheduleGen != expectedScheduleGen)) {
                return;
            }
            batcher.scheduled = false;
            batcher.timer = null;
            node = batcher.node;
            toSend = drainPending(batcher);
            if (toSend != null && isClosed == false) {
                batcher.hasSent = true;
                batcher.lastSendNanos = nanoTime.getAsLong();
            }
        }
        if (toSend == null) {
            return;
        }
        if (isClosed) {
            releaseUnsentTargets(toSend);
            return;
        }
        dispatchAsyncBatches(node, toSend);
    }

    private boolean isValidForDispatch(ClaimedAsyncTarget entry, long now, long currentGen, long currentEpoch) {
        return entry.token.lifecycleEpoch == currentEpoch
            && entry.token.enablementGeneration == currentGen
            && entry.token.deadlineNanos - now > 0L
            && asyncRefreshInFlight.get(entry.target.shardId) == entry.token;
    }

    private void dispatchAsyncBatches(DiscoveryNode node, List<ClaimedAsyncTarget> nodeTargets) {
        List<ClaimedAsyncTarget> validTargets = null;
        int validatedIdx = 0;
        final int[] handedOff = new int[1];
        final boolean[] sentProbe = new boolean[1];
        boolean reachedSendPhase = false;
        AsyncNodeBatcher batcher = null;
        long currentGen = 0L;
        try {
            final WarmReplicaReadSettings.TtlState ttlState = settings.getTtlState();
            final long ttlNanos = ttlState.ttl().nanos();
            if (lifecycle.started() == false || ttlNanos <= 0L || isCurrentNodeIncarnation(node.getId(), node.getEphemeralId()) == false) {
                return;
            }
            currentGen = ttlState.enablementGeneration();
            final long currentEpoch = lifecycleEpoch;
            final long dispatchNow = nanoTime.getAsLong();
            while (validatedIdx < nodeTargets.size()) {
                final ClaimedAsyncTarget entry = nodeTargets.get(validatedIdx);
                if (isValidForDispatch(entry, dispatchNow, currentGen, currentEpoch) == false) {
                    validatedIdx++;
                    releaseUnsentTarget(entry);
                } else {
                    if (validTargets == null) {
                        validTargets = new ArrayList<>(nodeTargets.size() - validatedIdx);
                    }
                    validTargets.add(entry);
                    validatedIdx++;
                }
            }
            if (validTargets == null) {
                return;
            }
            batcher = asyncNodeBatchers.get(node.getId());
            if (batcher == null
                || batcher.closed
                || batcher.lifecycleEpoch != currentEpoch
                || lifecycleEpoch != currentEpoch
                || Objects.equals(batcher.ephemeralId, node.getEphemeralId()) == false) {
                return;
            }
            reachedSendPhase = true;
            if (validTargets.size() > MAX_ASYNC_COALESCE_BATCH_SIZE) {
                validTargets = prioritizeDeferredOverflowTargets(batcher, validTargets);
            }
            final AsyncNodeBatcher targetBatcher = batcher;
            final List<ClaimedAsyncTarget> targetsToSend = validTargets;
            final long dispatchGen = currentGen;
            final long dispatchEpoch = currentEpoch;
            runInSystemContextWithoutTask(
                () -> dispatchValidatedBatches(node, targetBatcher, targetsToSend, dispatchGen, dispatchEpoch, handedOff, sentProbe)
            );
        } catch (RuntimeException e) {
            logger.debug("async warm eligibility batch dispatch failed", e);
        } finally {
            if (reachedSendPhase == false) {
                if (validTargets != null) {
                    releaseUnsentTargets(validTargets);
                }
                for (int i = validatedIdx; i < nodeTargets.size(); i++) {
                    releaseUnsentTarget(nodeTargets.get(i));
                }
            } else {
                for (int i = handedOff[0]; i < validTargets.size(); i++) {
                    releaseUnsentTarget(validTargets.get(i));
                }
                final WarmReplicaReadSettings.TtlState postState = settings.getTtlState();
                final boolean recordRemainder = handedOff[0] < validTargets.size()
                    && batcher.closed == false
                    && batcher.lifecycleEpoch == lifecycleEpoch
                    && postState.ttl().nanos() > 0L
                    && postState.enablementGeneration() == currentGen
                    && (sentProbe[0] || isNodeHealthBackedOff(batcher, nanoTime.getAsLong(), currentGen) == false);
                updateDeferredOverflowHint(batcher, validTargets, handedOff[0], recordRemainder);
            }
        }
    }

    private void dispatchValidatedBatches(
        DiscoveryNode node,
        AsyncNodeBatcher batcher,
        List<ClaimedAsyncTarget> validTargets,
        long currentGen,
        long currentEpoch,
        int[] handedOff,
        boolean[] sentProbe
    ) {
        for (int offset = 0; offset < validTargets.size(); offset += MAX_ASYNC_COALESCE_BATCH_SIZE) {
            final WarmReplicaReadSettings.TtlState curState = settings.getTtlState();
            if (lifecycle.started() == false
                || lifecycleEpoch != currentEpoch
                || curState.ttl().nanos() <= 0L
                || curState.enablementGeneration() != currentGen) {
                break;
            }
            final int end = Math.min(offset + MAX_ASYNC_COALESCE_BATCH_SIZE, validTargets.size());
            final List<ClaimedAsyncTarget> batch = offset == 0 && end == validTargets.size()
                ? validTargets
                : List.copyOf(validTargets.subList(offset, end));
            final List<ShardId> shardIds = new ArrayList<>(batch.size());
            for (int j = 0; j < batch.size(); j++) {
                shardIds.add(batch.get(j).target.shardId);
            }
            final DispatchPermit permit = tryAcquireBatchDispatchPermit(batcher, nanoTime.getAsLong(), currentGen, currentEpoch);
            if (permit == null) {
                break;
            }
            handedOff[0] = end;
            if (permit.probe) {
                sentProbe[0] = true;
            }
            sendAsyncRefreshBatch(node, batch, shardIds, permit);
            if (permit.probe) {
                // During half-open recovery, send at most one bounded batch and release any remainder.
                break;
            }
        }
    }

    /**
     * Reorders already-validated targets so shards previously deferred by the per-node in-flight cap
     * are admitted first in FIFO order, preventing tail starvation for wide searches. When the 4,096-entry
     * hint set is saturated, remaining untracked targets are rotated randomly so even searches exceeding
     * the cap avoid deterministic repeating admission cycles.
     */
    private static List<ClaimedAsyncTarget> prioritizeDeferredOverflowTargets(
        AsyncNodeBatcher batcher,
        List<ClaimedAsyncTarget> validTargets
    ) {
        final Map<ShardId, ClaimedAsyncTarget> byShard = HashMap.newHashMap(validTargets.size());
        for (int i = 0; i < validTargets.size(); i++) {
            final ClaimedAsyncTarget entry = validTargets.get(i);
            byShard.put(entry.target.shardId, entry);
        }
        final List<ClaimedAsyncTarget> ordered = new ArrayList<>(validTargets.size());
        final boolean saturated;
        synchronized (batcher) {
            if (batcher.deferredOverflowShards.isEmpty()) {
                return validTargets;
            }
            saturated = batcher.deferredOverflowShards.size() >= MAX_DEFERRED_OVERFLOW_SHARDS;
            for (ShardId deferredSid : batcher.deferredOverflowShards) {
                final ClaimedAsyncTarget match = byShard.remove(deferredSid);
                if (match != null) {
                    ordered.add(match);
                }
            }
        }
        if (ordered.isEmpty() && saturated == false) {
            return validTargets;
        }
        final List<ClaimedAsyncTarget> remaining = new ArrayList<>(byShard.size());
        for (int i = 0; i < validTargets.size(); i++) {
            final ClaimedAsyncTarget entry = validTargets.get(i);
            if (byShard.containsKey(entry.target.shardId)) {
                remaining.add(entry);
            }
        }
        if (saturated && remaining.size() > 1) {
            final int start = Randomness.get().nextInt(remaining.size());
            for (int i = 0; i < remaining.size(); i++) {
                ordered.add(remaining.get((start + i) % remaining.size()));
            }
        } else {
            ordered.addAll(remaining);
        }
        return ordered;
    }

    private static void updateDeferredOverflowHint(
        AsyncNodeBatcher batcher,
        List<ClaimedAsyncTarget> targets,
        int admittedCount,
        boolean recordRemainder
    ) {
        synchronized (batcher) {
            if (admittedCount > 0 && batcher.deferredOverflowShards.isEmpty() == false) {
                for (int i = 0; i < admittedCount; i++) {
                    batcher.deferredOverflowShards.remove(targets.get(i).target.shardId);
                }
            }
            if (recordRemainder && batcher.closed == false) {
                for (int i = admittedCount; i < targets.size(); i++) {
                    if (batcher.deferredOverflowShards.size() >= MAX_DEFERRED_OVERFLOW_SHARDS) {
                        // Preserve oldest waiting shards; untracked excess rotates randomly on next dispatch.
                        break;
                    }
                    batcher.deferredOverflowShards.add(targets.get(i).target.shardId);
                }
            }
        }
    }

    private void releaseAsyncRefreshInFlight(List<ClaimedAsyncTarget> batch) {
        for (int i = 0; i < batch.size(); i++) {
            final ClaimedAsyncTarget entry = batch.get(i);
            asyncRefreshInFlight.remove(entry.target.shardId, entry.token);
        }
    }

    private void releaseUnsentTarget(ClaimedAsyncTarget entry) {
        asyncRefreshInFlight.remove(entry.target.shardId, entry.token);
        if (entry.target.refreshAheadEntry != null) {
            entry.target.refreshAheadEntry.resetRefreshAhead();
        }
    }

    private void releaseUnsentTargets(List<ClaimedAsyncTarget> targets) {
        for (int i = 0; i < targets.size(); i++) {
            releaseUnsentTarget(targets.get(i));
        }
    }

    private void sendAsyncRefreshBatch(DiscoveryNode node, List<ClaimedAsyncTarget> batch, List<ShardId> shardIds, DispatchPermit permit) {
        final AtomicBoolean permitCompleted = new AtomicBoolean(false);
        ActionListener<GetEligibleCopiesResponse> listener = null;
        try {
            final long sendStartNanos = nanoTime.getAsLong();
            listener = ActionListener.notifyOnce(ActionListener.runAfter(new ActionListener<>() {
                @Override
                public void onResponse(GetEligibleCopiesResponse response) {
                    boolean timely = false;
                    try {
                        timely = applyAsyncRefreshResponse(node, batch, response.getEligibleByShard(), sendStartNanos);
                    } catch (RuntimeException e) {
                        // Isolate local callback errors so they are not miscounted as transport failures.
                        logger.debug("failed to apply async warm eligibility response", e);
                    }
                    completeBatchPermitOnce(permit, permitCompleted, timely ? PermitOutcome.TIMELY_SUCCESS : PermitOutcome.LATE_OR_ABORTED);
                }

                @Override
                public void onFailure(Exception ex) {
                    completeBatchPermitOnce(permit, permitCompleted, PermitOutcome.FAILURE);
                    eligibilityRpcFailures.add(1.0);
                    try {
                        // Record a short per-shard negative cooldown (without clobbering unexpired positive
                        // entries) so fast-failing primaries do not trigger tight-loop retries.
                        applyAsyncRefreshResponse(node, batch, Collections.emptyMap(), sendStartNanos);
                    } catch (RuntimeException e) {
                        logger.debug("failed to record negative warm eligibility cooldown", e);
                    }
                    logger.debug(
                        () -> new ParameterizedMessage(
                            "async warm eligibility refresh failed for node [{}] shards {}",
                            node.getId(),
                            shardIds
                        ),
                        ex
                    );
                }
            }, () -> {
                try {
                    completeBatchPermitOnce(permit, permitCompleted, PermitOutcome.LATE_OR_ABORTED);
                } finally {
                    releaseAsyncRefreshInFlight(batch);
                }
            }));
            eligibilityRpcsSent.add(1.0);
            transportService.sendRequest(
                node,
                SegmentReplicationSourceService.Actions.GET_ELIGIBLE_COPIES,
                new GetEligibleCopiesRequest(shardIds),
                ASYNC_REFRESH_OPTIONS,
                new ActionListenerResponseHandler<>(listener, GetEligibleCopiesResponse::new, ThreadPool.Names.SAME)
            );
        } catch (Exception e) {
            if (listener != null) {
                listener.onFailure(e);
            } else {
                try {
                    completeBatchPermitOnce(permit, permitCompleted, PermitOutcome.LATE_OR_ABORTED);
                } finally {
                    releaseUnsentTargets(batch);
                }
            }
        } catch (Error err) {
            try {
                completeBatchPermitOnce(permit, permitCompleted, PermitOutcome.LATE_OR_ABORTED);
            } finally {
                releaseAsyncRefreshInFlight(batch);
            }
            throw err;
        }
    }

    private boolean applyAsyncRefreshResponse(
        DiscoveryNode sourceNode,
        List<ClaimedAsyncTarget> targets,
        @Nullable Map<ShardId, Set<String>> eligibleByShard,
        long sendStartNanos
    ) {
        final WarmReplicaReadSettings.TtlState ttlState = settings.getTtlState();
        final long ttlNanos = ttlState.ttl().nanos();
        if (lifecycle.started() == false || ttlNanos <= 0L || clusterService.isStateInitialised() == false) {
            return false;
        }
        final String sourceNodeId = sourceNode.getId();
        final String sourceEphemeralId = sourceNode.getEphemeralId();
        final long currentGen = ttlState.enablementGeneration();
        final long currentEpoch = lifecycleEpoch;
        final long now = nanoTime.getAsLong();
        // Anchor positive expiry conservatively to sendStartNanos (<= actual primary sample time) so
        // delayed responses never extend stale eligibility past TTL; past-TTL responses store only a short
        // negative cooldown without overwriting unexpired positive entries.
        final boolean timely = (sendStartNanos + ttlNanos) - now > 0L;
        final ClusterState state = clusterService.state();
        final DiscoveryNode currentSourceNode = state.nodes().get(sourceNodeId);
        if (currentSourceNode == null || Objects.equals(currentSourceNode.getEphemeralId(), sourceEphemeralId) == false) {
            return false;
        }
        boolean anyCurrentGen = false;
        for (int i = 0; i < targets.size(); i++) {
            final ClaimedAsyncTarget claimedTarget = targets.get(i);
            final long targetGen = claimedTarget.token.enablementGeneration;
            if (targetGen != currentGen || claimedTarget.token.lifecycleEpoch != currentEpoch) {
                continue;
            }
            anyCurrentGen = true;
            final AsyncRefreshTarget target = claimedTarget.target;
            if (Objects.equals(sourceEphemeralId, target.primaryNode.getEphemeralId()) == false) {
                continue;
            }
            final ShardId shardId = target.shardId;
            final IndexMetadata indexMetadata = state.metadata().index(shardId.getIndex());
            if (isServingShard(indexMetadata, shardId.id()) == false || indexMetadata.getSettingsVersion() != target.settingsVersion) {
                continue;
            }
            final ShardRouting primary = primaryShard(state, shardId);
            if (primary == null
                || primary.active() == false
                || primary.allocationId() == null
                || sourceNodeId.equals(primary.currentNodeId()) == false) {
                continue;
            }
            final long currentPrimaryTerm = indexMetadata.primaryTerm(shardId.id());
            final String primaryAllocId = primary.allocationId().getId();
            if (currentPrimaryTerm != target.primaryTerm || target.primaryAllocationId.equals(primaryAllocId) == false) {
                continue;
            }
            final Set<String> eligible = eligibleByShard == null ? null : eligibleByShard.get(shardId);
            final CachedEntry[] publishedHolder = new CachedEntry[1];
            cache.compute(
                shardId,
                (sid, previous) -> computePublishedEntry(
                    sid,
                    previous,
                    claimedTarget,
                    currentEpoch,
                    targetGen,
                    currentPrimaryTerm,
                    target.settingsVersion,
                    primaryAllocId,
                    sourceNodeId,
                    sourceEphemeralId,
                    sendStartNanos,
                    eligible,
                    publishedHolder
                )
            );
            if (publishedHolder[0] != null) {
                final WarmReplicaReadSettings.TtlState postState = settings.getTtlState();
                if (lifecycle.started() == false
                    || lifecycleEpoch != currentEpoch
                    || postState.ttl().nanos() <= 0L
                    || postState.enablementGeneration() != targetGen
                    || (clusterService.isStateInitialised() && isStale(clusterService.state(), shardId, publishedHolder[0]))) {
                    cache.remove(shardId, publishedHolder[0]);
                }
            }
        }
        return timely && anyCurrentGen;
    }

    @Nullable
    private CachedEntry computePublishedEntry(
        ShardId sid,
        @Nullable CachedEntry previous,
        ClaimedAsyncTarget claimedTarget,
        long targetEpoch,
        long targetGen,
        long currentPrimaryTerm,
        long targetSettingsVersion,
        String primaryAllocId,
        String sourceNodeId,
        @Nullable String sourceEphemeralId,
        long sendStartNanos,
        @Nullable Set<String> eligible,
        CachedEntry[] publishedHolder
    ) {
        final WarmReplicaReadSettings.TtlState computeState = settings.getTtlState();
        final long computeTtlNanos = computeState.ttl().nanos();
        if (lifecycle.started() == false
            || lifecycleEpoch != targetEpoch
            || computeTtlNanos <= 0L
            || computeState.enablementGeneration() != targetGen) {
            return previous;
        }
        final AsyncInFlightToken activeToken = asyncRefreshInFlight.get(sid);
        if (activeToken != null && activeToken != claimedTarget.token) {
            return previous;
        }
        final long computeNow = nanoTime.getAsLong();
        final long computeNewExpiryNanos = sendStartNanos + computeTtlNanos;
        final boolean computeTimely = computeNewExpiryNanos - computeNow > 0L;
        final boolean validPositive = computeTimely && eligible != null && eligible.contains(primaryAllocId);
        final Set<String> toStore = validPositive ? Set.copyOf(eligible) : Collections.emptySet();
        final long computeNegCooldownTtl = Math.min(EMPTY_RESPONSE_COOLDOWN_NANOS, computeTtlNanos);
        final long computeNegCooldownExpiry = computeTimely && (computeNow + computeNegCooldownTtl) - computeNewExpiryNanos > 0L
            ? computeNewExpiryNanos
            : (computeNow + computeNegCooldownTtl);
        boolean sameIncarnation = false;
        if (previous != null && previous.enablementGeneration == targetGen) {
            if (currentPrimaryTerm < previous.primaryTerm || targetSettingsVersion < previous.settingsVersion) {
                return previous;
            }
            if (previous.primaryTerm == currentPrimaryTerm
                && previous.settingsVersion == targetSettingsVersion
                && previous.sampleNanos - sendStartNanos > 0L) {
                return previous;
            }
            sameIncarnation = previous.primaryTerm == currentPrimaryTerm
                && previous.settingsVersion == targetSettingsVersion
                && primaryAllocId.equals(previous.primaryAllocationId)
                && sourceNodeId.equals(previous.primaryNodeId)
                && Objects.equals(sourceEphemeralId, previous.primaryEphemeralId);
            if (sameIncarnation && validPositive == false && previous.eligibleAllocationIds.isEmpty() == false) {
                if (effectiveExpiryNanos(previous, computeTtlNanos) - computeNow > 0L) {
                    return previous;
                }
            }
        }
        final long expiryToStore = validPositive ? computeNewExpiryNanos : computeNegCooldownExpiry;
        if (sameIncarnation
            && previous.eligibleAllocationIds.equals(toStore)
            && expiryToStore - effectiveExpiryNanos(previous, computeTtlNanos) <= 0L) {
            return previous;
        }
        final CachedEntry next = new CachedEntry(
            targetGen,
            currentPrimaryTerm,
            targetSettingsVersion,
            primaryAllocId,
            sourceNodeId,
            sourceEphemeralId,
            sendStartNanos,
            toStore,
            expiryToStore
        );
        publishedHolder[0] = next;
        return next;
    }

    // Package-private for testing.
    int totalInFlightRpcs() {
        int total = 0;
        for (AsyncNodeBatcher batcher : asyncNodeBatchers.values()) {
            total += batcher.inFlightRpcs;
        }
        return total;
    }

    // Package-private for testing.
    int deferredOverflowCount() {
        int total = 0;
        for (AsyncNodeBatcher batcher : asyncNodeBatchers.values()) {
            synchronized (batcher) {
                total += batcher.deferredOverflowShards.size();
            }
        }
        return total;
    }

    // Package-private for testing.
    int cachedEntryCount() {
        return cache.size();
    }

    // Package-private for testing.
    int asyncRefreshInFlightCount() {
        final long now = nanoTime.getAsLong();
        int active = 0;
        for (AsyncInFlightToken token : asyncRefreshInFlight.values()) {
            if (token.deadlineNanos - now > 0L) {
                active++;
            }
        }
        return active;
    }

    // Package-private for testing.
    int asyncNodeBatcherCount() {
        return asyncNodeBatchers.size();
    }

    private static IndexShardRoutingTable shardRoutingTable(ClusterState state, ShardId shardId) {
        final IndexRoutingTable indexRouting = state.routingTable().index(shardId.getIndexName());
        return indexRouting == null ? null : indexRouting.shard(shardId.id());
    }

    private static ShardRouting primaryShard(ClusterState state, ShardId shardId) {
        final IndexShardRoutingTable shardTable = shardRoutingTable(state, shardId);
        return shardTable == null ? null : shardTable.primaryShard();
    }

    private record AsyncRefreshTarget(ShardId shardId, DiscoveryNode primaryNode, @Nullable CachedEntry refreshAheadEntry, long primaryTerm,
        long settingsVersion, String primaryAllocationId) {
    }

    private record ClaimedAsyncTarget(AsyncRefreshTarget target, AsyncInFlightToken token) {
    }

    /**
     * Reference-identity, incarnation-aware single-flight token so failover/relocation/settings changes
     * replace obsolete tokens immediately while late callbacks can never compare-remove a replacement.
     */
    private static final class AsyncInFlightToken {
        private final long lifecycleEpoch;
        private final long enablementGeneration;
        private final long deadlineNanos;
        private final long primaryTerm;
        private final long settingsVersion;
        private final String primaryAllocationId;
        private final String primaryNodeId;
        private final @Nullable String ephemeralId;

        private AsyncInFlightToken(
            long lifecycleEpoch,
            long enablementGeneration,
            long deadlineNanos,
            long primaryTerm,
            long settingsVersion,
            String primaryAllocationId,
            String primaryNodeId,
            @Nullable String ephemeralId
        ) {
            this.lifecycleEpoch = lifecycleEpoch;
            this.enablementGeneration = enablementGeneration;
            this.deadlineNanos = deadlineNanos;
            this.primaryTerm = primaryTerm;
            this.settingsVersion = settingsVersion;
            this.primaryAllocationId = primaryAllocationId;
            this.primaryNodeId = primaryNodeId;
            this.ephemeralId = ephemeralId;
        }

        private boolean matches(
            long now,
            long enablementGen,
            long term,
            long settingsVer,
            String primaryAllocId,
            DiscoveryNode primaryNode
        ) {
            return enablementGeneration == enablementGen
                && deadlineNanos - now > 0L
                && primaryTerm == term
                && settingsVersion == settingsVer
                && primaryAllocationId.equals(primaryAllocId)
                && primaryNodeId.equals(primaryNode.getId())
                && Objects.equals(ephemeralId, primaryNode.getEphemeralId());
        }
    }

    private boolean isNodeBackedOff(DiscoveryNode node, long now, long currentGen) {
        final AsyncNodeBatcher batcher = asyncNodeBatchers.get(node.getId());
        if (batcher == null || batcher.closed || Objects.equals(batcher.ephemeralId, node.getEphemeralId()) == false) {
            return false;
        }
        if (batcher.inFlightRpcs >= MAX_IN_FLIGHT_RPCS_PER_NODE) {
            return true;
        }
        return isNodeHealthBackedOff(batcher, now, currentGen);
    }

    private static boolean isNodeHealthBackedOff(AsyncNodeBatcher batcher, long now, long currentGen) {
        final NodeHealth health = batcher.health;
        if (health.enablementGen < currentGen) {
            return false;
        }
        if (health.enablementGen > currentGen) {
            return true;
        }
        if (health.probeInFlight) {
            return true;
        }
        return health.hasBackoff && health.backoffUntilNanos - now > 0L;
    }

    private static long computeNodeBackoffNanos(int failures, long ttlNanos) {
        final int shift = Math.min(Math.max(0, failures - NODE_FAILURE_BACKOFF_THRESHOLD), 2);
        final long baseNanos = Math.max(Math.max(0L, ttlNanos), MIN_NODE_BACKOFF_NANOS);
        return Math.min(ASYNC_REFRESH_TIMEOUT_NANOS, baseNanos > Long.MAX_VALUE >>> shift ? Long.MAX_VALUE : baseNanos << shift);
    }

    /**
     * Atomically acquires an in-flight RPC slot and validates node health / single-probe ownership under
     * {@code synchronized (batcher)}.
     */
    @Nullable
    private DispatchPermit tryAcquireBatchDispatchPermit(AsyncNodeBatcher batcher, long now, long currentGen, long currentEpoch) {
        synchronized (batcher) {
            if (batcher.closed
                || batcher.lifecycleEpoch != currentEpoch
                || lifecycleEpoch != currentEpoch
                || batcher.inFlightRpcs >= MAX_IN_FLIGHT_RPCS_PER_NODE) {
                return null;
            }
            NodeHealth cur = batcher.health;
            if (cur.enablementGen > currentGen) {
                return null;
            }
            if (cur.enablementGen < currentGen) {
                cur = NodeHealth.healthy(currentGen, cur.recoveryEpoch + 1L);
                batcher.health = cur;
                batcher.inFlightRpcs++;
                return new DispatchPermit(batcher, currentEpoch, currentGen, cur.recoveryEpoch, false);
            }
            if (cur.probeInFlight) {
                return null;
            }
            if (cur.hasBackoff == false) {
                batcher.inFlightRpcs++;
                return new DispatchPermit(batcher, currentEpoch, currentGen, cur.recoveryEpoch, false);
            }
            if (cur.backoffUntilNanos - now > 0L) {
                return null;
            }
            batcher.health = new NodeHealth(
                cur.enablementGen,
                cur.recoveryEpoch,
                cur.consecutiveFailures,
                true,
                cur.backoffUntilNanos,
                true
            );
            batcher.inFlightRpcs++;
            return new DispatchPermit(batcher, currentEpoch, currentGen, cur.recoveryEpoch, true);
        }
    }

    private enum PermitOutcome {
        TIMELY_SUCCESS,
        LATE_OR_ABORTED,
        FAILURE
    }

    private void completeBatchPermitOnce(DispatchPermit permit, AtomicBoolean completedFlag, PermitOutcome outcome) {
        if (completedFlag.compareAndSet(false, true) == false) {
            return;
        }
        final WarmReplicaReadSettings.TtlState ttlState = settings.getTtlState();
        final long ttlNanos = ttlState.ttl().nanos();
        final boolean liveGen = lifecycle.started()
            && lifecycleEpoch == permit.lifecycleEpoch
            && ttlNanos > 0L
            && ttlState.enablementGeneration() == permit.sendGen;
        final AsyncNodeBatcher batcher = permit.batcher;
        synchronized (batcher) {
            batcher.inFlightRpcs--;
            if (liveGen == false || batcher.closed || batcher.lifecycleEpoch != permit.lifecycleEpoch) {
                return;
            }
            final NodeHealth cur = batcher.health;
            if (cur.enablementGen != permit.sendGen || cur.recoveryEpoch != permit.recoveryEpoch) {
                return;
            }
            if (cur.probeInFlight && permit.probe == false) {
                return;
            }
            switch (outcome) {
                case TIMELY_SUCCESS:
                    if (cur.consecutiveFailures != 0 || cur.hasBackoff || cur.probeInFlight) {
                        batcher.health = NodeHealth.healthy(permit.sendGen, cur.recoveryEpoch + 1L);
                    }
                    break;
                case LATE_OR_ABORTED:
                    if (permit.probe && cur.probeInFlight) {
                        final long nextUntil = nanoTime.getAsLong() + computeNodeBackoffNanos(
                            Math.max(cur.consecutiveFailures, NODE_FAILURE_BACKOFF_THRESHOLD),
                            ttlNanos
                        );
                        batcher.health = new NodeHealth(
                            cur.enablementGen,
                            cur.recoveryEpoch,
                            cur.consecutiveFailures,
                            true,
                            nextUntil,
                            false
                        );
                    }
                    break;
                case FAILURE:
                    final int failures = cur.consecutiveFailures + 1;
                    boolean nextHasBackoff = cur.hasBackoff;
                    long nextUntil = cur.backoffUntilNanos;
                    if (failures >= NODE_FAILURE_BACKOFF_THRESHOLD) {
                        final long candidate = nanoTime.getAsLong() + computeNodeBackoffNanos(failures, ttlNanos);
                        nextHasBackoff = true;
                        if (permit.probe || cur.hasBackoff == false || cur.backoffUntilNanos - candidate < 0L) {
                            nextUntil = candidate;
                        }
                    }
                    batcher.health = new NodeHealth(
                        cur.enablementGen,
                        cur.recoveryEpoch,
                        failures,
                        nextHasBackoff,
                        nextUntil,
                        permit.probe ? false : cur.probeInFlight
                    );
                    break;
            }
        }
    }

    private record NodeHealth(long enablementGen, long recoveryEpoch, int consecutiveFailures, boolean hasBackoff, long backoffUntilNanos,
        boolean probeInFlight) {
        private static NodeHealth healthy(long enablementGen, long recoveryEpoch) {
            return new NodeHealth(enablementGen, recoveryEpoch, 0, false, 0L, false);
        }
    }

    private record DispatchPermit(AsyncNodeBatcher batcher, long lifecycleEpoch, long sendGen, long recoveryEpoch, boolean probe) {
    }

    /**
     * Per-remote-primary-node coalescing batcher and health tracker.
     *
     * <p>Locking invariant: {@code synchronized (batcher)} guards only in-memory batcher state and is NEVER
     * held across {@code transportService.sendRequest}, {@code cache.compute}, {@code asyncRefreshInFlight}
     * updates, {@code timer.cancel()}, or {@code threadPool.schedule()}. Volatile {@code inFlightRpcs} and
     * immutable {@code health} snapshots allow lock-free pre-checks on cache misses.
     */
    private static final class AsyncNodeBatcher {
        final String ephemeralId;
        final long lifecycleEpoch;
        DiscoveryNode node;
        long lastSendNanos;
        boolean hasSent;
        boolean scheduled;
        volatile boolean closed;
        long scheduleGen;
        @Nullable
        Scheduler.ScheduledCancellable timer;
        final List<ClaimedAsyncTarget> pending = new ArrayList<>(8);
        final LinkedHashSet<ShardId> deferredOverflowShards = new LinkedHashSet<>();
        volatile int inFlightRpcs;
        volatile NodeHealth health;

        AsyncNodeBatcher(DiscoveryNode node, long lifecycleEpoch, long initialGen) {
            this.ephemeralId = node.getEphemeralId();
            this.lifecycleEpoch = lifecycleEpoch;
            this.node = node;
            this.health = NodeHealth.healthy(initialGen, 0L);
        }
    }

    /**
     * A cached eligible set for one shard. Enablement generation, primary term, settings version, primary
     * allocation ID, and primary node incarnation guard against kill-switch cycles, failover, setting
     * toggles, relocation, and node restarts. {@code refreshAheadStarted} ensures at most one caller
     * triggers proactive refresh-ahead before expiry.
     */
    private static final class CachedEntry {
        private final long enablementGeneration;
        private final long primaryTerm;
        private final long settingsVersion;
        private final String primaryAllocationId;
        private final String primaryNodeId;
        private final @Nullable String primaryEphemeralId;
        private final long sampleNanos;
        private final Set<String> eligibleAllocationIds;
        private final long expiryNanos;
        private final AtomicBoolean refreshAheadStarted = new AtomicBoolean();

        private CachedEntry(
            long enablementGeneration,
            long primaryTerm,
            long settingsVersion,
            String primaryAllocationId,
            String primaryNodeId,
            @Nullable String primaryEphemeralId,
            long sampleNanos,
            Set<String> eligibleAllocationIds,
            long expiryNanos
        ) {
            this.enablementGeneration = enablementGeneration;
            this.primaryTerm = primaryTerm;
            this.settingsVersion = settingsVersion;
            this.primaryAllocationId = primaryAllocationId;
            this.primaryNodeId = primaryNodeId;
            this.primaryEphemeralId = primaryEphemeralId;
            this.sampleNanos = sampleNanos;
            this.eligibleAllocationIds = eligibleAllocationIds;
            this.expiryNanos = expiryNanos;
        }

        private boolean isRefreshAheadStarted() {
            return refreshAheadStarted.get();
        }

        private boolean tryClaimRefreshAhead() {
            return refreshAheadStarted.compareAndSet(false, true);
        }

        private void resetRefreshAhead() {
            refreshAheadStarted.set(false);
        }
    }
}
