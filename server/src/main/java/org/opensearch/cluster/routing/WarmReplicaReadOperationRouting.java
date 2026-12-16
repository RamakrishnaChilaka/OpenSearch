/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to this file be
 * licensed under the Apache-2.0 license or a compatible open source license.
 */

package org.opensearch.cluster.routing;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.apache.lucene.util.CollectionUtil;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.Nullable;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.core.index.Index;
import org.opensearch.indices.replication.WarmEligibilityService;
import org.opensearch.node.ResponseCollectorService;
import org.opensearch.search.slice.SliceBuilder;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * {@link OperationRouting} subclass that integrates synchronous, non-blocking Writable Warm replica reads
 * via {@link WarmEligibilityService} without adding warm replica-read logic to {@link OperationRouting}.
 *
 * <p>When warm replica reads are disabled (including {@code eligible_cache_ttl = 0} kill switch), when
 * explicit {@code preference}, awareness routing, weighted shard routing, or disabled Adaptive Replica
 * Selection applies, or when a request targets no {@code index.warm.replica_reads.enabled} index, routing
 * delegates directly to {@link OperationRouting#searchShards}. For mixed searches, non-warm indices still
 * delegate to {@link OperationRouting#searchShards} while warm-replica-read indices resolve eligible copies
 * via {@link WarmEligibilityService}.
 *
 * <p>Availability vs freshness policy: whenever a positive eligible set is returned (including primary-only
 * {@code {primary}}), the returned shard iterator contains only eligible copies so searches never fall back to a
 * known-stale replica on transient primary failure. On cache miss or when no eligible copy matches current routing,
 * routing falls through to {@code PRIMARY_FIRST}, trying the primary first while preserving replica failover
 * (consistent with default Writable Warm routing).
 *
 * @opensearch.internal
 */
public class WarmReplicaReadOperationRouting extends OperationRouting {

    private static final Logger logger = LogManager.getLogger(WarmReplicaReadOperationRouting.class);

    private final WarmEligibilityService warmEligibilityService;

    /**
     * Constructs a warm-replica-read-aware {@link OperationRouting} backed by {@link WarmEligibilityService}.
     */
    public WarmReplicaReadOperationRouting(
        Settings settings,
        ClusterSettings clusterSettings,
        WarmEligibilityService warmEligibilityService
    ) {
        super(settings, clusterSettings);
        this.warmEligibilityService = Objects.requireNonNull(warmEligibilityService, "warmEligibilityService must not be null");
    }

    @Override
    public GroupShardsIterator<ShardIterator> searchShards(
        ClusterState clusterState,
        String[] concreteIndices,
        @Nullable Map<String, Set<String>> routing,
        @Nullable String preference,
        @Nullable ResponseCollectorService collectorService,
        @Nullable Map<String, Long> nodeCounts,
        @Nullable SliceBuilder slice
    ) {
        if (warmEligibilityService.isEnabled() == false
            || isEligibleForWarmReplicaReads(clusterState, preference, collectorService) == false) {
            return super.searchShards(clusterState, concreteIndices, routing, preference, collectorService, nodeCounts, slice);
        }

        int warmCount = 0;
        for (int i = 0; i < concreteIndices.length; i++) {
            final IndexMetadata metadata = clusterState.metadata().index(concreteIndices[i]);
            if (metadata != null && metadata.isWarmReplicaReadsEnabled()) {
                warmCount++;
            }
        }
        if (warmCount == 0) {
            return super.searchShards(clusterState, concreteIndices, routing, preference, collectorService, nodeCounts, slice);
        }

        final String[] warmIndices;
        final String[] nonWarmIndices;
        if (warmCount == concreteIndices.length) {
            warmIndices = concreteIndices;
            nonWarmIndices = null;
        } else {
            warmIndices = new String[warmCount];
            nonWarmIndices = new String[concreteIndices.length - warmCount];
            int w = 0;
            int nw = 0;
            for (int i = 0; i < concreteIndices.length; i++) {
                final String index = concreteIndices[i];
                final IndexMetadata metadata = clusterState.metadata().index(index);
                if (metadata != null && metadata.isWarmReplicaReadsEnabled()) {
                    warmIndices[w++] = index;
                } else {
                    nonWarmIndices[nw++] = index;
                }
            }
        }

        final List<ShardIterator> allShardIterators = new ArrayList<>();
        if (nonWarmIndices != null) {
            final GroupShardsIterator<ShardIterator> nonWarmResult = super.searchShards(
                clusterState,
                nonWarmIndices,
                routing,
                preference,
                collectorService,
                nodeCounts,
                slice
            );
            for (ShardIterator it : nonWarmResult) {
                allShardIterators.add(it);
            }
        }

        final Set<IndexShardRoutingTable> warmShards = computeTargetedShards(clusterState, warmIndices, routing);
        final WarmEligibilityService.RefreshBatch refreshBatch = warmShards.size() > 1 ? warmEligibilityService.newRefreshBatch() : null;
        final Map<Index, List<ShardIterator>> warmShardIterators = new HashMap<>();
        try {
            for (IndexShardRoutingTable shard : warmShards) {
                final IndexMetadata indexMetadataForShard = indexMetadata(clusterState, shard.shardId().getIndexName());
                final ShardIterator iterator = resolveWarmShardIterator(
                    clusterState,
                    shard,
                    indexMetadataForShard,
                    collectorService,
                    nodeCounts,
                    refreshBatch
                );
                if (iterator != null) {
                    warmShardIterators.computeIfAbsent(iterator.shardId().getIndex(), k -> new ArrayList<>()).add(iterator);
                }
            }
        } finally {
            if (refreshBatch != null) {
                warmEligibilityService.triggerRefreshBatch(refreshBatch);
            }
        }

        if (slice != null) {
            for (List<ShardIterator> indexIterators : warmShardIterators.values()) {
                CollectionUtil.timSort(indexIterators);
                for (int i = 0; i < indexIterators.size(); i++) {
                    if (slice.shardMatches(i, indexIterators.size())) {
                        allShardIterators.add(indexIterators.get(i));
                    }
                }
            }
        } else {
            warmShardIterators.values().forEach(allShardIterators::addAll);
        }

        return GroupShardsIterator.sortAndCreate(allShardIterators);
    }

    private boolean isEligibleForWarmReplicaReads(
        ClusterState clusterState,
        @Nullable String preference,
        @Nullable ResponseCollectorService collectorService
    ) {
        return collectorService != null
            && (preference == null || preference.isEmpty())
            && FeatureFlags.isEnabled(FeatureFlags.WRITABLE_WARM_INDEX_SETTING)
            && ignoreAwarenessAttributes()
            && WeightedRoutingUtils.shouldPerformWeightedRouting(
                ignoreWeightedRouting(),
                clusterState.metadata().weightedRoutingMetadata()
            ) == false;
    }

    @Nullable
    private ShardIterator resolveWarmShardIterator(
        ClusterState clusterState,
        IndexShardRoutingTable shard,
        IndexMetadata indexMetadataForShard,
        ResponseCollectorService collectorService,
        @Nullable Map<String, Long> nodeCounts,
        @Nullable WarmEligibilityService.RefreshBatch refreshBatch
    ) {
        if (indexMetadataForShard.isRemoteSnapshot()) {
            return preferenceActiveShardIterator(
                shard,
                clusterState.nodes().getLocalNodeId(),
                clusterState.nodes(),
                Preference.PRIMARY.type(),
                collectorService,
                nodeCounts,
                clusterState.metadata().weightedRoutingMetadata()
            );
        }

        Set<String> eligibleAllocIds;
        try {
            eligibleAllocIds = warmEligibilityService.resolveEligible(shard, indexMetadataForShard, clusterState, refreshBatch);
        } catch (RuntimeException e) {
            logger.debug(
                () -> new ParameterizedMessage(
                    "warm replica-read eligibility lookup failed for shard [{}]; falling back to PRIMARY_FIRST",
                    shard.shardId()
                ),
                e
            );
            eligibleAllocIds = null;
        }
        if (eligibleAllocIds != null) {
            final boolean useArs = useAdaptiveReplicaSelection();
            final ShardIterator eligibleIterator = eligibleRankedShardIterator(
                shard,
                useArs ? collectorService : null,
                useArs ? nodeCounts : null,
                eligibleAllocIds
            );
            if (eligibleIterator.size() > 0) {
                return eligibleIterator;
            }
        }

        return preferenceActiveShardIterator(
            shard,
            clusterState.nodes().getLocalNodeId(),
            clusterState.nodes(),
            Preference.PRIMARY_FIRST.type(),
            collectorService,
            nodeCounts,
            clusterState.metadata().weightedRoutingMetadata()
        );
    }

    /**
     * Returns an ARS-ranked iterator restricted to eligible copies (including primary-only sets so lagging
     * replicas are never queried on transient primary failure).
     */
    static ShardIterator eligibleRankedShardIterator(
        IndexShardRoutingTable shard,
        @Nullable ResponseCollectorService collector,
        @Nullable Map<String, Long> nodeSearchCounts,
        Set<String> eligibleAllocIds
    ) {
        final List<ShardRouting> eligibleInitializing = filterByAllocationId(shard.getAllInitializingShards(), eligibleAllocIds);
        final List<ShardRouting> eligibleActive = filterByAllocationId(shard.activeShards(), eligibleAllocIds);
        if (eligibleInitializing.isEmpty()) {
            if (eligibleActive.size() <= 1) {
                return new PlainShardIterator(shard.shardId(), eligibleActive);
            }
            final int seed = shard.shuffler.nextSeed();
            return new PlainShardIterator(
                shard.shardId(),
                IndexShardRoutingTable.rankShardsAndUpdateStats(shard.shuffler.shuffle(eligibleActive, seed), collector, nodeSearchCounts)
            );
        }
        final int seed = shard.shuffler.nextSeed();
        final ArrayList<ShardRouting> ordered = new ArrayList<>(eligibleActive.size() + eligibleInitializing.size());
        ordered.addAll(
            IndexShardRoutingTable.rankShardsAndUpdateStats(shard.shuffler.shuffle(eligibleActive, seed), collector, nodeSearchCounts)
        );
        ordered.addAll(IndexShardRoutingTable.rankShardsAndUpdateStats(eligibleInitializing, collector, nodeSearchCounts));
        return new PlainShardIterator(shard.shardId(), ordered);
    }

    private static List<ShardRouting> filterByAllocationId(List<ShardRouting> shards, Set<String> eligibleAllocIds) {
        if (shards.isEmpty()) {
            return Collections.emptyList();
        }
        final List<ShardRouting> filtered = new ArrayList<>(shards.size());
        for (ShardRouting shard : shards) {
            if (shard.allocationId() != null && eligibleAllocIds.contains(shard.allocationId().getId())) {
                filtered.add(shard);
            }
        }
        return filtered;
    }
}
