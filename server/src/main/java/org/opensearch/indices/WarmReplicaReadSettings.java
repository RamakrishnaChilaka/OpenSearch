/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.indices;

import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Setting.Property;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;

/**
 * Coordinator settings for Writable Warm replica reads. This setting is node-scoped and dynamic.
 * Enablement is controlled per index by {@code index.warm.replica_reads.enabled}.
 *
 * @opensearch.internal
 */
public class WarmReplicaReadSettings {

    /**
     * Maximum TTL for the coordinator's cached eligible-copy snapshot. Bounds cached eligibility age at
     * routing time; replica-side checkpoint re-validation on search execution is not yet implemented.
     */
    public static final TimeValue MAX_ELIGIBLE_CACHE_TTL = TimeValue.timeValueHours(1);

    /**
     * TTL of the coordinator's cached eligible set. The default aligns with the default refresh interval.
     * Setting {@code 0} (e.g. {@code 0ms} or {@code 0s}) acts as a cluster-wide kill switch: it clears the
     * cache and routes warm shards via upstream {@code PRIMARY_FIRST} with zero eligibility RPCs.
     */
    public static final Setting<TimeValue> WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL = Setting.timeSetting(
        "cluster.warm.replica_reads.eligible_cache_ttl",
        TimeValue.timeValueSeconds(1),
        TimeValue.ZERO,
        MAX_ELIGIBLE_CACHE_TTL,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Immutable atomic snapshot pairing the active cache TTL with its monotonic kill-switch generation.
     *
     * @opensearch.internal
     */
    public record TtlState(TimeValue ttl, long enablementGeneration) {
    }

    private volatile TtlState state;

    public WarmReplicaReadSettings(Settings settings, ClusterSettings clusterSettings) {
        this.state = new TtlState(WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL.get(settings), 0L);
        clusterSettings.addSettingsUpdateConsumer(WARM_REPLICA_READS_ELIGIBLE_CACHE_TTL, this::setEligibleCacheTtl);
    }

    /**
     * Returns the current immutable {@link TtlState} snapshot.
     */
    public TtlState getTtlState() {
        return state;
    }

    private void setEligibleCacheTtl(TimeValue eligibleCacheTtl) {
        // ClusterSettings.applySettings serializes settings consumer invocations.
        final TtlState previous = this.state;
        final long nextGeneration = eligibleCacheTtl.nanos() <= 0L ? previous.enablementGeneration() + 1L : previous.enablementGeneration();
        this.state = new TtlState(eligibleCacheTtl, nextGeneration);
    }
}
