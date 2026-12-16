/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.indices.replication;

import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.transport.TransportResponse;

import java.io.IOException;
import java.util.Map;
import java.util.Set;

/**
 * Response to a {@link GetEligibleCopiesRequest}. Maps each shard the node answered for to the set of
 * eligible allocation ids (the primary plus caught-up in-sync replicas).
 *
 * @opensearch.internal
 */
public class GetEligibleCopiesResponse extends TransportResponse {

    private final Map<ShardId, Set<String>> eligibleByShard;

    public GetEligibleCopiesResponse(Map<ShardId, Set<String>> eligibleByShard) {
        this.eligibleByShard = eligibleByShard;
    }

    public GetEligibleCopiesResponse(StreamInput in) throws IOException {
        super(in);
        this.eligibleByShard = in.readMap(ShardId::new, i -> i.readSet(StreamInput::readString));
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeMap(eligibleByShard, (o, k) -> k.writeTo(o), (o, v) -> o.writeStringCollection(v));
    }

    public Map<ShardId, Set<String>> getEligibleByShard() {
        return eligibleByShard;
    }
}
