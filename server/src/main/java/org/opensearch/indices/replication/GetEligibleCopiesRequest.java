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
import org.opensearch.transport.TransportRequest;

import java.io.IOException;
import java.util.List;

/**
 * Batched coordinator-to-primary request asking a primary node which shard copies matched each listed
 * local primary's refresh checkpoint at sampling time (up to
 * {@link SegmentReplicationSourceService#MAX_SHARDS_PER_ELIGIBLE_REQUEST} shards per request).
 *
 * @opensearch.internal
 */
public class GetEligibleCopiesRequest extends TransportRequest {

    private final List<ShardId> shardIds;

    public GetEligibleCopiesRequest(List<ShardId> shardIds) {
        this.shardIds = shardIds;
    }

    public GetEligibleCopiesRequest(StreamInput in) throws IOException {
        super(in);
        this.shardIds = in.readList(ShardId::new);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeList(shardIds);
    }

    public List<ShardId> getShardIds() {
        return shardIds;
    }
}
