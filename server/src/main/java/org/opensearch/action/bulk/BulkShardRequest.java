/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/*
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.opensearch.action.bulk;

import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.RamUsageEstimator;
import org.opensearch.Version;
import org.opensearch.action.support.replication.ReplicatedWriteRequest;
import org.opensearch.action.support.replication.ReplicationRequest;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.mapper.MapperService;

import java.io.IOException;
import java.util.HashSet;
import java.util.Set;
import java.util.stream.Stream;

/**
 * A bulk shard request targeting a specific shard ID
 *
 * @opensearch.internal
 */
public class BulkShardRequest extends ReplicatedWriteRequest<BulkShardRequest> implements Accountable {

    private static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(BulkShardRequest.class);

    private final BulkItemRequest[] items;

    private long mappingVersionOnPrimary = UNSET_MAPPING_VERSION;

    public BulkShardRequest(StreamInput in) throws IOException {
        super(in);
        final ShardId itemShardId = shardId;
        items = in.readArray(i -> i.readOptionalWriteable(inpt -> new BulkItemRequest(itemShardId, inpt)), BulkItemRequest[]::new);
        if (in.getVersion().onOrAfter(Version.V_3_11_0)) {
            mappingVersionOnPrimary = in.readZLong();
        }
    }

    public BulkShardRequest(ShardId shardId, RefreshPolicy refreshPolicy, BulkItemRequest[] items) {
        super(shardId);
        this.items = items;
        setRefreshPolicy(refreshPolicy);
    }

    BulkShardRequest setPrimaryResponses(BulkItemResponse[] primaryResponses) {
        if (primaryResponses == null || primaryResponses.length != items.length) {
            throw new IllegalArgumentException("Primary responses must have same length as BulkItemRequests");
        }
        BulkItemRequest[] newRequests = new BulkItemRequest[items.length];
        for (int i = 0; i < items.length; i++) {
            BulkItemRequest request = items[i];
            if (request == null) {
                newRequests[i] = null;
            } else {
                newRequests[i] = new BulkItemRequest(request.id(), request.request(), primaryResponses[i]);
            }
        }
        BulkShardRequest bulkShardRequest = new BulkShardRequest(shardId, getRefreshPolicy(), newRequests);
        cloneProperties(bulkShardRequest);
        bulkShardRequest.mappingVersionOnPrimary = mappingVersionOnPrimary;
        return bulkShardRequest;
    }

    public BulkItemRequest[] items() {
        return items;
    }

    /**
     * The mapping version of the index on the primary after it has executed this request, or
     * {@link #UNSET_MAPPING_VERSION} if the primary did not set it.
     * <p>
     * A primary sets it for an index with {@link MapperService#INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING}. On such
     * an index the primary leaves out a dynamic field that does not fit the mapping. A replica cannot tell that from the
     * request. It waits until it has applied this mapping version, and then leaves out every field that is not mapped.
     */
    public long mappingVersionOnPrimary() {
        return mappingVersionOnPrimary;
    }

    public void mappingVersionOnPrimary(long mappingVersionOnPrimary) {
        this.mappingVersionOnPrimary = mappingVersionOnPrimary;
    }

    @Override
    public String[] indices() {
        // TODO: The following comment was possibly true on Elasticsearch, but it is not
        // true on OpenSearch. Authorization also works with index names if an alias
        // grants privileges for that particular index name.
        // Thus, question: Shall we change this?
        // A bulk shard request encapsulates items targeted at a specific shard of an index.
        // However, items could be targeting aliases of the index, so the bulk request although
        // targeting a single concrete index shard might do so using several alias names.
        // These alias names have to be exposed by this method because authorization works with
        // aliases too, specifically, the item's target alias can be authorized but the concrete
        // index might not be.
        Set<String> indices = new HashSet<>(1);
        for (BulkItemRequest item : items) {
            if (item != null) {
                indices.add(item.index());
            }
        }
        return indices.toArray(new String[0]);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeArray((o, item) -> {
            if (item != null) {
                o.writeBoolean(true);
                item.writeThin(o);
            } else {
                o.writeBoolean(false);
            }
        }, items);
        if (out.getVersion().onOrAfter(Version.V_3_11_0)) {
            out.writeZLong(mappingVersionOnPrimary);
        }
    }

    @Override
    public String toString() {
        // This is included in error messages so we'll try to make it somewhat user friendly.
        StringBuilder b = new StringBuilder("BulkShardRequest [");
        b.append(shardId).append("] containing [");
        if (items.length > 1) {
            b.append(items.length).append("] requests");
        } else {
            b.append(items[0].request()).append("]");
        }

        switch (getRefreshPolicy()) {
            case IMMEDIATE:
                b.append(" and a refresh");
                break;
            case WAIT_UNTIL:
                b.append(" blocking until refresh");
                break;
            case NONE:
                break;
        }
        return b.toString();
    }

    @Override
    public String getDescription() {
        final StringBuilder stringBuilder = new StringBuilder().append("requests[").append(items.length).append("], index").append(shardId);
        final RefreshPolicy refreshPolicy = getRefreshPolicy();
        if (refreshPolicy == RefreshPolicy.IMMEDIATE || refreshPolicy == RefreshPolicy.WAIT_UNTIL) {
            stringBuilder.append(", refresh[").append(refreshPolicy).append(']');
        }
        return stringBuilder.toString();
    }

    @Override
    protected BulkShardRequest routedBasedOnClusterVersion(long routedBasedOnClusterVersion) {
        return super.routedBasedOnClusterVersion(routedBasedOnClusterVersion);
    }

    @Override
    public void onRetry() {
        for (BulkItemRequest item : items) {
            if (item.request() instanceof ReplicationRequest) {
                // all replication requests need to be notified here as well to ie. make sure that internal optimizations are
                // disabled see IndexRequest#canHaveDuplicates()
                ((ReplicationRequest<?>) item.request()).onRetry();
            }
        }
    }

    @Override
    public long ramBytesUsed() {
        return SHALLOW_SIZE + Stream.of(items).mapToLong(Accountable::ramBytesUsed).sum();
    }
}
