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
 *    http://www.apache.org/licenses/LICENSE-2.0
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

package org.opensearch.search.profile;

import org.opensearch.Version;
import org.opensearch.common.annotation.PublicApi;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.common.io.stream.Writeable;
import org.opensearch.search.profile.aggregation.AggregationProfileShardResult;
import org.opensearch.search.profile.fetch.FetchProfileShardResult;
import org.opensearch.search.profile.query.QueryProfileShardResult;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Shard level profile results
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class ProfileShardResult implements Writeable {

    private final List<QueryProfileShardResult> queryProfileResults;

    private final AggregationProfileShardResult aggProfileShardResult;

    private final FetchProfileShardResult fetchProfileResult;

    private NetworkTime networkTime;

    private final long queryQueueWaitNanos;

    private final long fetchQueueWaitNanos;

    public ProfileShardResult(
        List<QueryProfileShardResult> queryProfileResults,
        AggregationProfileShardResult aggProfileShardResult,
        FetchProfileShardResult fetchProfileResult,
        NetworkTime networkTime
    ) {
        this(queryProfileResults, aggProfileShardResult, fetchProfileResult, networkTime, -1L, -1L);
    }

    public ProfileShardResult(
        List<QueryProfileShardResult> queryProfileResults,
        AggregationProfileShardResult aggProfileShardResult,
        FetchProfileShardResult fetchProfileResult,
        NetworkTime networkTime,
        long queryQueueWaitNanos,
        long fetchQueueWaitNanos
    ) {
        this.aggProfileShardResult = aggProfileShardResult;
        this.fetchProfileResult = fetchProfileResult;
        this.queryProfileResults = Collections.unmodifiableList(queryProfileResults);
        this.networkTime = networkTime;
        this.queryQueueWaitNanos = queryQueueWaitNanos;
        this.fetchQueueWaitNanos = fetchQueueWaitNanos;
    }

    /**
     * Constructor for backwards compatibility.
     * @deprecated Use {@link #ProfileShardResult(List, AggregationProfileShardResult, FetchProfileShardResult, NetworkTime)} instead
     */
    @Deprecated
    public ProfileShardResult(
        List<QueryProfileShardResult> queryProfileResults,
        AggregationProfileShardResult aggProfileShardResult,
        NetworkTime networkTime
    ) {
        this(queryProfileResults, aggProfileShardResult, new FetchProfileShardResult(Collections.emptyList()), networkTime);
    }

    public ProfileShardResult(StreamInput in) throws IOException {
        int profileSize = in.readVInt();
        List<QueryProfileShardResult> queryProfileResults = new ArrayList<>(profileSize);
        for (int i = 0; i < profileSize; i++) {
            QueryProfileShardResult result = new QueryProfileShardResult(in);
            queryProfileResults.add(result);
        }
        this.queryProfileResults = Collections.unmodifiableList(queryProfileResults);
        this.aggProfileShardResult = new AggregationProfileShardResult(in);
        if (in.getVersion().onOrAfter(Version.V_3_2_0)) {
            this.fetchProfileResult = new FetchProfileShardResult(in);
        } else {
            this.fetchProfileResult = new FetchProfileShardResult(Collections.emptyList());
        }
        this.networkTime = new NetworkTime(in);
        if (in.getVersion().onOrAfter(Version.V_3_11_0)) {
            this.queryQueueWaitNanos = in.readZLong();
            this.fetchQueueWaitNanos = in.readZLong();
        } else {
            this.queryQueueWaitNanos = -1L;
            this.fetchQueueWaitNanos = -1L;
        }
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeVInt(queryProfileResults.size());
        for (QueryProfileShardResult queryShardResult : queryProfileResults) {
            queryShardResult.writeTo(out);
        }
        aggProfileShardResult.writeTo(out);
        if (out.getVersion().onOrAfter(Version.V_3_2_0)) {
            fetchProfileResult.writeTo(out);
        }
        networkTime.writeTo(out);
        if (out.getVersion().onOrAfter(Version.V_3_11_0)) {
            out.writeZLong(queryQueueWaitNanos);
            out.writeZLong(fetchQueueWaitNanos);
        }
    }

    public List<QueryProfileShardResult> getQueryProfileResults() {
        return queryProfileResults;
    }

    public AggregationProfileShardResult getAggregationProfileResults() {
        return aggProfileShardResult;
    }

    public FetchProfileShardResult getFetchProfileResult() {
        return fetchProfileResult;
    }

    /**
     * Time the query phase spent queued on the search thread pool before execution began, or -1 when the task never
     * went through a queueing executor or the result came from a node that predates this field.
     */
    public long getQueryQueueWaitNanos() {
        return queryQueueWaitNanos;
    }

    /**
     * Time the fetch phase spent queued on the search thread pool, or -1 if it did not queue separately or the node
     * did not report it. A single-shard search fetches inline, so its only wait is {@link #getQueryQueueWaitNanos()}.
     */
    public long getFetchQueueWaitNanos() {
        return fetchQueueWaitNanos;
    }

    public NetworkTime getNetworkTime() {
        return networkTime;
    }

    public void setNetworkTime(NetworkTime newTime) {
        networkTime.setInboundNetworkTime(newTime.getInboundNetworkTime());
        networkTime.setOutboundNetworkTime(newTime.getOutboundNetworkTime());
    }

}
