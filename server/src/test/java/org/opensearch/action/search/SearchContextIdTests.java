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

package org.opensearch.action.search;

import org.opensearch.Version;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.util.concurrent.AtomicArray;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.query.IdsQueryBuilder;
import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.TermQueryBuilder;
import org.opensearch.search.SearchPhaseResult;
import org.opensearch.search.SearchShardTarget;
import org.opensearch.search.internal.AliasFilter;
import org.opensearch.search.internal.ShardSearchContextId;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.VersionUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.nullValue;

public class SearchContextIdTests extends OpenSearchTestCase {

    private static final NamedWriteableRegistry EMPTY_REGISTRY = new NamedWriteableRegistry(List.of());

    QueryBuilder randomQueryBuilder() {
        if (randomBoolean()) {
            return new TermQueryBuilder(randomAlphaOfLength(10), randomAlphaOfLength(10));
        } else if (randomBoolean()) {
            return new MatchAllQueryBuilder();
        } else {
            return new IdsQueryBuilder().addIds(randomAlphaOfLength(10));
        }
    }

    public void testEncode() {
        assertEncode(Version.CURRENT);
    }

    public void testEncodeBeforeCompactShards() {
        assertEncode(
            VersionUtils.randomVersionBetween(
                random(),
                Version.CURRENT.minimumCompatibilityVersion(),
                VersionUtils.getPreviousVersion(SearchContextId.COMPACT_SHARDS_VERSION)
            )
        );
    }

    private void assertEncode(Version version) {
        final NamedWriteableRegistry namedWriteableRegistry = new NamedWriteableRegistry(
            Arrays.asList(
                new NamedWriteableRegistry.Entry(QueryBuilder.class, TermQueryBuilder.NAME, TermQueryBuilder::new),
                new NamedWriteableRegistry.Entry(QueryBuilder.class, MatchAllQueryBuilder.NAME, MatchAllQueryBuilder::new),
                new NamedWriteableRegistry.Entry(QueryBuilder.class, IdsQueryBuilder.NAME, IdsQueryBuilder::new)
            )
        );
        final AtomicArray<SearchPhaseResult> queryResults = TransportSearchHelperTests.generateQueryResults();
        final Map<String, AliasFilter> aliasFilters = new HashMap<>();
        for (SearchPhaseResult result : queryResults.asList()) {
            final AliasFilter aliasFilter;
            if (randomBoolean()) {
                aliasFilter = new AliasFilter(randomQueryBuilder());
            } else if (randomBoolean()) {
                aliasFilter = new AliasFilter(randomQueryBuilder(), "alias-" + between(1, 10));
            } else {
                aliasFilter = AliasFilter.EMPTY;
            }
            if (randomBoolean()) {
                aliasFilters.put(result.getSearchShardTarget().getShardId().getIndex().getUUID(), aliasFilter);
            }
        }
        final String id = SearchContextId.encode(queryResults.asList(), aliasFilters, version);
        final SearchContextId context = SearchContextId.decode(namedWriteableRegistry, id);
        assertThat(context.shards().keySet(), hasSize(3));
        assertThat(context.aliasFilter(), equalTo(aliasFilters));
        assertShards(context);
    }

    private static void assertShards(SearchContextId context) {
        SearchContextIdForNode node1 = context.shards().get(new ShardId("idx", "uuid1", 2));
        assertThat(node1.getClusterAlias(), equalTo("cluster_x"));
        assertThat(node1.getNode(), equalTo("node_1"));
        assertThat(node1.getSearchContextId().getId(), equalTo(1L));
        assertThat(node1.getSearchContextId().getSessionId(), equalTo("a"));

        SearchContextIdForNode node2 = context.shards().get(new ShardId("idy", "uuid2", 42));
        assertThat(node2.getClusterAlias(), equalTo("cluster_y"));
        assertThat(node2.getNode(), equalTo("node_2"));
        assertThat(node2.getSearchContextId().getId(), equalTo(12L));
        assertThat(node2.getSearchContextId().getSessionId(), equalTo("b"));

        SearchContextIdForNode node3 = context.shards().get(new ShardId("idy", "uuid2", 43));
        assertThat(node3.getClusterAlias(), nullValue());
        assertThat(node3.getNode(), equalTo("node_3"));
        assertThat(node3.getSearchContextId().getId(), equalTo(42L));
        assertThat(node3.getSearchContextId().getSessionId(), equalTo("c"));
    }

    /**
     * The id was generated with the code that preceded {@link SearchContextId#COMPACT_SHARDS_VERSION}.
     */
    public void testDecodeIdFromOlderVersion() {
        final String id = "w5u9QQMDaWR4BXV1aWQxAgZub2RlXzEBCWNsdXN0ZXJfeAAAAAAAAAABAWEDaWR5BXV1aWQyKwZub2RlXzMAAAAAAAAAACoBYwNpZHkFdXVp"
            + "ZDIqBm5vZGVfMgEJY2x1c3Rlcl95AAAAAAAAAAwBYgA=";
        final SearchContextId context = SearchContextId.decode(EMPTY_REGISTRY, id);
        assertThat(context.shards().keySet(), hasSize(3));
        assertThat(context.aliasFilter().keySet(), hasSize(0));
        assertShards(context);
    }

    /**
     * A node keeps its id but gets a new session when it restarts, and nodes of different clusters must not be mixed up.
     */
    public void testNodesAreKeyedByClusterAndSession() {
        final List<SearchPhaseResult> results = List.of(
            result("idx", 0, "node", null, "session1", 0L),
            result("idx", 1, "node", null, "session2", 1L),
            result("idx", 2, "node", "cluster", "session1", 2L),
            result("idx", 3, "node", null, "session1", Long.MAX_VALUE)
        );
        final SearchContextId context = SearchContextId.decode(EMPTY_REGISTRY, SearchContextId.encode(results, Map.of(), Version.CURRENT));
        assertThat(context.shards().keySet(), hasSize(results.size()));
        for (SearchPhaseResult expected : results) {
            final SearchContextIdForNode actual = context.shards().get(expected.getSearchShardTarget().getShardId());
            assertThat(actual.getNode(), equalTo(expected.getSearchShardTarget().getNodeId()));
            assertThat(actual.getClusterAlias(), equalTo(expected.getSearchShardTarget().getClusterAlias()));
            assertThat(actual.getSearchContextId(), equalTo(expected.getContextId()));
        }
        assertThat(Set.of(context.getActualIndices()), equalTo(Set.of("idx", "cluster:idx")));
    }

    public void testNoShards() {
        final String id = SearchContextId.encode(List.of(), Map.of(), Version.CURRENT);
        assertThat(SearchContextId.decode(EMPTY_REGISTRY, id).shards().keySet(), hasSize(0));
    }

    /**
     * 525 shards on 60 nodes used to need an id of about 70k characters.
     */
    public void testIdStaysSmallWithManyShards() {
        final List<SearchPhaseResult> results = new ArrayList<>();
        for (int shard = 0; shard < 525; shard++) {
            final int node = shard % 60;
            final String nodeId = String.format(Locale.ROOT, "node-%017d", node);
            final String sessionId = String.format(Locale.ROOT, "session-%014d", node);
            results.add(result("abcdefghijklmnopqrst", shard, nodeId, null, sessionId, 1_000_000L + shard));
        }
        final String id = SearchContextId.encode(results, Map.of(), Version.CURRENT);
        assertThat(id.length(), lessThan(10_000));
        assertThat(SearchContextId.decode(EMPTY_REGISTRY, id).shards().keySet(), hasSize(results.size()));
    }

    public void testDecodeRejectsUnknownOrdinals() throws IOException {
        final String badIndex = compactId(1, 1, 1, 0);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> SearchContextId.decode(EMPTY_REGISTRY, badIndex));
        assertThat(e.getMessage(), equalTo("invalid id: unknown index ordinal [1]"));

        final String badNode = compactId(1, 1, 0, -1);
        e = expectThrows(IllegalArgumentException.class, () -> SearchContextId.decode(EMPTY_REGISTRY, badNode));
        assertThat(e.getMessage(), equalTo("invalid id: unknown node ordinal [-1]"));
    }

    public void testDecodeRejectsSizesBeyondTheId() throws IOException {
        // the id contains one shard
        for (int shards : new int[] { 2, Integer.MAX_VALUE, -1, Integer.MIN_VALUE }) {
            final String id = compactId(1, shards, 0, 0);
            final IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> SearchContextId.decode(EMPTY_REGISTRY, id)
            );
            assertThat(e.getMessage(), equalTo("invalid id: shard count [" + shards + "]"));
        }

        final String tooManyIndices = compactId(1_000_000, 1, 0, 0);
        expectThrows(IllegalArgumentException.class, () -> SearchContextId.decode(EMPTY_REGISTRY, tooManyIndices));
    }

    /**
     * Only the shard count is wrong, so an id that skips the shards instead of rejecting the count would be accepted.
     */
    public void testDecodeRejectsNegativeShardCount() throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.writeVersion(Version.CURRENT);
            out.writeVInt(0); // indices
            out.writeVInt(0); // nodes
            out.writeVInt(-1); // shards
            out.writeVInt(0); // alias filters
            final String id = Base64.getUrlEncoder().encodeToString(BytesReference.toBytes(out.bytes()));
            final IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> SearchContextId.decode(EMPTY_REGISTRY, id)
            );
            assertThat(e.getMessage(), equalTo("invalid id: shard count [-1]"));
        }
    }

    /**
     * Writes an id with one index, one node and one shard, where the declared sizes and the ordinals can be wrong.
     */
    private static String compactId(int declaredIndices, int declaredShards, int indexOrdinal, int nodeOrdinal) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.writeVersion(Version.CURRENT);
            out.writeVInt(declaredIndices);
            new Index("idx", "uuid").writeTo(out);
            out.writeVInt(1);
            out.writeString("node");
            out.writeOptionalString(null);
            out.writeString("session");
            out.writeVInt(declaredShards);
            out.writeVInt(indexOrdinal);
            out.writeVInt(0);
            out.writeVInt(nodeOrdinal);
            out.writeVLong(1);
            out.writeVInt(0); // alias filters
            return Base64.getUrlEncoder().encodeToString(BytesReference.toBytes(out.bytes()));
        }
    }

    private static SearchPhaseResult result(String index, int shard, String node, String cluster, String session, long id) {
        final SearchPhaseResult result = new SearchAsyncActionTests.TestSearchPhaseResult(new ShardSearchContextId(session, id), null);
        result.setSearchShardTarget(new SearchShardTarget(node, new ShardId(index, index + "-uuid", shard), cluster, null));
        return result;
    }
}
