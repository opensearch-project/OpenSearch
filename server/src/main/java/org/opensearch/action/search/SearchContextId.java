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
import org.opensearch.common.Nullable;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.core.common.Strings;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.common.io.stream.ByteBufferStreamInput;
import org.opensearch.core.common.io.stream.NamedWriteableAwareStreamInput;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.common.io.stream.Writeable;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.search.SearchPhaseResult;
import org.opensearch.search.SearchShardTarget;
import org.opensearch.search.internal.AliasFilter;
import org.opensearch.search.internal.ShardSearchContextId;
import org.opensearch.transport.RemoteClusterAware;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Id for a serach context.
 *
 * @opensearch.internal
 */
public class SearchContextId {

    /**
     * First version that writes every index and node once and lets the shards refer to them by ordinal. Older versions repeat the
     * index, the node and the session id for every shard.
     */
    static final Version COMPACT_SHARDS_VERSION = Version.V_3_11_0;

    /**
     * A shard in the compact layout is four variable-length numbers of at least one byte each.
     */
    private static final int MIN_COMPACT_SHARD_BYTES = 4;

    private final Map<ShardId, SearchContextIdForNode> shards;
    private final Map<String, AliasFilter> aliasFilter;

    private SearchContextId(Map<ShardId, SearchContextIdForNode> shards, Map<String, AliasFilter> aliasFilter) {
        this.shards = shards;
        this.aliasFilter = aliasFilter;
    }

    public Map<ShardId, SearchContextIdForNode> shards() {
        return shards;
    }

    public Map<String, AliasFilter> aliasFilter() {
        return aliasFilter;
    }

    public static String encode(List<SearchPhaseResult> searchPhaseResults, Map<String, AliasFilter> aliasFilter, Version version) {
        final Map<ShardId, SearchContextIdForNode> shards = new HashMap<>();
        for (SearchPhaseResult searchPhaseResult : searchPhaseResults) {
            final SearchShardTarget target = searchPhaseResult.getSearchShardTarget();
            shards.put(
                target.getShardId(),
                new SearchContextIdForNode(target.getClusterAlias(), target.getNodeId(), searchPhaseResult.getContextId())
            );
        }
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setVersion(version);
            out.writeVersion(version);
            if (version.onOrAfter(COMPACT_SHARDS_VERSION)) {
                writeCompactShards(out, shards);
            } else {
                out.writeMap(shards, (o, k) -> k.writeTo(o), (o, v) -> v.writeTo(o));
            }
            out.writeMap(aliasFilter, StreamOutput::writeString, (o, v) -> v.writeTo(o));
            return Base64.getUrlEncoder().encodeToString(BytesReference.toBytes(out.bytes()));
        } catch (IOException e) {
            throw new IllegalArgumentException(e);
        }
    }

    public static SearchContextId decode(NamedWriteableRegistry namedWriteableRegistry, String id) {
        final ByteBuffer byteBuffer;
        try {
            byteBuffer = ByteBuffer.wrap(Base64.getUrlDecoder().decode(id));
        } catch (Exception e) {
            throw new IllegalArgumentException("invalid id: [" + id + "]", e);
        }
        try (StreamInput in = new NamedWriteableAwareStreamInput(new ByteBufferStreamInput(byteBuffer), namedWriteableRegistry)) {
            final Version version = in.readVersion();
            in.setVersion(version);
            final Map<ShardId, SearchContextIdForNode> shards;
            if (version.onOrAfter(COMPACT_SHARDS_VERSION)) {
                shards = readCompactShards(in);
            } else {
                shards = in.readMap(ShardId::new, SearchContextIdForNode::new);
            }
            final Map<String, AliasFilter> aliasFilters = in.readMap(StreamInput::readString, AliasFilter::new);
            if (in.available() > 0) {
                throw new IllegalArgumentException("Not all bytes were read");
            }
            return new SearchContextId(Collections.unmodifiableMap(shards), Collections.unmodifiableMap(aliasFilters));
        } catch (IOException e) {
            throw new IllegalArgumentException("invalid id: [" + id + "]", e);
        }
    }

    private static void writeCompactShards(StreamOutput out, Map<ShardId, SearchContextIdForNode> shards) throws IOException {
        // insertion order defines the ordinals
        final Map<Index, Integer> indices = new LinkedHashMap<>();
        final Map<NodeSession, Integer> nodes = new LinkedHashMap<>();
        for (Map.Entry<ShardId, SearchContextIdForNode> entry : shards.entrySet()) {
            indices.putIfAbsent(entry.getKey().getIndex(), indices.size());
            nodes.putIfAbsent(NodeSession.of(entry.getValue()), nodes.size());
        }
        out.writeCollection(indices.keySet());
        out.writeCollection(nodes.keySet());
        out.writeVInt(shards.size());
        for (Map.Entry<ShardId, SearchContextIdForNode> entry : shards.entrySet()) {
            out.writeVInt(indices.get(entry.getKey().getIndex()));
            out.writeVInt(entry.getKey().id());
            out.writeVInt(nodes.get(NodeSession.of(entry.getValue())));
            out.writeVLong(entry.getValue().getSearchContextId().getId());
        }
    }

    private static Map<ShardId, SearchContextIdForNode> readCompactShards(StreamInput in) throws IOException {
        // readList rejects sizes that are negative or larger than the number of remaining bytes
        final List<Index> indices = in.readList(Index::new);
        final List<NodeSession> nodes = in.readList(NodeSession::new);
        final int size = in.readVInt();
        // the id is sent by the client, so check the size before using it
        if (size < 0 || size > in.available() / MIN_COMPACT_SHARD_BYTES) {
            throw new IllegalArgumentException("invalid id: shard count [" + size + "]");
        }
        final Map<ShardId, SearchContextIdForNode> shards = new HashMap<>();
        for (int i = 0; i < size; i++) {
            final Index index = lookup(indices, in.readVInt(), "index");
            final int shard = in.readVInt();
            final NodeSession node = lookup(nodes, in.readVInt(), "node");
            final ShardSearchContextId contextId = new ShardSearchContextId(node.sessionId(), in.readVLong());
            shards.put(new ShardId(index, shard), new SearchContextIdForNode(node.clusterAlias(), node.nodeId(), contextId));
        }
        return shards;
    }

    private static <T> T lookup(List<T> table, int ordinal, String type) {
        if (ordinal < 0 || ordinal >= table.size()) {
            throw new IllegalArgumentException("invalid id: unknown " + type + " ordinal [" + ordinal + "]");
        }
        return table.get(ordinal);
    }

    /**
     * The part of a {@link SearchContextIdForNode} that shards on the same node have in common. A node gets a new session id when it
     * restarts, so one node can appear with more than one session.
     */
    private record NodeSession(String nodeId, @Nullable String clusterAlias, String sessionId) implements Writeable {

        private NodeSession(StreamInput in) throws IOException {
            this(in.readString(), in.readOptionalString(), in.readString());
        }

        private static NodeSession of(SearchContextIdForNode context) {
            return new NodeSession(context.getNode(), context.getClusterAlias(), context.getSearchContextId().getSessionId());
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(nodeId);
            out.writeOptionalString(clusterAlias);
            out.writeString(sessionId);
        }
    }

    public String[] getActualIndices() {
        final Set<String> indices = new HashSet<>();
        for (Map.Entry<ShardId, SearchContextIdForNode> entry : shards().entrySet()) {
            final String indexName = entry.getKey().getIndexName();
            final String clusterAlias = entry.getValue().getClusterAlias();
            if (Strings.isEmpty(clusterAlias)) {
                indices.add(indexName);
            } else {
                indices.add(clusterAlias + RemoteClusterAware.REMOTE_CLUSTER_INDEX_SEPARATOR + indexName);
            }
        }
        return indices.toArray(new String[0]);
    }
}
