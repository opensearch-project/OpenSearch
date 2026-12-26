/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing;

import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.node.DiscoveryNode;

/**
 * Which kind of shard copy a node holds. A node with the search role holds search replicas and nothing else, and every
 * other node holds primaries and write replicas and nothing else. A shard copy and a node go together when they are in
 * the same group.
 *
 * @opensearch.internal
 */
public enum NodeGroup {
    /** Nodes without the search role, with the primaries and write replicas. */
    DATA,
    /** Nodes with the search role, with the search replicas. */
    SEARCH;

    /** The group of the nodes that hold this shard copy. */
    public static NodeGroup of(ShardRouting shard) {
        return shard.isSearchOnly() ? SEARCH : DATA;
    }

    /** The group of this node. A node that is not known, such as one that has left the cluster, counts as a data node. */
    public static NodeGroup of(DiscoveryNode node) {
        return node != null && node.isSearchNode() ? SEARCH : DATA;
    }

    /** The number of shard copies of the index that belong on the nodes of this group. */
    public int shardCopies(IndexMetadata index) {
        return index.getNumberOfShards() * (this == SEARCH ? index.getNumberOfSearchOnlyReplicas() : 1 + index.getNumberOfReplicas());
    }
}
