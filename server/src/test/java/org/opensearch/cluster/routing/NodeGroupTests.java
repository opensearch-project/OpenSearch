/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing;

import org.opensearch.Version;
import org.opensearch.cluster.OpenSearchAllocationTestCase;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.core.index.shard.ShardId;

public class NodeGroupTests extends OpenSearchAllocationTestCase {

    public void testGroupOfShardCopy() {
        ShardId shardId = new ShardId("index", "uuid", 0);
        assertEquals(NodeGroup.DATA, NodeGroup.of(TestShardRouting.newShardRouting(shardId, "node", true, ShardRoutingState.STARTED)));
        assertEquals(NodeGroup.DATA, NodeGroup.of(TestShardRouting.newShardRouting(shardId, "node", false, ShardRoutingState.STARTED)));
        assertEquals(
            NodeGroup.SEARCH,
            NodeGroup.of(TestShardRouting.newShardRouting(shardId, "node", null, false, true, ShardRoutingState.STARTED, null))
        );
    }

    public void testGroupOfNode() {
        assertEquals(NodeGroup.DATA, NodeGroup.of(newNode("data")));
        assertEquals(NodeGroup.SEARCH, NodeGroup.of(newSearchNode("search")));
        assertEquals(NodeGroup.DATA, NodeGroup.of((DiscoveryNode) null));
    }

    public void testShardCopiesOfBothGroupsAddUpToAllCopiesOfTheIndex() {
        IndexMetadata index = IndexMetadata.builder("index")
            .settings(settings(Version.CURRENT))
            .numberOfShards(3)
            .numberOfReplicas(2)
            .numberOfSearchReplicas(4)
            .build();
        assertEquals(9, NodeGroup.DATA.shardCopies(index));
        assertEquals(12, NodeGroup.SEARCH.shardCopies(index));
        assertEquals(index.getTotalNumberOfShards(), NodeGroup.DATA.shardCopies(index) + NodeGroup.SEARCH.shardCopies(index));
    }
}
