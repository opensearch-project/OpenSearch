/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation;

import org.opensearch.Version;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.OpenSearchAllocationTestCase;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.IndexShardRoutingTable;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;

import java.util.List;
import java.util.Random;
import java.util.Set;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Changing the number of search nodes must not move primaries or write replicas, which only live on data nodes.
 */
public class SearchNodeCountRebalanceTests extends OpenSearchAllocationTestCase {

    // Six shards with one replica on three data nodes, four copies on each node. The primaries are uneven: one on data-0,
    // three on data-1, two on data-2. Row i is { node of the primary, node of the replica } of shard i.
    private static final int[][] UNEVEN_PRIMARIES = { { 0, 2 }, { 1, 0 }, { 1, 0 }, { 1, 2 }, { 2, 0 }, { 2, 1 } };

    // Six shards with one replica on three data nodes, four copies and two primaries on each node.
    private static final int[][] EVEN_PRIMARIES = { { 0, 2 }, { 0, 1 }, { 1, 0 }, { 1, 2 }, { 2, 0 }, { 2, 1 } };

    public void testUnevenPrimariesRebalanceDespiteSearchNodes() {
        AllocationService strategy = createAllocationService(
            Settings.builder().put("cluster.routing.allocation.balance.prefer_primary", true).build(),
            new Random(42)
        );
        ClusterState state = buildClusterState(UNEVEN_PRIMARIES, 3);
        ClusterState rerouted = strategy.reroute(state, "rebalance uneven primaries");
        List<ShardRouting> relocating = rerouted.getRoutingNodes().shardsWithState(ShardRoutingState.RELOCATING);
        assertThat("uneven primaries should rebalance when search nodes are excluded from primary average", relocating, not(empty()));
    }

    public void testRemovingSearchNodeMovesNothingWithPrimaryBalance() {
        assertNoMovesWhenSearchNodeCountChanges(true, 3, 2);
    }

    public void testAddingSearchNodeMovesNothingWithPrimaryBalance() {
        assertNoMovesWhenSearchNodeCountChanges(true, 3, 4);
    }

    public void testRemovingSearchNodeMovesNothingWithoutPrimaryBalance() {
        assertNoMovesWhenSearchNodeCountChanges(false, 3, 2);
    }

    private void assertNoMovesWhenSearchNodeCountChanges(boolean preferPrimary, int searchNodesBefore, int searchNodesAfter) {
        AllocationService strategy = createAllocationService(
            Settings.builder().put("cluster.routing.allocation.balance.prefer_primary", preferPrimary).build(),
            new Random(42) // the order of the deciders; fixed so that a failure is the balancer's
        );

        ClusterState state = buildClusterState(EVEN_PRIMARIES, searchNodesBefore);
        assertThat("balanced before the change", strategy.reroute(state, "settled").routingTable(), sameInstance(state.routingTable()));

        // Change only the search node count.
        DiscoveryNodes.Builder changed = DiscoveryNodes.builder(state.nodes());
        for (int i = searchNodesAfter; i < searchNodesBefore; i++) {
            changed.remove("search-" + i);
        }
        for (int i = searchNodesBefore; i < searchNodesAfter; i++) {
            changed.add(newSearchNode("search-" + i));
        }
        state = ClusterState.builder(state).nodes(changed).build();
        ClusterState rerouted = strategy.reroute(state, "search node count changed");

        List<ShardRouting> relocating = rerouted.getRoutingNodes().shardsWithState(ShardRoutingState.RELOCATING);
        assertThat("search nodes " + searchNodesBefore + " -> " + searchNodesAfter + " moved shards on data nodes", relocating, empty());
    }

    private ClusterState buildClusterState(int[][] copies, int searchNodeCount) {
        IndexMetadata.Builder indexBuilder = IndexMetadata.builder("index")
            .settings(settings(Version.CURRENT).put(IndexMetadata.SETTING_INDEX_UUID, "uuid"))
            .numberOfShards(copies.length)
            .numberOfReplicas(1);
        Index indexId = new Index("index", "uuid");
        IndexRoutingTable.Builder indexRouting = IndexRoutingTable.builder(indexId);
        for (int shard = 0; shard < copies.length; shard++) {
            ShardId shardId = new ShardId(indexId, shard);
            ShardRouting primary = TestShardRouting.newShardRouting(shardId, "data-" + copies[shard][0], true, ShardRoutingState.STARTED);
            ShardRouting replica = TestShardRouting.newShardRouting(shardId, "data-" + copies[shard][1], false, ShardRoutingState.STARTED);
            indexRouting.addIndexShard(new IndexShardRoutingTable.Builder(shardId).addShard(primary).addShard(replica).build());
            indexBuilder.putInSyncAllocationIds(shard, Set.of(primary.allocationId().getId(), replica.allocationId().getId()));
        }
        IndexMetadata index = indexBuilder.build();

        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder();
        for (int i = 0; i < 3; i++) {
            nodes.add(newNode("data-" + i));
        }
        for (int i = 0; i < searchNodeCount; i++) {
            nodes.add(newSearchNode("search-" + i));
        }
        return ClusterState.builder(ClusterName.CLUSTER_NAME_SETTING.getDefault(Settings.EMPTY))
            .metadata(Metadata.builder().put(index, false))
            .routingTable(RoutingTable.builder().add(indexRouting).build())
            .nodes(nodes)
            .build();
    }
}
