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
import org.opensearch.cluster.routing.RoutingNode;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.cluster.routing.allocation.allocator.BalancedShardsAllocator;
import org.opensearch.cluster.routing.allocation.decider.AllocationDecider;
import org.opensearch.cluster.routing.allocation.decider.AllocationDeciders;
import org.opensearch.cluster.routing.allocation.decider.Decision;
import org.opensearch.cluster.routing.allocation.decider.SearchReplicaAllocationDecider;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Data nodes hold primaries and write replicas, search nodes hold search replicas. The two are balanced apart: a change to
 * the nodes or the shard copies of one must not move a shard copy of the other.
 */
public class DataAndSearchNodeBalanceTests extends OpenSearchAllocationTestCase {

    // Six shards with one replica on three data nodes, four copies on each node. The primaries are uneven: one on data-0,
    // three on data-1, two on data-2. Row i is { node of the primary, node of the replica } of shard i.
    private static final int[][] UNEVEN_PRIMARIES = { { 0, 2 }, { 1, 0 }, { 1, 0 }, { 1, 2 }, { 2, 0 }, { 2, 1 } };

    public void testRemovingSearchNodeMovesNothingWithPrimaryBalance() {
        assertSearchNodeCountMovesNothing(true, false, 3, 2);
    }

    public void testAddingSearchNodeMovesNothingWithPrimaryBalance() {
        assertSearchNodeCountMovesNothing(true, false, 3, 4);
    }

    public void testRemovingAllSearchNodesMovesNothingWithPrimaryBalance() {
        assertSearchNodeCountMovesNothing(true, false, 3, 0);
    }

    public void testRemovingSearchNodeMovesNothingWithPrimaryRebalance() {
        assertSearchNodeCountMovesNothing(true, true, 3, 2);
    }

    public void testRemovingSearchNodeMovesNothingWithoutPrimaryBalance() {
        assertSearchNodeCountMovesNothing(false, false, 3, 2);
    }

    /**
     * Settles the shards on three data nodes, changes only the number of search nodes and expects the next reroute to change
     * nothing.
     */
    private void assertSearchNodeCountMovesNothing(boolean preferPrimary, boolean primaryRebalance, int searchBefore, int searchAfter) {
        AllocationService strategy = createAllocationService(
            Settings.builder()
                .put("cluster.routing.allocation.balance.prefer_primary", preferPrimary)
                .put("cluster.routing.allocation.rebalance.primary.enable", primaryRebalance)
                .build(),
            new Random(42) // the order of the deciders; fixed so that a failure is the balancer's
        );

        IndexMetadata.Builder indexBuilder = IndexMetadata.builder("index")
            .settings(settings(Version.CURRENT).put(IndexMetadata.SETTING_INDEX_UUID, "uuid"))
            .numberOfShards(UNEVEN_PRIMARIES.length)
            .numberOfReplicas(1);
        Index indexId = new Index("index", "uuid");
        IndexRoutingTable.Builder indexRouting = IndexRoutingTable.builder(indexId);
        for (int shard = 0; shard < UNEVEN_PRIMARIES.length; shard++) {
            ShardId shardId = new ShardId(indexId, shard);
            ShardRouting primary = TestShardRouting.newShardRouting(
                shardId,
                "data-" + UNEVEN_PRIMARIES[shard][0],
                true,
                ShardRoutingState.STARTED
            );
            ShardRouting replica = TestShardRouting.newShardRouting(
                shardId,
                "data-" + UNEVEN_PRIMARIES[shard][1],
                false,
                ShardRoutingState.STARTED
            );
            indexRouting.addIndexShard(new IndexShardRoutingTable.Builder(shardId).addShard(primary).addShard(replica).build());
            indexBuilder.putInSyncAllocationIds(shard, Set.of(primary.allocationId().getId(), replica.allocationId().getId()));
        }

        ClusterState state = ClusterState.builder(ClusterName.CLUSTER_NAME_SETTING.getDefault(Settings.EMPTY))
            .metadata(Metadata.builder().put(indexBuilder.build(), false))
            .routingTable(RoutingTable.builder().add(indexRouting).build())
            .nodes(nodes(3, searchBefore))
            .build();
        state = applyStartedShardsUntilNoChange(state, strategy);
        assertThat("settled before the change", strategy.reroute(state, "settled").routingTable(), sameInstance(state.routingTable()));

        DiscoveryNodes.Builder changed = DiscoveryNodes.builder(state.nodes());
        for (int i = searchAfter; i < searchBefore; i++) {
            changed.remove("search-" + i);
        }
        for (int i = searchBefore; i < searchAfter; i++) {
            changed.add(newSearchNode("search-" + i));
        }
        state = ClusterState.builder(state).nodes(changed).build();

        assertThat(
            "search nodes " + searchBefore + " -> " + searchAfter + " changed the routing of shards on data nodes",
            strategy.reroute(state, "search node count changed").routingTable(),
            sameInstance(state.routingTable())
        );
    }

    public void testNewIndexSpreadsOverDataNodesTheSameWithAnyNumberOfSearchNodes() {
        for (int searchNodes : new int[] { 0, 1, 20 }) {
            AllocationService strategy = createAllocationService(
                Settings.builder().put("cluster.routing.allocation.balance.prefer_primary", true).build(),
                new Random(42)
            );
            ClusterState state = newIndexState(6, 1, 0, 3, searchNodes);
            state = applyStartedShardsUntilNoChange(strategy.reroute(state, "new index"), strategy);
            for (int i = 0; i < 3; i++) {
                RoutingNode node = state.getRoutingNodes().node("data-" + i);
                assertThat("copies on " + node.nodeId() + " with " + searchNodes + " search nodes", node.size(), equalTo(4));
                assertThat(
                    "primaries on " + node.nodeId() + " with " + searchNodes + " search nodes",
                    (int) node.copyShards().stream().filter(ShardRouting::primary).count(),
                    equalTo(2)
                );
            }
        }
    }

    public void testSearchReplicasAndWriteCopiesAreBalancedApart() {
        AllocationService strategy = createAllocationService(Settings.EMPTY, new Random(42));
        ClusterState state = newIndexState(6, 1, 1, 3, 3);
        state = applyStartedShardsUntilNoChange(strategy.reroute(state, "new index"), strategy);
        assertThat(state.getRoutingNodes().shardsWithState(ShardRoutingState.STARTED).size(), equalTo(18));
        for (RoutingNode node : state.getRoutingNodes()) {
            boolean searchNode = node.node().isSearchNode();
            assertThat(node.nodeId(), node.size(), equalTo(searchNode ? 2 : 4));
            for (ShardRouting shard : node) {
                assertThat(shard.toString(), shard.isSearchOnly(), equalTo(searchNode));
            }
        }

        // a new data node takes write copies and leaves every search replica where it is
        Map<ShardId, String> searchReplicaNodes = searchReplicaNodes(state);
        state = ClusterState.builder(state).nodes(DiscoveryNodes.builder(state.nodes()).add(newNode("data-3"))).build();
        state = strategy.reroute(state, "data node added");
        assertFalse(state.getRoutingNodes().shardsWithState(ShardRoutingState.RELOCATING).isEmpty());
        state = applyStartedShardsUntilNoChange(state, strategy);
        assertThat(searchReplicaNodes(state), equalTo(searchReplicaNodes));
        assertThat(state.getRoutingNodes().node("data-3").size(), equalTo(3));

        // a new search node takes search replicas and leaves every write copy where it is
        Map<String, Integer> writeCopies = writeCopiesPerNode(state);
        state = ClusterState.builder(state).nodes(DiscoveryNodes.builder(state.nodes()).add(newSearchNode("search-3"))).build();
        state = strategy.reroute(state, "search node added");
        List<ShardRouting> relocating = state.getRoutingNodes().shardsWithState(ShardRoutingState.RELOCATING);
        assertFalse(relocating.isEmpty());
        for (ShardRouting shard : relocating) {
            assertTrue(shard.toString(), shard.isSearchOnly());
        }
        state = applyStartedShardsUntilNoChange(state, strategy);
        assertThat(writeCopiesPerNode(state), equalTo(writeCopies));
        int min = Integer.MAX_VALUE;
        int max = 0;
        for (int i = 0; i < 4; i++) {
            int copies = state.getRoutingNodes().node("search-" + i).size();
            min = Math.min(min, copies);
            max = Math.max(max, copies);
        }
        assertThat("search replicas per search node", max - min, lessThanOrEqualTo(1));
    }

    public void testSearchReplicasStayUnassignedWithoutSearchNodes() {
        AllocationService strategy = createAllocationService(Settings.EMPTY, new Random(42));
        ClusterState state = newIndexState(2, 1, 1, 2, 0);
        state = applyStartedShardsUntilNoChange(strategy.reroute(state, "new index"), strategy);
        assertThat(state.getRoutingNodes().shardsWithState(ShardRoutingState.STARTED).size(), equalTo(4));
        List<ShardRouting> unassigned = state.getRoutingNodes().shardsWithState(ShardRoutingState.UNASSIGNED);
        assertThat(unassigned.size(), equalTo(2));
        for (ShardRouting shard : unassigned) {
            assertTrue(shard.toString(), shard.isSearchOnly());
        }
    }

    public void testSearchReplicaOnDataNodeMovesToSearchNode() {
        AllocationService strategy = createAllocationService(Settings.EMPTY, new Random(42));
        ClusterState state = searchReplicaOnDataNode();
        ShardId shardId = state.routingTable().index("index").shard(0).shardId();

        state = applyStartedShardsUntilNoChange(strategy.reroute(state, "search replica on a data node"), strategy);

        assertThat(searchReplicaNodes(state), equalTo(Map.of(shardId, "search-0")));
        assertThat(state.getRoutingNodes().node("data-0").size(), equalTo(1));
        assertThat(state.getRoutingNodes().node("data-1").copyShards(), empty());
    }

    public void testExplainOfSearchReplicaOnDataNode() {
        ClusterState state = searchReplicaOnDataNode();
        ShardRouting searchReplica = state.getRoutingNodes().node("data-1").copyShards().get(0);

        MoveDecision decision = explain(state, searchReplica).getMoveDecision();
        assertFalse(decision.canRemain());
        assertEquals("search-0", decision.getTargetNode().getId());
        assertNodeDecisions(decision.getNodeDecisions(), Map.of("search-0", AllocationDecision.YES, "data-0", AllocationDecision.NO));
    }

    public void testThrottledPrimaryDoesNotHoldBackSearchReplicaWithPrimaryFirst() {
        AllocationService strategy = createAllocationService(Settings.EMPTY, new Random(42));
        ClusterState state = newIndexState(1, 0, 1, 2, 2);
        state = applyStartedShardsUntilNoChange(strategy.reroute(state, "new index"), strategy);
        // every shard has to leave its node, and moving a primary away is throttled
        AllocationDecider throttledPrimaries = new AllocationDecider() {
            @Override
            public Decision canRemain(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
                return Decision.NO;
            }

            @Override
            public Decision canMoveAway(ShardRouting shardRouting, RoutingAllocation allocation) {
                return shardRouting.primary() ? Decision.THROTTLE : Decision.YES;
            }
        };
        RoutingAllocation allocation = newRoutingAllocation(
            new AllocationDeciders(List.of(throttledPrimaries, new SearchReplicaAllocationDecider())),
            state
        );

        new BalancedShardsAllocator(
            Settings.builder().put(BalancedShardsAllocator.SHARD_MOVEMENT_STRATEGY_SETTING.getKey(), "PRIMARY_FIRST").build()
        ).allocate(allocation);

        List<ShardRouting> relocating = allocation.routingNodes().shardsWithState(ShardRoutingState.RELOCATING);
        assertThat(relocating.size(), equalTo(1));
        assertTrue(relocating.get(0).toString(), relocating.get(0).isSearchOnly());
    }

    /** One shard whose search replica sits on a data node, with a search node to move it to. */
    private static ClusterState searchReplicaOnDataNode() {
        Index indexId = new Index("index", "uuid");
        ShardId shardId = new ShardId(indexId, 0);
        ShardRouting primary = TestShardRouting.newShardRouting(shardId, "data-0", true, ShardRoutingState.STARTED);
        ShardRouting searchReplica = TestShardRouting.newShardRouting(
            shardId,
            "data-1",
            null,
            false,
            true,
            ShardRoutingState.STARTED,
            null
        );
        IndexMetadata index = IndexMetadata.builder("index")
            .settings(settings(Version.CURRENT).put(IndexMetadata.SETTING_INDEX_UUID, "uuid"))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .numberOfSearchReplicas(1)
            .putInSyncAllocationIds(0, Set.of(primary.allocationId().getId()))
            .build();
        return ClusterState.builder(ClusterName.CLUSTER_NAME_SETTING.getDefault(Settings.EMPTY))
            .metadata(Metadata.builder().put(index, false))
            .routingTable(
                RoutingTable.builder()
                    .add(
                        IndexRoutingTable.builder(indexId)
                            .addIndexShard(new IndexShardRoutingTable.Builder(shardId).addShard(primary).addShard(searchReplica).build())
                    )
                    .build()
            )
            .nodes(nodes(2, 1))
            .build();
    }

    public void testExplainOfUnassignedSearchReplicaListsDataNodes() {
        AllocationService strategy = createAllocationService(Settings.EMPTY, new Random(42));
        ClusterState state = newIndexState(1, 0, 1, 2, 0);
        state = applyStartedShardsUntilNoChange(strategy.reroute(state, "new index"), strategy);
        ShardRouting searchReplica = state.getRoutingNodes().shardsWithState(ShardRoutingState.UNASSIGNED).get(0);

        AllocateUnassignedDecision decision = explain(state, searchReplica).getAllocateDecision();
        assertEquals(AllocationDecision.NO, decision.getAllocationDecision());
        assertNodeDecisions(decision.getNodeDecisions(), Map.of("data-0", AllocationDecision.NO, "data-1", AllocationDecision.NO));
    }

    public void testExplainOfRebalanceListsSearchNodes() {
        AllocationService strategy = createAllocationService(Settings.EMPTY, new Random(42));
        ClusterState state = newIndexState(1, 0, 1, 2, 1);
        state = applyStartedShardsUntilNoChange(strategy.reroute(state, "new index"), strategy);
        ShardRouting primary = state.routingTable().index("index").shard(0).primaryShard();
        String otherDataNode = primary.currentNodeId().equals("data-0") ? "data-1" : "data-0";

        MoveDecision decision = explain(state, primary).getMoveDecision();
        assertTrue(decision.canRemain());
        assertNodeDecisions(
            decision.getNodeDecisions(),
            Map.of(otherDataNode, AllocationDecision.WORSE_BALANCE, "search-0", AllocationDecision.NO)
        );
    }

    public void testExplainOfMoveListsSearchNodes() {
        AllocationService strategy = createAllocationService(Settings.EMPTY, new Random(42));
        ClusterState state = newIndexState(1, 0, 1, 2, 1);
        state = applyStartedShardsUntilNoChange(strategy.reroute(state, "new index"), strategy);
        ShardRouting primary = state.routingTable().index("index").shard(0).primaryShard();
        String otherDataNode = primary.currentNodeId().equals("data-0") ? "data-1" : "data-0";
        AllocationDecider cannotRemain = new AllocationDecider() {
            @Override
            public Decision canRemain(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
                return Decision.NO;
            }
        };

        MoveDecision decision = explain(state, primary, cannotRemain).getMoveDecision();
        assertFalse(decision.canRemain());
        assertEquals(otherDataNode, decision.getTargetNode().getId());
        assertNodeDecisions(decision.getNodeDecisions(), Map.of(otherDataNode, AllocationDecision.YES, "search-0", AllocationDecision.NO));
    }

    private ShardAllocationDecision explain(ClusterState state, ShardRouting shard, AllocationDecider... more) {
        List<AllocationDecider> deciders = new ArrayList<>(List.of(more));
        deciders.add(new SearchReplicaAllocationDecider());
        return new BalancedShardsAllocator(Settings.EMPTY).decideShardAllocation(
            shard,
            newRoutingAllocation(new AllocationDeciders(deciders), state)
        );
    }

    private static void assertNodeDecisions(List<NodeAllocationResult> nodeDecisions, Map<String, AllocationDecision> expected) {
        Map<String, AllocationDecision> actual = new HashMap<>();
        for (NodeAllocationResult result : nodeDecisions) {
            actual.put(result.getNode().getId(), result.getNodeDecision());
        }
        assertThat(actual, equalTo(expected));
    }

    private static DiscoveryNodes.Builder nodes(int dataNodes, int searchNodes) {
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder();
        for (int i = 0; i < dataNodes; i++) {
            nodes.add(newNode("data-" + i));
        }
        for (int i = 0; i < searchNodes; i++) {
            nodes.add(newSearchNode("search-" + i));
        }
        return nodes;
    }

    private static ClusterState newIndexState(int shards, int replicas, int searchReplicas, int dataNodes, int searchNodes) {
        Metadata metadata = Metadata.builder()
            .put(
                IndexMetadata.builder("index")
                    .settings(settings(Version.CURRENT))
                    .numberOfShards(shards)
                    .numberOfReplicas(replicas)
                    .numberOfSearchReplicas(searchReplicas)
            )
            .build();
        return ClusterState.builder(ClusterName.CLUSTER_NAME_SETTING.getDefault(Settings.EMPTY))
            .metadata(metadata)
            .routingTable(RoutingTable.builder().addAsNew(metadata.index("index")).build())
            .nodes(nodes(dataNodes, searchNodes))
            .build();
    }

    private static Map<ShardId, String> searchReplicaNodes(ClusterState state) {
        Map<ShardId, String> nodes = new HashMap<>();
        for (ShardRouting shard : state.getRoutingNodes().shardsWithState(ShardRoutingState.STARTED)) {
            if (shard.isSearchOnly()) {
                nodes.put(shard.shardId(), shard.currentNodeId());
            }
        }
        return nodes;
    }

    private static Map<String, Integer> writeCopiesPerNode(ClusterState state) {
        Map<String, Integer> copies = new HashMap<>();
        for (ShardRouting shard : state.getRoutingNodes().shardsWithState(ShardRoutingState.STARTED)) {
            if (shard.isSearchOnly() == false) {
                copies.merge(shard.currentNodeId(), 1, Integer::sum);
            }
        }
        return copies;
    }
}
