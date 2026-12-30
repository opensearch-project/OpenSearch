/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation.allocator;

import org.opensearch.Version;
import org.opensearch.cluster.ClusterInfo;
import org.opensearch.cluster.ClusterModule;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.OpenSearchAllocationTestCase;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.NodeGroup;
import org.opensearch.cluster.routing.RoutingNode;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.allocation.RoutingAllocation;
import org.opensearch.cluster.routing.allocation.allocator.DesiredPlacement.Target;
import org.opensearch.cluster.routing.allocation.decider.AllocationDecider;
import org.opensearch.cluster.routing.allocation.decider.AllocationDeciders;
import org.opensearch.cluster.routing.allocation.decider.Decision;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.snapshots.SnapshotShardSizeInfo;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.opensearch.cluster.routing.ShardRoutingState.INITIALIZING;
import static org.opensearch.cluster.routing.ShardRoutingState.STARTED;
import static org.opensearch.cluster.routing.TestShardRouting.newShardRouting;

public class LocalShardsBalancerPlanningTests extends OpenSearchAllocationTestCase {
    private static ClusterState cluster(List<String> nodes, List<String> indices, String... owners) {
        DiscoveryNodes.Builder discovery = DiscoveryNodes.builder();
        nodes.forEach(id -> discovery.add(newNode(id)));
        Metadata.Builder metadata = Metadata.builder();
        RoutingTable.Builder routing = RoutingTable.builder();
        for (String name : indices) {
            IndexMetadata.Builder index = IndexMetadata.builder(name)
                .settings(settings(Version.CURRENT))
                .numberOfShards(owners.length)
                .numberOfReplicas(0);
            IndexRoutingTable.Builder table = IndexRoutingTable.builder(index.build().getIndex());
            for (int i = 0; i < owners.length; i++) {
                ShardRouting shard = newShardRouting(name, i, owners[i], true, STARTED);
                index.putInSyncAllocationIds(i, Set.of(shard.allocationId().getId()));
                table.addShard(shard);
            }
            routing.add(table);
            metadata.put(index);
        }
        return ClusterState.builder(ClusterName.DEFAULT).nodes(discovery).metadata(metadata).routingTable(routing.build()).build();
    }

    private static LocalShardsBalancer balancer(RoutingAllocation allocation) {
        return new BalancedShardsAllocator(Settings.EMPTY).newLocalShardsBalancer(allocation, NodeGroup.DATA, () -> false);
    }

    private static List<ShardRouting> simulate(ClusterState state, AllocationDeciders deciders) {
        RoutingAllocation simulation = RoutingAllocation.forSimulation(
            deciders,
            state,
            ClusterInfo.EMPTY,
            SnapshotShardSizeInfo.EMPTY,
            System.nanoTime(),
            Settings.EMPTY
        );
        List<ShardRouting> arrivals = new ArrayList<>();
        balancer(simulation).simulate(arrivals);
        assertEquals(arrivals.size(), simulation.routingNodes().getRelocatingShardCount());
        assertTrue(state.getRoutingNodes().shardsWithState(INITIALIZING).isEmpty());
        return arrivals;
    }

    public void testSimulationBreaksTiesIndependentlyOfInsertionOrder() {
        // The two names collide under String.hashCode(). Neither map order nor random allocation IDs should decide a tie.
        ClusterState first = cluster(List.of("source", "an", "c0"), List.of("an", "c0"), "source", "source", "source");
        ClusterState second = cluster(List.of("c0", "an", "source"), List.of("c0", "an"), "source", "source", "source");
        List<ShardRouting> arrivals = simulate(first, yesAllocationDeciders());
        List<ShardRouting> reordered = simulate(second, yesAllocationDeciders());
        assertEquals(4, arrivals.size());
        assertEquals(arrivals.size(), reordered.size());
        for (int i = 0; i < arrivals.size(); i++) {
            assertEquals(arrivals.get(i).shardId(), reordered.get(i).shardId());
            assertEquals(arrivals.get(i).currentNodeId(), reordered.get(i).currentNodeId());
        }
    }

    public void testSimulationSkipsThrottledCandidatesAndContinuesSearching() {
        ClusterState state = cluster(List.of("a", "b"), List.of("test"), "a", "a", "a", "a");
        AllocationDecider decider = new AllocationDecider() {
            @Override
            public Decision canRebalance(ShardRouting shard, RoutingAllocation allocation) {
                return shard.id() == 3 ? Decision.THROTTLE : Decision.YES;
            }

            @Override
            public Decision canAllocate(ShardRouting shard, RoutingNode node, RoutingAllocation allocation) {
                return shard.id() == 2 ? Decision.THROTTLE : Decision.YES;
            }
        };
        List<ShardRouting> arrivals = simulate(state, new AllocationDeciders(List.of(decider)));
        assertEquals(List.of(1, 0), arrivals.stream().map(ShardRouting::id).toList());
    }

    public void testSimulationSpreadsBothIndicesBeforeMovingAnExtraCopy() {
        ClusterState state = cluster(List.of("a", "b"), List.of("first", "second"), "a", "a", "a", "a");
        List<ShardRouting> arrivals = simulate(state, yesAllocationDeciders());
        // After two transfers of the first index, the node imbalance still favors moving a third copy.
        // Giving the other index a turn eliminates that move and the need to undo it later.
        assertEquals(4, arrivals.size());
        assertEquals(2, arrivals.stream().filter(shard -> shard.getIndexName().equals("first")).count());
        assertEquals(2, arrivals.stream().filter(shard -> shard.getIndexName().equals("second")).count());
    }

    public void testSimulationRevisitsDeferredIndexWhenOtherIndexCannotMove() {
        ClusterState state = cluster(List.of("a", "b"), List.of("mobile", "fixed"), "a", "a", "a", "a");
        AllocationDecider decider = new AllocationDecider() {
            @Override
            public Decision canAllocate(ShardRouting shard, RoutingNode node, RoutingAllocation allocation) {
                return shard.getIndexName().equals("fixed") ? Decision.NO : Decision.YES;
            }
        };
        List<ShardRouting> arrivals = simulate(state, new AllocationDeciders(List.of(decider)));
        assertEquals(3, arrivals.size());
        assertTrue(arrivals.stream().allMatch(shard -> shard.getIndexName().equals("mobile")));
    }

    public void testDirectTargetNeedNotImproveLiveWeights() {
        ClusterState state = cluster(List.of("a", "b"), List.of("test"), "a", "b");
        ShardRouting shard = state.routingTable().shardRoutingTable("test", 0).primaryShard();
        DesiredPlacement plan = new DesiredPlacement(List.of(new Target(shard, "b")), List.of(), false);
        RoutingAllocation live = newRoutingAllocation(yesAllocationDeciders(), state);
        balancer(live).reconcile(plan);
        assertTrue(live.routingNodes().node("b").getByShardId(shard.shardId()).initializing());
    }

    public void testReconciliationChecksIdentityRoleAndGroup() {
        ClusterState initial = cluster(List.of("a", "b"), List.of("test"), "a", "a");
        ClusterState state = ClusterState.builder(initial)
            .nodes(DiscoveryNodes.builder(initial.nodes()).add(newSearchNode("search")))
            .build();
        ShardRouting shard = state.routingTable().shardRoutingTable("test", 0).primaryShard();
        String allocationId = shard.allocationId().getId();
        List<Target> invalid = List.of(
            new Target(shard.shardId(), "a", "stale", "b", true, false),
            new Target(shard.shardId(), "a", allocationId, "b", false, false),
            new Target(shard.shardId(), "a", allocationId, "b", true, true),
            new Target(shard, "search")
        );
        RoutingAllocation live = newRoutingAllocation(yesAllocationDeciders(), state);
        balancer(live).reconcile(new DesiredPlacement(invalid, List.of(new Target(shard, "b")), false));
        assertFalse(live.routingNodesChanged());
    }

    public void testLiveThrottlesPendingFetchAndCancellationPreventExecution() {
        ClusterState state = cluster(List.of("a", "b"), List.of("test"), "a", "a");
        Target target = new Target(state.routingTable().shardRoutingTable("test", 0).primaryShard(), "b");
        DesiredPlacement plan = new DesiredPlacement(List.of(target), List.of(), false);
        RoutingAllocation throttled = newRoutingAllocation(throttleAllocationDeciders(), state);
        balancer(throttled).reconcile(plan);
        assertFalse(throttled.routingNodesChanged());
        RoutingAllocation fetching = newRoutingAllocation(yesAllocationDeciders(), state);
        fetching.setHasPendingAsyncFetch();
        balancer(fetching).reconcile(plan);
        assertFalse(fetching.routingNodesChanged());
        RoutingAllocation cancelled = newRoutingAllocation(yesAllocationDeciders(), state);
        new BalancedShardsAllocator(Settings.EMPTY).newLocalShardsBalancer(cancelled, NodeGroup.DATA, () -> true).reconcile(plan);
        assertFalse(cancelled.routingNodesChanged());
    }

    public void testReconciliationRechecksPrimaryCountsAfterEachMove() {
        ClusterState state = cluster(List.of("a", "b"), List.of("test"), "a", "a");
        Target first = new Target(state.routingTable().shardRoutingTable("test", 0).primaryShard(), "b");
        Target second = new Target(state.routingTable().shardRoutingTable("test", 1).primaryShard(), "b");
        DesiredPlacement plan = new DesiredPlacement(List.of(first, second), List.of(), false);
        for (String key : List.of(
            BalancedShardsAllocator.PREFER_PRIMARY_SHARD_BALANCE.getKey(),
            BalancedShardsAllocator.PREFER_PRIMARY_SHARD_REBALANCE.getKey()
        )) {
            RoutingAllocation allocation = newRoutingAllocation(yesAllocationDeciders(), state);
            BalancedShardsAllocator allocator = new BalancedShardsAllocator(Settings.builder().put(key, true).build());
            allocator.newLocalShardsBalancer(allocation, NodeGroup.DATA, () -> false).reconcile(plan);
            assertEquals(1, allocation.routingNodes().getRelocatingShardCount());
            assertTrue(allocation.routingNodes().node("b").getByShardId(first.id()).initializing());
        }
    }

    public void testCompletedDataTargetsDoNotTriggerFallbackWhileSearchIsPending() {
        ClusterState initial = cluster(List.of("a", "b"), List.of("data"), "a", "a", "a", "b");
        ShardRouting primary = newShardRouting("searchable", 0, "a", true, STARTED);
        ShardRouting replica = newShardRouting(primary.shardId(), "s1", null, false, true, STARTED, null);
        IndexMetadata.Builder index = IndexMetadata.builder("searchable")
            .settings(settings(Version.CURRENT))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .numberOfSearchReplicas(1)
            .putInSyncAllocationIds(0, Set.of(primary.allocationId().getId()));
        IndexRoutingTable.Builder table = IndexRoutingTable.builder(primary.index()).addShard(primary).addShard(replica);
        ClusterState state = ClusterState.builder(initial)
            .nodes(DiscoveryNodes.builder(initial.nodes()).add(newSearchNode("s1")).add(newSearchNode("s2")))
            .metadata(Metadata.builder(initial.metadata()).put(index))
            .routingTable(RoutingTable.builder(initial.routingTable()).add(table).build())
            .build();
        ShardRouting done = state.routingTable().shardRoutingTable("data", 3).primaryShard();
        Target completed = new Target(done.shardId(), "a", "old-allocation", "b", true, false);
        DesiredPlacement plan = new DesiredPlacement(List.of(completed), List.of(new Target(replica, "s2")), false);
        RoutingAllocation live = newRoutingAllocation(yesAllocationDeciders(), state);
        balancer(live).reconcile(plan);
        assertFalse(live.routingNodesChanged());
        new BalancedShardsAllocator(Settings.EMPTY).newLocalShardsBalancer(live, NodeGroup.SEARCH, () -> false).reconcile(plan);
        assertEquals(1, live.routingNodes().getRelocatingShardCount());
        assertTrue(live.routingNodes().node("s2").getByShardId(replica.shardId()).initializing());
    }

    public void testThrottledTargetKeepsSameShardAvailableForAnotherNode() {
        // b is lighter than c. Simulating the first attempt would remove the only candidate allowed on c.
        ClusterState state = cluster(List.of("a", "b", "c"), List.of("test"), "a", "a", "a", "c");
        AllocationDecider decider = new AllocationDecider() {
            @Override
            public Decision canAllocate(ShardRouting shard, RoutingNode node, RoutingAllocation allocation) {
                if (node.nodeId().equals("b")) {
                    return Decision.THROTTLE;
                }
                return node.nodeId().equals("c") && shard.id() == 2 ? Decision.YES : Decision.NO;
            }
        };
        RoutingAllocation live = newRoutingAllocation(new AllocationDeciders(List.of(decider)), state);
        Target target = new Target(state.routingTable().shardRoutingTable("test", 2).primaryShard(), "b");
        balancer(live).reconcile(new DesiredPlacement(List.of(target), List.of(), false));
        assertEquals(0, live.routingNodes().node("b").size());
        assertTrue(live.routingNodes().node("c").getByShardId(target.id()).initializing());
    }

    private RoutingAllocation liveWithLimits(ClusterState state, int clusterLimit) {
        Settings settings = Settings.builder()
            .put("cluster.routing.allocation.allow_rebalance", "always")
            .put("cluster.routing.allocation.cluster_concurrent_rebalance", -1)
            .put("cluster.routing.allocation.cluster_concurrent_recoveries", clusterLimit)
            .put("cluster.routing.allocation.node_concurrent_recoveries", 1)
            .build();
        ClusterSettings clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        RoutingAllocation live = newRoutingAllocation(
            new AllocationDeciders(ClusterModule.createAllocationDeciders(settings, clusterSettings, List.of())),
            state
        );
        live.debugDecision(false);
        return live;
    }

    public void testBusySourceAndDestinationDoNotBlockIndependentTransfer() {
        ClusterState state = cluster(List.of("a", "b", "c", "d"), List.of("test"), "a", "a", "b", "b");
        RoutingAllocation live = liveWithLimits(state, 2);
        IndexRoutingTable index = state.routingTable().index("test");
        live.routingNodes().relocateShard(index.shard(0).primaryShard(), "c", -1, live.changes());
        // A -> C has filled A's outgoing slot and C's incoming slot. Only B -> D is eligible.
        Target outgoing = new Target(index.shard(1).primaryShard(), "d");
        Target incoming = new Target(index.shard(2).primaryShard(), "c");
        Target free = new Target(index.shard(3).primaryShard(), "d");
        assertEquals(
            Decision.Type.THROTTLE,
            live.deciders().canAllocate(index.shard(1).primaryShard(), live.routingNodes().node("d"), live).type()
        );
        assertEquals(
            Decision.Type.THROTTLE,
            live.deciders().canAllocate(index.shard(2).primaryShard(), live.routingNodes().node("c"), live).type()
        );
        balancer(live).reconcile(new DesiredPlacement(List.of(outgoing, incoming, free), List.of(), false));
        assertEquals(2, live.routingNodes().getRelocatingShardCount());
        assertTrue(live.routingNodes().node("d").getByShardId(free.id()).initializing());
        assertTrue(live.routingNodes().node("a").getByShardId(outgoing.id()).started());
        assertTrue(live.routingNodes().node("b").getByShardId(incoming.id()).started());
    }

    public void testFullClusterBudgetDefersTargetUntilSlotIsReleased() {
        ClusterState state = cluster(List.of("a", "b", "c", "d"), List.of("test"), "a", "b");
        RoutingAllocation live = liveWithLimits(state, 1);
        ShardRouting first = state.routingTable().shardRoutingTable("test", 0).primaryShard();
        ShardRouting second = state.routingTable().shardRoutingTable("test", 1).primaryShard();
        ShardRouting arrival = live.routingNodes().relocateShard(first, "c", -1, live.changes()).v2();
        DesiredPlacement plan = new DesiredPlacement(List.of(new Target(second, "d")), List.of(), false);
        assertEquals(Decision.Type.YES, live.deciders().canRebalance(live).type());
        assertEquals(Decision.Type.THROTTLE, live.deciders().canMoveAnyShard(live).type());
        balancer(live).reconcile(plan);
        assertEquals(0, live.routingNodes().node("d").size());
        live.routingNodes().startShard(logger, arrival, live.changes());
        balancer(live).reconcile(plan);
        assertEquals(1, live.routingNodes().getRelocatingShardCount());
        assertTrue(live.routingNodes().node("d").getByShardId(second.shardId()).initializing());
    }

    public void testLiveIndexRebalanceDenialSkipsOnlyThatIndex() {
        ClusterState state = cluster(List.of("a", "b"), List.of("blocked", "free"), "a", "a");
        Target blocked = new Target(state.routingTable().shardRoutingTable("blocked", 0).primaryShard(), "b");
        Target free = new Target(state.routingTable().shardRoutingTable("free", 0).primaryShard(), "b");
        Settings disabled = Settings.builder().put("index.routing.rebalance.enable", "none").build();
        ClusterState changed = ClusterState.builder(state)
            .metadata(Metadata.builder(state.metadata()).updateSettings(disabled, "blocked"))
            .build();
        RoutingAllocation live = liveWithLimits(changed, 1);
        balancer(live).reconcile(new DesiredPlacement(List.of(blocked, free), List.of(), false));
        assertEquals(1, live.routingNodes().getRelocatingShardCount());
        assertTrue(live.routingNodes().node("a").getByShardId(blocked.id()).started());
        assertTrue(live.routingNodes().node("b").getByShardId(free.id()).initializing());
    }

    public void testGlobalRecoveryBudgetStopsScanningAfterSuccess() {
        ClusterState state = cluster(List.of("a", "b"), List.of("test"), "a", "a", "a", "a");
        AllocationDecider decider = new AllocationDecider() {
            @Override
            public Decision canMoveAnyShard(RoutingAllocation allocation) {
                return allocation.routingNodes().getRelocatingShardCount() == 0 ? Decision.YES : Decision.THROTTLE;
            }

            @Override
            public Decision canAllocate(ShardRouting shard, RoutingNode node, RoutingAllocation allocation) {
                assertEquals(0, allocation.routingNodes().getRelocatingShardCount());
                return shard.id() == 0 ? Decision.THROTTLE : Decision.YES;
            }
        };
        RoutingAllocation live = newRoutingAllocation(new AllocationDeciders(List.of(decider)), state);
        List<Target> targets = List.of(
            new Target(state.routingTable().shardRoutingTable("test", 0).primaryShard(), "b"),
            new Target(state.routingTable().shardRoutingTable("test", 1).primaryShard(), "b"),
            new Target(state.routingTable().shardRoutingTable("test", 2).primaryShard(), "b")
        );
        balancer(live).reconcile(new DesiredPlacement(targets, List.of(), false));
        assertEquals(1, live.routingNodes().getRelocatingShardCount());
        assertTrue(live.routingNodes().node("b").getByShardId(targets.get(1).id()).initializing());
    }
}
