/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation.allocator;

import org.apache.logging.log4j.LogManager;
import org.opensearch.Version;
import org.opensearch.cluster.ClusterInfo;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.DiskUsage;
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
import org.opensearch.common.settings.Settings;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.snapshots.SnapshotShardSizeInfo;

import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.opensearch.cluster.OpenSearchAllocationWithConstraintsTestCase.shardIdentifierFromRouting;
import static org.opensearch.cluster.routing.ShardRoutingState.STARTED;
import static org.opensearch.cluster.routing.TestShardRouting.newShardRouting;

public class MovementOptimizerTests extends OpenSearchAllocationTestCase {
    private final ShardRouting x = newShardRouting("test", 0, "a", true, STARTED);
    private final ShardRouting y = newShardRouting("test", 1, "b", true, STARTED);

    private ClusterState state(ShardRouting... copies) {
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder();
        for (String id : List.of("a", "b", "c", "d")) {
            nodes.add(newNode(id));
        }
        for (String id : List.of("s1", "s2", "s3")) {
            nodes.add(newSearchNode(id));
        }
        Metadata.Builder metadata = Metadata.builder();
        RoutingTable.Builder routing = RoutingTable.builder();
        for (String name : List.of("test", "other")) {
            List<ShardRouting> group = Arrays.stream(copies).filter(s -> s.getIndexName().equals(name)).toList();
            if (group.isEmpty()) {
                continue;
            }
            int count = (int) group.stream().filter(ShardRouting::primary).count();
            int search = (int) group.stream().filter(ShardRouting::isSearchOnly).count() / count;
            IndexMetadata.Builder index = IndexMetadata.builder(name)
                .settings(settings(Version.CURRENT))
                .numberOfShards(count)
                .numberOfReplicas(group.size() / count - search - 1)
                .numberOfSearchReplicas(search);
            IndexRoutingTable.Builder table = IndexRoutingTable.builder(group.get(0).index());
            for (int id = 0; id < count; id++) {
                Set<String> ids = new HashSet<>();
                for (ShardRouting shard : group) {
                    if (shard.id() == id) {
                        table.addShard(shard);
                        if (shard.isSearchOnly() == false) {
                            ids.add(shard.allocationId().getId());
                        }
                    }
                }
                index.putInSyncAllocationIds(id, ids);
            }
            metadata.put(index);
            routing.add(table);
        }
        return ClusterState.builder(ClusterName.DEFAULT).nodes(nodes).metadata(metadata).routingTable(routing.build()).build();
    }

    private RoutingAllocation simulation(ClusterState state, AllocationDeciders deciders, ClusterInfo info) {
        return RoutingAllocation.forSimulation(deciders, state, info, SnapshotShardSizeInfo.EMPTY, System.nanoTime(), Settings.EMPTY);
    }

    private DesiredPlacement project(RoutingAllocation view, Target... moves) {
        Set<ShardId> changed = new LinkedHashSet<>();
        for (Target move : moves) {
            ShardRouting source = view.routingNodes().node(move.source()).getByShardId(move.id());
            ShardRouting arrival = view.routingNodes().relocateShard(source, move.destination(), -1L, view.changes()).v2();
            view.routingNodes().startShard(LogManager.getLogger(getClass()), arrival, view.changes());
            changed.add(move.id());
        }
        return DesiredPlacement.between(view.routingTable(), view.routingNodes(), changed);
    }

    public void testDirectMovePreservesLiveIdentityAndRetainsOtherOwner() {
        ClusterState state = state(x, y);
        RoutingAllocation view = simulation(state, yesAllocationDeciders(), ClusterInfo.EMPTY);
        DesiredPlacement plan = project(view, new Target(x, "b"), new Target(y, "c"));
        DesiredPlacement optimized = MovementOptimizer.optimize(plan, view, () -> false);
        assertEquals(List.of(new Target(x, "c")), optimized.data());
        assertEquals(2, plan.data().size());
        assertEquals(optimized, MovementOptimizer.optimize(plan, view, () -> false));
        assertNotNull(view.routingNodes().node("b").getByShardId(x.shardId()));
        RoutingAllocation live = newRoutingAllocation(yesAllocationDeciders(), state);
        new BalancedShardsAllocator(Settings.EMPTY).newLocalShardsBalancer(live, NodeGroup.DATA, () -> false).reconcile(optimized);
        assertEquals(1, live.routingNodes().getRelocatingShardCount());
        assertTrue(live.routingNodes().node("c").getByShardId(x.shardId()).initializing());
        assertTrue(live.routingNodes().node("b").getByShardId(y.shardId()).started());
        RoutingAllocation throttled = newRoutingAllocation(throttleAllocationDeciders(), state);
        new BalancedShardsAllocator(Settings.EMPTY).newLocalShardsBalancer(throttled, NodeGroup.DATA, () -> false).reconcile(optimized);
        assertFalse(throttled.routingNodesChanged());
    }

    public void testOppositeTransfersCancel() {
        RoutingAllocation view = simulation(state(x, y), yesAllocationDeciders(), ClusterInfo.EMPTY);
        DesiredPlacement plan = project(view, new Target(y, "a"), new Target(x, "b"));
        assertTrue(MovementOptimizer.optimize(plan, view, () -> false).empty());
    }

    public void testDoesNotTradeAcrossIndicesOrRoles() {
        ShardRouting other = newShardRouting("other", 0, "b", true, STARTED);
        RoutingAllocation view = simulation(state(x, other), yesAllocationDeciders(), ClusterInfo.EMPTY);
        DesiredPlacement plan = project(view, new Target(x, "b"), new Target(other, "c"));
        assertSame(plan, MovementOptimizer.optimize(plan, view, () -> false));
        ShardRouting replica = newShardRouting(y.shardId(), "b", false, STARTED);
        ShardRouting primary = newShardRouting(y.shardId(), "d", true, STARTED);
        view = simulation(
            state(x, newShardRouting(x.shardId(), "d", false, STARTED), primary, replica),
            yesAllocationDeciders(),
            ClusterInfo.EMPTY
        );
        plan = project(view, new Target(x, "b"), new Target(replica, "c"));
        assertSame(plan, MovementOptimizer.optimize(plan, view, () -> false));
    }

    public void testSearchReplicasStayInSearchGroup() {
        ShardRouting first = newShardRouting(x.shardId(), "s1", null, false, true, STARTED, null);
        ShardRouting second = newShardRouting(y.shardId(), "s2", null, false, true, STARTED, null);
        RoutingAllocation view = simulation(state(x, y, first, second), yesAllocationDeciders(), ClusterInfo.EMPTY);
        DesiredPlacement plan = project(view, new Target(first, "s2"), new Target(second, "s3"));
        DesiredPlacement optimized = MovementOptimizer.optimize(plan, view, () -> false);
        assertTrue(optimized.data().isEmpty());
        assertEquals(List.of(new Target(first, "s3")), optimized.search());
    }

    public void testDoesNotPlacePrimaryWithItsReplica() {
        ShardRouting first = newShardRouting(x.shardId(), "c", false, STARTED);
        ShardRouting second = newShardRouting(y.shardId(), "d", false, STARTED);
        RoutingAllocation view = simulation(state(x, first, y, second), yesAllocationDeciders(), ClusterInfo.EMPTY);
        DesiredPlacement plan = project(view, new Target(x, "b"), new Target(y, "c"));
        assertSame(plan, MovementOptimizer.optimize(plan, view, () -> false));
    }

    public void testBothAlternativeOwnersRequireApproval() {
        for (String denied : List.of("b", "c")) {
            for (Decision decision : List.of(Decision.NO, Decision.THROTTLE)) {
                AllocationDecider decider = new AllocationDecider() {
                    @Override
                    public Decision canAllocate(ShardRouting shard, RoutingNode node, RoutingAllocation allocation) {
                        return node.nodeId().equals(denied) ? decision : Decision.YES;
                    }
                };
                RoutingAllocation view = simulation(state(x, y), new AllocationDeciders(List.of(decider)), ClusterInfo.EMPTY);
                DesiredPlacement plan = project(view, new Target(x, "b"), new Target(y, "c"));
                assertSame(plan, MovementOptimizer.optimize(plan, view, () -> false));
            }
        }
    }

    public void testTriesAnotherCompatibleOutgoingShard() {
        ShardRouting z = newShardRouting("test", 2, "b", true, STARTED);
        AllocationDecider decider = new AllocationDecider() {
            @Override
            public Decision canAllocate(ShardRouting shard, RoutingNode node, RoutingAllocation allocation) {
                return node.nodeId().equals("c") ? Decision.NO : Decision.YES;
            }
        };
        RoutingAllocation view = simulation(state(x, y, z), new AllocationDeciders(List.of(decider)), ClusterInfo.EMPTY);
        DesiredPlacement plan = project(view, new Target(x, "b"), new Target(y, "c"), new Target(z, "d"));
        assertEquals(List.of(new Target(x, "d"), new Target(y, "c")), MovementOptimizer.optimize(plan, view, () -> false).data());
    }

    public void testCancellationDiscardsPartialWork() {
        RoutingAllocation view = simulation(state(x, y), yesAllocationDeciders(), ClusterInfo.EMPTY);
        DesiredPlacement plan = project(view, new Target(x, "b"), new Target(y, "c"));
        assertSame(plan, MovementOptimizer.optimize(plan, view, () -> true));
        AtomicInteger checks = new AtomicInteger();
        assertSame(plan, MovementOptimizer.optimize(plan, view, () -> checks.incrementAndGet() > 3));
    }

    public void testLargerShardCannotConsumeUnaccountedDisk() {
        Map<String, DiskUsage> usage = Map.of("c", new DiskUsage("c", "c", "/path", 1000L, 220L));
        Map<String, Long> sizes = Map.of(shardIdentifierFromRouting(x), 90L, shardIdentifierFromRouting(y), 60L);
        ClusterInfo info = new ClusterInfo(usage, usage, sizes, Map.of(), Map.of(), Map.of(), Map.of());
        RoutingAllocation view = simulation(state(x, y), yesAllocationDeciders(), info);
        DesiredPlacement plan = project(view, new Target(x, "b"), new Target(y, "c"));
        assertSame(plan, MovementOptimizer.optimize(plan, view, () -> false));
    }
}
