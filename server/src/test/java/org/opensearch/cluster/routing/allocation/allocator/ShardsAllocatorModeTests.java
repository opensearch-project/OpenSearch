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
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.EmptyClusterInfoService;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.RerouteService;
import org.opensearch.cluster.routing.RoutingChangesObserver;
import org.opensearch.cluster.routing.RoutingNode;
import org.opensearch.cluster.routing.RoutingNodes;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.UnassignedInfo;
import org.opensearch.cluster.routing.allocation.AllocationService;
import org.opensearch.cluster.routing.allocation.RemoteShardsBalancerBaseTestCase;
import org.opensearch.cluster.routing.allocation.RerouteMode;
import org.opensearch.cluster.routing.allocation.RoutingAllocation;
import org.opensearch.cluster.routing.allocation.ShardAllocationDecision;
import org.opensearch.cluster.routing.allocation.decider.AllocationDecider;
import org.opensearch.cluster.routing.allocation.decider.AllocationDeciders;
import org.opensearch.cluster.routing.allocation.decider.Decision;
import org.opensearch.cluster.routing.allocation.decider.ReplicaAfterPrimaryActiveAllocationDecider;
import org.opensearch.common.Priority;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.action.ActionListener;
import org.opensearch.test.gateway.TestGatewayAllocator;

import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

public class ShardsAllocatorModeTests extends RemoteShardsBalancerBaseTestCase {

    public void testCustomAllocatorOnlyAdvertisesFullModeByDefault() {
        final AtomicBoolean allocateCalled = new AtomicBoolean();
        final ShardsAllocator allocator = new ShardsAllocator() {
            @Override
            public void allocate(RoutingAllocation allocation) {
                allocateCalled.set(true);
            }

            @Override
            public ShardAllocationDecision decideShardAllocation(ShardRouting shard, RoutingAllocation allocation) {
                return null;
            }
        };

        assertTrue(allocator.supportsRerouteMode(RerouteMode.FULL));
        assertFalse(allocator.supportsRerouteMode(RerouteMode.ALLOCATE_UNASSIGNED));
        assertFalse(allocator.supportsRerouteMode(RerouteMode.ALLOCATE_AND_MOVE));
        assertFalse(allocator.supportsRerouteMode(RerouteMode.MOVE_AND_BALANCE));

        allocator.allocate(null, RerouteMode.FULL, () -> false);
        assertTrue(allocateCalled.get());
    }

    public void testAllocateUnassignedSkipsMoveAndBalance() {
        final TestAllocation testAllocation = createAllocation(1, 1);

        new BalancedShardsAllocator(Settings.EMPTY).allocate(testAllocation.allocation, RerouteMode.ALLOCATE_UNASSIGNED);

        assertTrue(testAllocation.routingNodes.unassigned().isEmpty());
        assertEquals(1, testAllocation.routingNodes.shardsWithState(ShardRoutingState.INITIALIZING).size());
        assertEquals(0, testAllocation.decider.movementChecks.get());
        assertEquals(0, testAllocation.decider.rebalanceChecks.get());
    }

    public void testAllocateAndMoveSkipsBalance() {
        final TestAllocation testAllocation = createAllocation(2, 1);

        new BalancedShardsAllocator(Settings.EMPTY).allocate(testAllocation.allocation, RerouteMode.ALLOCATE_AND_MOVE);

        assertTrue(testAllocation.routingNodes.unassigned().isEmpty());
        assertTrue(testAllocation.decider.movementChecks.get() > 0);
        assertEquals(0, testAllocation.decider.rebalanceChecks.get());
    }

    public void testMoveAndBalanceLeavesUnassignedShardsUntouched() {
        final TestAllocation testAllocation = createAllocation(3, 1);
        final int unassignedBefore = testAllocation.routingNodes.unassigned().size();

        new BalancedShardsAllocator(Settings.EMPTY).allocate(testAllocation.allocation, RerouteMode.MOVE_AND_BALANCE);

        assertEquals(unassignedBefore, testAllocation.routingNodes.unassigned().size());
        assertTrue(testAllocation.decider.movementChecks.get() > 0);
        assertTrue(testAllocation.decider.rebalanceChecks.get() > 0);
    }

    public void testMoveAndBalanceTimeoutMarksAsyncWorkDirtyWithoutSubmittingFullReroute() {
        final TestAllocation testAllocation = createAllocation(1, 0);
        final AtomicBoolean dirty = new AtomicBoolean();
        final BalancedShardsAllocator allocator = new BalancedShardsAllocator(Settings.EMPTY) {
            @Override
            protected boolean allocatorTimedOut(long startTimeNanos, TimeValue timeout) {
                return true;
            }
        };
        allocator.setRerouteService(new RerouteService() {
            @Override
            public void reroute(String reason, Priority priority, ActionListener<ClusterState> listener) {
                fail("timeout continuation must stay in AsyncBalanceService");
            }

            @Override
            public boolean markAsyncBalanceDirty(String reason) {
                dirty.set(true);
                return true;
            }
        });

        allocator.allocate(testAllocation.allocation, RerouteMode.MOVE_AND_BALANCE);

        assertTrue(dirty.get());
    }

    public void testFullRerouteHonorsCancellationDuringRemoteShardAllocation() {
        ClusterState state = createInitialCluster(0, 2, 0, 3);
        RoutingNodes nodes = new RoutingNodes(state, false);
        AtomicInteger checked = new AtomicInteger();
        AllocationDecider decider = new AllocationDecider() {
            @Override
            public Decision canAllocate(ShardRouting shard, RoutingAllocation allocation) {
                checked.incrementAndGet();
                return Decision.NO;
            }
        };
        RoutingAllocation allocation = new RoutingAllocation(
            new AllocationDeciders(Collections.singletonList(decider)),
            nodes,
            state,
            ClusterInfo.EMPTY,
            null,
            System.nanoTime()
        );
        new BalancedShardsAllocator(Settings.EMPTY).allocate(allocation, RerouteMode.FULL, () -> checked.get() > 0);
        assertEquals(1, checked.get());
        assertEquals(3 * PRIMARIES * (1 + REPLICAS), nodes.unassigned().size() + nodes.unassigned().ignored().size());
    }

    public void testCancelledPartialRerouteDiscardsAssignmentsAndCanRetry() {
        ClusterState state = createInitialCluster(0, 2, 0, 1);
        AtomicBoolean cancelled = new AtomicBoolean();
        BalancedShardsAllocator allocator = new BalancedShardsAllocator(Settings.EMPTY) {
            @Override
            public void allocate(RoutingAllocation allocation, RerouteMode mode, Supplier<Boolean> isCancelled) {
                super.allocate(allocation, mode, isCancelled);
                assertFalse(allocation.routingNodes().shardsWithState(ShardRoutingState.INITIALIZING).isEmpty());
                cancelled.set(true);
            }
        };
        AllocationService service = new AllocationService(
            new AllocationDeciders(Collections.singletonList(new ReplicaAfterPrimaryActiveAllocationDecider())),
            new TestGatewayAllocator(),
            allocator,
            EmptyClusterInfoService.INSTANCE,
            SNAPSHOT_INFO_SERVICE_WITH_NO_SHARD_SIZES
        );
        assertSame(state, service.reroute(state, "cancel after assignment", RerouteMode.ALLOCATE_UNASSIGNED, cancelled::get));
        assertEquals(totalShards(1), state.getRoutingNodes().unassigned().size());
        ClusterState retry = service.reroute(state, "retry", RerouteMode.ALLOCATE_UNASSIGNED, () -> false);
        assertFalse(retry.getRoutingNodes().shardsWithState(ShardRoutingState.INITIALIZING).isEmpty());
    }

    public void testOnlyAllocationPassesMarkPrimariesWhenThereAreNoNodes() {
        ClusterState state = createInitialCluster(0, 0, 1, 0);
        RoutingNodes nodes = new RoutingNodes(state, false);
        RoutingAllocation allocation = getRoutingAllocation(state, nodes);
        BalancedShardsAllocator allocator = new BalancedShardsAllocator(Settings.EMPTY);
        allocator.allocate(allocation, RerouteMode.ALLOCATE_UNASSIGNED, () -> true);
        allocator.allocate(allocation, RerouteMode.MOVE_AND_BALANCE);
        for (ShardRouting shard : nodes.unassigned()) {
            assertEquals(UnassignedInfo.AllocationStatus.NO_ATTEMPT, shard.unassignedInfo().getLastAllocationStatus());
        }
        allocator.allocate(allocation, RerouteMode.ALLOCATE_UNASSIGNED);
        for (ShardRouting shard : nodes.unassigned()) {
            assertEquals(
                shard.primary() ? UnassignedInfo.AllocationStatus.DECIDERS_NO : UnassignedInfo.AllocationStatus.NO_ATTEMPT,
                shard.unassignedInfo().getLastAllocationStatus()
            );
        }
    }

    public void testPartialTimeoutFallsBackToNormalReroute() {
        AtomicInteger continuations = new AtomicInteger();
        RerouteService reroute = (reason, priority, listener) -> continuations.incrementAndGet();
        BalancedShardsAllocator allocator = new BalancedShardsAllocator(Settings.EMPTY) {
            @Override
            protected boolean allocatorTimedOut(long startTimeNanos, TimeValue timeout) {
                return true;
            }
        };
        allocator.setRerouteService(reroute);
        allocator.allocate(createAllocation(1, 0).allocation, RerouteMode.MOVE_AND_BALANCE, () -> true);
        assertEquals(0, continuations.get());
        allocator.allocate(createAllocation(1, 0).allocation, RerouteMode.MOVE_AND_BALANCE);
        assertEquals(1, continuations.get());
    }

    public void testRemoteAllocationKeepsEveryShardWhenCancelled() {
        ClusterState state = createInitialCluster(0, 2, 0, 1);
        // Interrupt each checkpoint in turn, including the interval between primaries and replicas.
        for (int budget = 0;; budget++) {
            RoutingNodes nodes = new RoutingNodes(state, false);
            RoutingAllocation allocation = new RoutingAllocation(
                new AllocationDeciders(Collections.singletonList(new ReplicaAfterPrimaryActiveAllocationDecider())),
                nodes,
                state,
                ClusterInfo.EMPTY,
                null,
                System.nanoTime()
            );
            AtomicInteger checks = new AtomicInteger();
            int limit = budget;
            new RemoteShardsBalancer(logger, allocation, () -> checks.getAndIncrement() >= limit).allocateUnassigned();
            int assigned = nodes.shardsWithState(ShardRoutingState.INITIALIZING).size();
            assertEquals(totalShards(1), assigned + nodes.unassigned().size() + nodes.unassigned().ignored().size());
            if (budget == 0) {
                assertEquals(0, assigned);
            }
            if (checks.get() <= budget) {
                assertTrue(assigned >= PRIMARIES);
                break;
            }
        }
    }

    public void testCancelledRemoteMoveAndBalanceLeaveStartedShardsInPlace() {
        ClusterState state = createInitialCluster(0, 2, 0, 1);
        RoutingNodes nodes = new RoutingNodes(state, false);
        String source = getNodeId(0, true);
        RoutingChangesObserver changes = new RoutingChangesObserver.AbstractRoutingChangesObserver();
        for (var it = nodes.unassigned().iterator(); it.hasNext();) {
            if (it.next().primary()) {
                nodes.startShard(logger, it.initialize(source, null, ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE, changes), changes);
            }
        }
        AtomicBoolean cancelled = new AtomicBoolean();
        AllocationDecider decider = new AllocationDecider() {
            @Override
            public Decision canRemain(ShardRouting shard, RoutingNode node, RoutingAllocation allocation) {
                cancelled.set(true);
                return Decision.NO;
            }
        };
        RoutingAllocation allocation = new RoutingAllocation(
            new AllocationDeciders(Collections.singletonList(decider)),
            nodes,
            state,
            ClusterInfo.EMPTY,
            null,
            System.nanoTime()
        );
        RemoteShardsBalancer balancer = new RemoteShardsBalancer(logger, allocation, cancelled::get);
        balancer.moveShards();
        assertTrue(cancelled.get());
        balancer.balance();
        assertEquals(PRIMARIES, nodes.shardsWithState(ShardRoutingState.STARTED).size());
        assertTrue(nodes.shardsWithState(ShardRoutingState.RELOCATING).isEmpty());
        new RemoteShardsBalancer(logger, allocation).balance();
        assertFalse(nodes.shardsWithState(ShardRoutingState.RELOCATING).isEmpty());
    }

    private TestAllocation createAllocation(int startedShardCount, int unassignedShardCount) {
        final Metadata.Builder metadata = Metadata.builder();
        final RoutingTable.Builder routingTable = RoutingTable.builder();
        for (int i = 0; i < startedShardCount + unassignedShardCount; i++) {
            final IndexMetadata indexMetadata = IndexMetadata.builder("index-" + i)
                .settings(settings(Version.CURRENT))
                .numberOfShards(1)
                .numberOfReplicas(0)
                .build();
            metadata.put(indexMetadata, false);
            routingTable.addAsNew(indexMetadata);
        }
        final DiscoveryNode node1 = newNode("node-1");
        final DiscoveryNode node2 = newNode("node-2");
        final ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .metadata(metadata)
            .routingTable(routingTable.build())
            .nodes(DiscoveryNodes.builder().add(node1).add(node2))
            .build();
        final RoutingNodes routingNodes = new RoutingNodes(state, false);
        final RoutingChangesObserver changes = new RoutingChangesObserver.AbstractRoutingChangesObserver();
        final RoutingNodes.UnassignedShards.UnassignedIterator iterator = routingNodes.unassigned().iterator();
        for (int i = 0; i < startedShardCount; i++) {
            iterator.next();
            routingNodes.startShard(logger, iterator.initialize(node1.getId(), null, 0L, changes), changes);
        }
        final CountingAllocationDecider decider = new CountingAllocationDecider();
        final RoutingAllocation allocation = new RoutingAllocation(
            new AllocationDeciders(Collections.singletonList(decider)),
            routingNodes,
            state,
            ClusterInfo.EMPTY,
            null,
            System.nanoTime()
        );
        return new TestAllocation(routingNodes, allocation, decider);
    }

    private static class TestAllocation {
        private final RoutingNodes routingNodes;
        private final RoutingAllocation allocation;
        private final CountingAllocationDecider decider;

        private TestAllocation(RoutingNodes routingNodes, RoutingAllocation allocation, CountingAllocationDecider decider) {
            this.routingNodes = routingNodes;
            this.allocation = allocation;
            this.decider = decider;
        }
    }

    private static class CountingAllocationDecider extends AllocationDecider {
        private final AtomicInteger movementChecks = new AtomicInteger();
        private final AtomicInteger rebalanceChecks = new AtomicInteger();

        @Override
        public Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
            return Decision.ALWAYS;
        }

        @Override
        public Decision canRemain(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
            movementChecks.incrementAndGet();
            return Decision.ALWAYS;
        }

        @Override
        public Decision canMoveAway(ShardRouting shardRouting, RoutingAllocation allocation) {
            movementChecks.incrementAndGet();
            return Decision.ALWAYS;
        }

        @Override
        public Decision canMoveAnyShard(RoutingAllocation allocation) {
            movementChecks.incrementAndGet();
            return Decision.ALWAYS;
        }

        @Override
        public Decision canRebalance(ShardRouting shardRouting, RoutingAllocation allocation) {
            rebalanceChecks.incrementAndGet();
            return Decision.ALWAYS;
        }

        @Override
        public Decision canRebalance(RoutingAllocation allocation) {
            rebalanceChecks.incrementAndGet();
            return Decision.ALWAYS;
        }
    }
}
