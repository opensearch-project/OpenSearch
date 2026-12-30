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
import org.opensearch.cluster.ClusterModule;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.OpenSearchAllocationTestCase;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.NodeGroup;
import org.opensearch.cluster.routing.RoutingNodes;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.UnassignedInfo;
import org.opensearch.cluster.routing.allocation.RoutingAllocation;
import org.opensearch.cluster.routing.allocation.decider.AllocationDecider;
import org.opensearch.cluster.routing.allocation.decider.AllocationDeciders;
import org.opensearch.cluster.routing.allocation.decider.Decision;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.snapshots.SnapshotShardSizeInfo;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.opensearch.cluster.routing.ShardRoutingState.INITIALIZING;
import static org.opensearch.cluster.routing.ShardRoutingState.STARTED;
import static org.opensearch.cluster.routing.TestShardRouting.newShardRouting;

public class DesiredPlacementPlannerTests extends OpenSearchAllocationTestCase {
    private final Settings config = Settings.builder()
        .put(BalancedShardsAllocator.DESIRED_PLACEMENT_ENABLED_SETTING.getKey(), true)
        .put("cluster.routing.allocation.allow_rebalance", "always")
        .put("cluster.routing.allocation.cluster_concurrent_rebalance", 1)
        .build();

    private ClusterState initial() {
        return initial(false);
    }

    private ClusterState initial(boolean replicated) {
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder().add(newNode("source")).add(newNode("target"));
        if (replicated) {
            nodes.add(newNode("replica"));
        }
        IndexMetadata.Builder index = IndexMetadata.builder("test")
            .settings(settings(Version.CURRENT))
            .numberOfShards(8)
            .numberOfReplicas(replicated ? 1 : 0);
        IndexRoutingTable.Builder table = IndexRoutingTable.builder(index.build().getIndex());
        for (int i = 0; i < 8; i++) {
            ShardRouting copy = newShardRouting("test", i, "source", true, STARTED);
            table.addShard(copy);
            if (replicated) {
                ShardRouting replica = newShardRouting(copy.shardId(), "replica", false, STARTED);
                index.putInSyncAllocationIds(i, Set.of(copy.allocationId().getId(), replica.allocationId().getId()));
                table.addShard(replica);
            } else {
                index.putInSyncAllocationIds(i, Set.of(copy.allocationId().getId()));
            }
        }
        return ClusterState.builder(ClusterName.DEFAULT)
            .nodes(nodes)
            .metadata(Metadata.builder().put(index))
            .routingTable(RoutingTable.builder().add(table).build())
            .build();
    }

    private RoutingAllocation live(ClusterState state) {
        ClusterSettings settings = new ClusterSettings(config, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        RoutingAllocation live = newRoutingAllocation(
            new AllocationDeciders(ClusterModule.createAllocationDeciders(config, settings, List.of())),
            state
        );
        live.debugDecision(false);
        return live;
    }

    private BalancedShardsAllocator enabledAllocator() {
        BalancedShardsAllocator allocator = new BalancedShardsAllocator(config);
        allocator.initializeDesiredPlacement();
        return allocator;
    }

    public void testDefaultAndResetClearCachedPlacement() {
        ClusterState state = initial();
        ClusterSettings settings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        BalancedShardsAllocator allocator = new BalancedShardsAllocator(Settings.EMPTY, settings);
        allocator.initializeDesiredPlacement();
        assertNull(allocator.planner());
        RoutingAllocation stock = live(state);
        allocator.allocate(stock);
        assertEquals(1, stock.routingNodes().getRelocatingShardCount());

        settings.applySettings(config);
        DesiredPlacementPlanner planner = allocator.planner();
        RoutingAllocation explicit = live(state);
        explicit.debugDecision(true);
        allocator.allocate(explicit);
        assertEquals(1, explicit.routingNodes().getRelocatingShardCount());
        assertEquals(0, planner.computations());

        allocator.allocate(live(state));
        assertEquals(1, planner.computations());
        settings.applySettings(Settings.EMPTY);
        assertNull(allocator.planner());
        RoutingAllocation reset = live(state);
        allocator.allocate(reset);
        assertEquals(1, reset.routingNodes().getRelocatingShardCount());
        settings.applySettings(config);
        allocator.allocate(live(state));
        assertEquals(2, planner.computations());
    }

    public void testFirstReroutePlansAndExecutesWithoutCallback() {
        ClusterState state = initial();
        BalancedShardsAllocator allocator = enabledAllocator();
        allocator.setRerouteService((reason, priority, listener) -> fail(reason));
        RoutingAllocation allocation = live(state);
        allocator.allocate(allocation);
        assertEquals(1, allocator.planner().computations());
        assertEquals(1, allocation.routingNodes().getRelocatingShardCount());
        assertEquals(0, state.getRoutingNodes().getRelocatingShardCount());
    }

    public void testPendingFetchAndEarlierMovesDeferPlanning() {
        ClusterState state = initial();
        BalancedShardsAllocator allocator = enabledAllocator();
        RoutingAllocation pending = live(state);
        pending.setHasPendingAsyncFetch();
        allocator.allocate(pending);
        assertFalse(pending.routingNodesChanged());
        RoutingAllocation changed = live(state);
        ShardRouting shard = state.routingTable().shardRoutingTable("test", 0).primaryShard();
        changed.routingNodes().relocateShard(shard, "target", -1, changed.changes());
        allocator.allocate(changed);
        assertEquals(0, allocator.planner().computations());
        assertEquals(1, changed.routingNodes().getRelocatingShardCount());
    }

    public void testTimeoutDiscardsPartialPlanAndFollowUpMakesProgress() {
        ClusterState state = initial();
        AtomicBoolean expire = new AtomicBoolean(true);
        BalancedShardsAllocator allocator = new BalancedShardsAllocator(config) {
            @Override
            protected boolean allocatorTimedOut() {
                return expire.get() && planner().simulationPasses() > 0;
            }
        };
        allocator.initializeDesiredPlacement();
        AtomicInteger reroutes = new AtomicInteger();
        allocator.setRerouteService((reason, priority, listener) -> reroutes.incrementAndGet());
        RoutingAllocation first = live(state);
        allocator.allocate(first);
        assertFalse(first.routingNodesChanged());
        assertEquals(1, reroutes.get());
        expire.set(false);
        RoutingAllocation followUp = live(state);
        allocator.allocate(followUp);
        assertEquals(1, followUp.routingNodes().getRelocatingShardCount());
        assertEquals(1, allocator.planner().computations());
        assertEquals(0, allocator.planner().reuses());
        assertEquals(1, reroutes.get());
        allocator.allocate(live(state));
        assertEquals(2, allocator.planner().computations());
    }

    private BalancedShardsAllocator expiringAllocator(BooleanSupplier expired, AtomicInteger reroutes) {
        BalancedShardsAllocator allocator = new BalancedShardsAllocator(config) {
            @Override
            protected boolean allocatorTimedOut() {
                return expired.getAsBoolean();
            }
        };
        allocator.initializeDesiredPlacement();
        allocator.setRerouteService((reason, priority, listener) -> reroutes.incrementAndGet());
        return allocator;
    }

    public void testRerouteBudgetExhaustedBeforePlanning() {
        ClusterState state = initial();
        AtomicBoolean expired = new AtomicBoolean(true);
        AtomicInteger reroutes = new AtomicInteger();
        BalancedShardsAllocator allocator = expiringAllocator(expired::get, reroutes);
        RoutingAllocation first = live(state);
        allocator.allocate(first);
        assertFalse(first.routingNodesChanged());
        assertEquals(0, allocator.planner().computations());
        assertEquals(1, reroutes.get());
        expired.set(false);
        RoutingAllocation retry = live(state);
        allocator.allocate(retry);
        assertEquals(1, allocator.planner().computations());
        assertEquals(1, retry.routingNodes().getRelocatingShardCount());
    }

    public void testTimeoutWhileOrderingIndices() {
        AtomicBoolean expired = new AtomicBoolean();
        AllocationDecider decider = new AllocationDecider() {
            @Override
            public Decision canRebalance(RoutingAllocation allocation) {
                // The simulation checks eligibility immediately before it orders the indices.
                expired.set(allocation.isSimulating());
                return Decision.YES;
            }
        };
        assertPlanningTimeout(decider, expired::get);
    }

    public void testTimeoutWhileScanningCandidates() {
        AtomicBoolean expired = new AtomicBoolean();
        AllocationDecider decider = new AllocationDecider() {
            @Override
            public Decision canRebalance(ShardRouting shard, RoutingAllocation allocation) {
                assertTrue(allocation.isSimulating());
                assertFalse("the scan must stop after the first rejected candidate", expired.getAndSet(true));
                return Decision.THROTTLE;
            }
        };
        assertPlanningTimeout(decider, expired::get);
    }

    public void testTimeoutBetweenSimulatedRecoveryCompletions() {
        AtomicReference<RoutingAllocation> simulation = new AtomicReference<>();
        AllocationDecider decider = new AllocationDecider() {
            @Override
            public Decision canRebalance(RoutingAllocation allocation) {
                if (allocation.isSimulating()) {
                    simulation.set(allocation);
                }
                return Decision.YES;
            }
        };
        assertPlanningTimeout(
            decider,
            () -> simulation.get() != null && simulation.get().routingNodes().node("target").shardsWithState(STARTED).isEmpty() == false
        );
        assertEquals(1, simulation.get().routingNodes().node("target").shardsWithState(STARTED).size());
        assertTrue(simulation.get().routingNodes().getRelocatingShardCount() > 0);
    }

    private void assertPlanningTimeout(AllocationDecider decider, BooleanSupplier expired) {
        ClusterState state = initial();
        AtomicBoolean firstRun = new AtomicBoolean(true);
        AtomicInteger reroutes = new AtomicInteger();
        BalancedShardsAllocator allocator = expiringAllocator(() -> firstRun.get() && expired.getAsBoolean(), reroutes);
        RoutingAllocation first = newRoutingAllocation(new AllocationDeciders(List.of(decider)), state);
        first.debugDecision(false);
        allocator.allocate(first);
        assertTrue(expired.getAsBoolean());
        assertFalse(first.routingNodesChanged());
        assertEquals(0, state.getRoutingNodes().node("target").size());
        assertEquals(1, reroutes.get());
        firstRun.set(false);
        RoutingAllocation followUp = live(state);
        allocator.allocate(followUp);
        assertEquals(1, followUp.routingNodes().getRelocatingShardCount());
        assertEquals(1, allocator.planner().computations());
        assertEquals(0, allocator.planner().reuses());
        assertEquals(1, reroutes.get());
        assertFalse(allocator.planner().currentFor(live(state)).fallback());
        assertEquals(2, allocator.planner().computations());
    }

    public void testTimeoutDuringCacheValidationDiscardsPlacement() {
        AtomicBoolean expired = new AtomicBoolean();
        BalancedShardsAllocator allocator = expiringAllocator(expired::get, new AtomicInteger());
        ClusterState state = initial();
        RoutingAllocation first = live(state);
        allocator.allocate(first);
        ClusterState moved = start(state, first, first.routingNodes().shardsWithState(INITIALIZING).get(0));
        DesiredPlacementPlanner planner = allocator.planner();
        expired.set(true);
        assertTrue(planner.currentFor(live(moved)).fallback());
        assertEquals(0, planner.reuses());
        expired.set(false);
        // Allow one live pass before trying a new plan.
        assertTrue(planner.currentFor(live(moved)).fallback());
        assertEquals(3, planner.currentFor(live(moved)).data().size());
        assertEquals(2, planner.computations());
    }

    public void testTimeoutAfterFirstLiveMovePreservesProgress() {
        ClusterState state = initial();
        RoutingAllocation first = newRoutingAllocation(yesAllocationDeciders(), state);
        first.debugDecision(false);
        AtomicBoolean firstRun = new AtomicBoolean(true);
        AtomicInteger reroutes = new AtomicInteger();
        BalancedShardsAllocator allocator = expiringAllocator(
            () -> firstRun.get() && first.routingNodes().getRelocatingShardCount() > 0,
            reroutes
        );
        allocator.allocate(first);
        assertEquals(1, first.routingNodes().getRelocatingShardCount());
        assertEquals(1, reroutes.get());
        ShardRouting arrival = first.routingNodes().shardsWithState(INITIALIZING).get(0);
        ClusterState moved = start(state, first, arrival);
        firstRun.set(false);
        RoutingAllocation followUp = live(moved);
        allocator.allocate(followUp);
        assertEquals(1, followUp.routingNodes().getRelocatingShardCount());
        assertTrue(followUp.routingNodes().node("target").getByShardId(arrival.shardId()).started());
        assertEquals(1, allocator.planner().reuses());
        assertEquals(1, reroutes.get());
    }

    public void testPlanningFailurePropagatesWithoutPoisoningTheNextReroute() {
        ClusterState state = initial();
        BalancedShardsAllocator allocator = enabledAllocator();
        Thread caller = Thread.currentThread();
        AllocationDecider failing = new AllocationDecider() {
            @Override
            public Decision canRebalance(RoutingAllocation allocation) {
                if (allocation.isSimulating()) {
                    assertSame(caller, Thread.currentThread());
                    throw new IllegalStateException("failed simulation");
                }
                return Decision.YES;
            }
        };
        RoutingAllocation first = newRoutingAllocation(new AllocationDeciders(List.of(failing)), state);
        first.debugDecision(false);
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> allocator.allocate(first));
        assertEquals("failed simulation", e.getMessage());
        assertFalse(first.routingNodesChanged());
        RoutingAllocation retry = live(state);
        allocator.allocate(retry);
        assertEquals(1, retry.routingNodes().getRelocatingShardCount());
        assertEquals(1, allocator.planner().computations());
    }

    public void testNewDiskSnapshotReplansInline() {
        ClusterState state = initial();
        BalancedShardsAllocator allocator = enabledAllocator();
        RoutingAllocation first = live(state);
        allocator.allocate(first);
        ClusterInfo changed = new ClusterInfo(Map.of(), Map.of(), Map.of("new", 10L), Map.of(), Map.of(), Map.of(), Map.of());
        RoutingAllocation next = new RoutingAllocation(
            first.deciders(),
            new RoutingNodes(state, false),
            state,
            changed,
            SnapshotShardSizeInfo.EMPTY,
            System.nanoTime()
        );
        allocator.allocate(next);
        assertEquals(2, allocator.planner().computations());
        assertEquals(1, next.routingNodes().getRelocatingShardCount());
    }

    public void testDiscardedRerouteDoesNotConsumeTargets() {
        ClusterState state = initial();
        BalancedShardsAllocator allocator = enabledAllocator();
        DesiredPlacement plan = allocator.planner().currentFor(live(state));
        assertEquals(4, plan.data().size());
        for (int i = 0; i < 2; i++) {
            RoutingAllocation preview = live(state);
            allocator.allocate(preview);
            List<ShardRouting> transfers = preview.routingNodes().shardsWithState(INITIALIZING);
            assertEquals(1, transfers.size());
            assertEquals(plan.data().get(0).id(), transfers.get(0).shardId());
        }
        assertEquals(2, allocator.planner().reuses());
        assertTrue(state.getRoutingNodes().shardsWithState(INITIALIZING).isEmpty());
    }

    public void testConstrainedEndpointCanRemainAboveAverage() {
        // Both nodes own two copies. Only one index can spread, so a legal move leaves the target above the mean.
        Metadata.Builder metadata = Metadata.builder();
        RoutingTable.Builder routing = RoutingTable.builder();
        for (String name : List.of("mobile", "fixed")) {
            Settings.Builder settings = settings(Version.CURRENT);
            String owner = "source";
            if (name.equals("fixed")) {
                settings.put("index.routing.allocation.require._id", "target");
                owner = "target";
            }
            IndexMetadata.Builder index = IndexMetadata.builder(name).settings(settings).numberOfShards(2).numberOfReplicas(0);
            IndexRoutingTable.Builder table = IndexRoutingTable.builder(index.build().getIndex());
            for (int i = 0; i < 2; i++) {
                ShardRouting shard = newShardRouting(name, i, owner, true, STARTED);
                table.addShard(shard);
                index.putInSyncAllocationIds(i, Set.of(shard.allocationId().getId()));
            }
            metadata.put(index);
            routing.add(table);
        }
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(newNode("source")).add(newNode("target")))
            .metadata(metadata)
            .routingTable(routing.build())
            .build();
        BalancedShardsAllocator allocator = enabledAllocator();
        DesiredPlacementPlanner planner = allocator.planner();
        RoutingAllocation allocation = live(state);
        assertFalse(planner.currentFor(allocation).fallback());
        assertEquals(1, planner.currentFor(allocation).data().size());
        allocator.allocate(allocation);
        assertEquals(1, allocation.routingNodes().node("target").shardsWithState("mobile", INITIALIZING).size());
    }

    private ShardRouting completeMove(RoutingAllocation view, ShardRouting source, String destination) {
        ShardRouting target = view.routingNodes().relocateShard(source, destination, -1L, view.changes()).v2();
        return view.routingNodes().startShard(LogManager.getLogger(getClass()), target, view.changes());
    }

    public void testOnlyFinalOwnerSurvivesMultiHopAndRoundTrip() {
        ClusterState base = initial();
        ClusterState state = ClusterState.builder(base).nodes(DiscoveryNodes.builder(base.nodes()).add(newNode("middle"))).build();
        RoutingAllocation view = live(state);
        ShardRouting source = state.routingTable().shardRoutingTable("test", 0).primaryShard();
        ShardRouting middle = completeMove(view, source, "middle");
        ShardRouting end = completeMove(view, middle, "target");
        var plan = DesiredPlacement.between(state.routingTable(), view.routingNodes(), Set.of(source.shardId()));
        assertEquals(List.of(new DesiredPlacement.Target(source, "target")), plan.data());
        completeMove(view, end, "source");
        assertTrue(DesiredPlacement.between(state.routingTable(), view.routingNodes(), Set.of(source.shardId())).empty());
        assertTrue(state.routingTable().shardRoutingTable("test", 0).primaryShard().started());
    }

    public void testReplicaMatchingRetainsCommonOwners() {
        IndexMetadata.Builder index = IndexMetadata.builder("test")
            .settings(settings(Version.CURRENT))
            .numberOfShards(1)
            .numberOfReplicas(2);
        ShardId id = new ShardId(index.build().getIndex(), 0);
        ShardRouting primary = newShardRouting(id, "p", true, STARTED);
        ShardRouting first = newShardRouting(id, "a", false, STARTED);
        ShardRouting second = newShardRouting(id, "b", false, STARTED);
        index.putInSyncAllocationIds(
            0,
            Set.of(primary.allocationId().getId(), first.allocationId().getId(), second.allocationId().getId())
        );
        IndexRoutingTable.Builder table = IndexRoutingTable.builder(id.getIndex()).addShard(primary).addShard(first).addShard(second);
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(newNode("p")).add(newNode("a")).add(newNode("b")).add(newNode("c")))
            .metadata(Metadata.builder().put(index))
            .routingTable(RoutingTable.builder().add(table).build())
            .build();
        RoutingAllocation view = live(state);
        completeMove(view, first, "c");
        completeMove(view, second, "a");
        var plan = DesiredPlacement.between(state.routingTable(), view.routingNodes(), Set.of(id));
        assertEquals(List.of(new DesiredPlacement.Target(second, "c")), plan.data());
    }

    private ClusterState joinedCluster(int populatedNodes, int indices, int shards) {
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder();
        for (int i = 0; i < 12; i++) {
            nodes.add(newNode("node" + i));
        }
        Metadata.Builder metadata = Metadata.builder();
        RoutingTable.Builder routing = RoutingTable.builder();
        for (int i = 0; i < indices; i++) {
            IndexMetadata.Builder index = IndexMetadata.builder("test" + i)
                .settings(settings(Version.CURRENT).put("index.uuid", "idx-" + i))
                .numberOfShards(shards)
                .numberOfReplicas(0);
            IndexRoutingTable.Builder table = IndexRoutingTable.builder(index.build().getIndex());
            for (int j = 0; j < shards; j++) {
                ShardId id = new ShardId(index.build().getIndex(), j);
                ShardRouting copy = newShardRouting(id, "node" + ((shards * i + j) % populatedNodes), true, STARTED);
                table.addShard(copy);
                index.putInSyncAllocationIds(j, Set.of(copy.allocationId().getId()));
            }
            metadata.put(index);
            routing.add(table);
        }
        return ClusterState.builder(ClusterName.DEFAULT).nodes(nodes).metadata(metadata).routingTable(routing.build()).build();
    }

    public void testJoiningNodeNeverSendsBackAnArrivalUnderThrottling() {
        // Eleven nodes have 192 shards between them. Filling the twelfth requires exactly 16 direct transfers.
        ClusterState state = joinedCluster(11, 24, 8);
        BalancedShardsAllocator allocator = enabledAllocator();
        DesiredPlacementPlanner planner = allocator.planner();
        for (int i = 0; i <= 16; i++) {
            RoutingAllocation allocation = live(state);
            allocator.allocate(allocation);
            assertEquals(i == 16 ? 0 : 1, allocation.routingNodes().getRelocatingShardCount());
            if (i < 16) {
                ShardRouting arrival = allocation.routingNodes().shardsWithState(INITIALIZING).get(0);
                assertEquals("node11", arrival.currentNodeId());
                state = start(state, allocation, arrival);
            }
        }
        for (var node : state.getRoutingNodes()) {
            assertEquals(16, node.numberOfOwningShards());
        }
        assertEquals(2, planner.computations());
    }

    private ClusterState start(ClusterState state, RoutingAllocation allocation, ShardRouting arrival) {
        allocation.routingNodes().startShard(LogManager.getLogger(getClass()), arrival, allocation.changes());
        return publish(state, allocation);
    }

    private ClusterState publish(ClusterState state, RoutingAllocation allocation) {
        RoutingTable table = RoutingTable.builder().updateNodes(state.routingTable().version(), allocation.routingNodes()).build();
        return ClusterState.builder(state).routingTable(table).metadata(allocation.updateMetadataWithRoutingChanges(table)).build();
    }

    public void testInFlightMoveReusesPlanAndCancelledRecoveryCanRetry() {
        assertCancelledRecoveryCanRetry(initial());
        assertCancelledRecoveryCanRetry(initial(true));
    }

    private void assertCancelledRecoveryCanRetry(ClusterState state) {
        BalancedShardsAllocator allocator = enabledAllocator();
        RoutingAllocation first = live(state);
        allocator.allocate(first);
        ClusterState inFlight = publish(state, first);
        RoutingAllocation next = live(inFlight);
        allocator.allocate(next);
        assertFalse(next.routingNodesChanged());
        assertEquals(1, allocator.planner().reuses());
        assertEquals(1, next.routingNodes().getRelocatingShardCount());

        ShardRouting failed = next.routingNodes().shardsWithState(INITIALIZING).get(0);
        next.routingNodes()
            .failShard(
                logger,
                failed,
                new UnassignedInfo(UnassignedInfo.Reason.REROUTE_CANCELLED, "cancel recovery"),
                inFlight.metadata().getIndexSafe(failed.index()),
                next.changes()
            );
        ClusterState cancelled = publish(inFlight, next);
        RoutingAllocation retry = live(cancelled);
        allocator.allocate(retry);
        assertEquals(2, allocator.planner().computations());
        assertEquals(1, retry.routingNodes().getRelocatingShardCount());
        ShardRouting replacement = retry.routingNodes().shardsWithState(INITIALIZING).get(0);
        assertEquals(failed.shardId(), replacement.shardId());
        assertEquals(failed.primary(), replacement.primary());
        assertEquals(failed.currentNodeId(), replacement.currentNodeId());
        assertNotEquals(failed.allocationId(), replacement.allocationId());
        ClusterState recovered = start(cancelled, retry, replacement);
        ShardRouting started = recovered.getRoutingNodes().node("target").getByShardId(failed.shardId());
        assertTrue(started.started());
        assertEquals(replacement.allocationId().getId(), started.allocationId().getId());
    }

    public void testUnexpectedMoveInvalidatesPlanEvenWhenOtherTransfersArePending() {
        ClusterState base = initial();
        ClusterState state = ClusterState.builder(base).nodes(DiscoveryNodes.builder(base.nodes()).add(newNode("third"))).build();
        DesiredPlacementPlanner planner = enabledAllocator().planner();
        DesiredPlacement initial = planner.currentFor(live(state));
        DesiredPlacement.Target target = initial.data().get(0);
        String other = target.destination().equals("third") ? "target" : "third";
        ShardRouting shard = state.routingTable().shardRoutingTable(target.id()).primaryShard();
        RoutingAllocation manual = live(state);
        manual.routingNodes().relocateShard(shard, other, -1, manual.changes());
        DesiredPlacement updated = planner.currentFor(live(publish(state, manual)));
        assertNotSame(initial, updated);
        assertFalse(updated.data().contains(target));
        assertEquals(2, planner.computations());
    }

    public void testUnrelatedRelocationInvalidatesPlan() {
        ClusterState state = initial();
        DesiredPlacementPlanner planner = enabledAllocator().planner();
        DesiredPlacement plan = planner.currentFor(live(state));
        ShardRouting unplanned = state.getRoutingNodes()
            .node("source")
            .shardsWithState(STARTED)
            .stream()
            .filter(shard -> plan.data().stream().noneMatch(target -> target.id().equals(shard.shardId())))
            .findFirst()
            .orElseThrow();
        RoutingAllocation manual = live(state);
        completeMove(manual, unplanned, "target");
        assertNotSame(plan, planner.currentFor(live(publish(state, manual))));
    }

    public void testFailedReplicaRecoveredOnSameNodeCannotConsumeStaleTarget() {
        ClusterState state = initial(true);
        DesiredPlacementPlanner planner = enabledAllocator().planner();
        DesiredPlacement plan = planner.currentFor(live(state));
        DesiredPlacement.Target stale = plan.data().stream().filter(t -> t.primary() == false).findFirst().orElseThrow();
        RoutingAllocation failure = live(state);
        ShardRouting replica = failure.routingNodes().node(stale.source()).getByShardId(stale.id());
        failure.routingNodes()
            .failShard(
                logger,
                replica,
                new UnassignedInfo(UnassignedInfo.Reason.ALLOCATION_FAILED, "replica failed"),
                state.metadata().getIndexSafe(replica.index()),
                failure.changes()
            );
        ClusterState failed = publish(state, failure);
        RoutingAllocation recovery = live(failed);
        var unassigned = recovery.routingNodes().unassigned().iterator();
        assertEquals(stale.id(), unassigned.next().shardId());
        ShardRouting initializing = unassigned.initialize(stale.source(), null, -1L, recovery.changes());
        ClusterState recovered = start(failed, recovery, initializing);
        ShardRouting replacement = recovered.getRoutingNodes().node(stale.source()).getByShardId(stale.id());
        assertNotEquals(stale.allocationId(), replacement.allocationId().getId());
        DesiredPlacement updated = planner.currentFor(live(recovered));
        assertNotSame(plan, updated);
        assertFalse(updated.data().contains(stale));
        assertTrue(updated.data().stream().anyMatch(t -> t.matches(replacement)));
    }

    public void testPrimaryPromotionInvalidatesPlanEvenWhenOwnersAreUnchanged() {
        ClusterState state = initial(true);
        DesiredPlacementPlanner planner = enabledAllocator().planner();
        DesiredPlacement plan = planner.currentFor(live(state));
        DesiredPlacement.Target stale = plan.data().get(0);
        IndexRoutingTable.Builder table = IndexRoutingTable.builder(stale.id().getIndex());
        for (var group : state.routingTable().index("test")) {
            for (ShardRouting copy : group) {
                if (copy.shardId().equals(stale.id())) {
                    copy = copy.primary() ? copy.moveActivePrimaryToReplica() : copy.moveActiveReplicaToPrimary();
                }
                table.addShard(copy);
            }
        }
        ClusterState promoted = ClusterState.builder(state).routingTable(RoutingTable.builder().add(table).build()).build();
        DesiredPlacement updated = planner.currentFor(live(promoted));
        assertNotSame(plan, updated);
        assertFalse(updated.data().contains(stale));
        assertEquals(2, planner.computations());
    }

    public void testBlockedPlanFindsLegalAlternativeAndConverges() {
        ClusterState initial = initial();
        BalancedShardsAllocator allocator = enabledAllocator();
        DesiredPlacement original = allocator.planner().currentFor(live(initial));
        assertEquals(4, original.data().size());
        // Exercise the execution guard directly. All original targets are now excluded and no recovery is pending.
        Settings exclude = Settings.builder().put("index.routing.allocation.exclude._id", "target").build();
        ClusterState restricted = ClusterState.builder(initial)
            .nodes(DiscoveryNodes.builder(initial.nodes()).add(newNode("alternative")))
            .metadata(Metadata.builder(initial.metadata()).updateSettings(exclude, "test"))
            .build();
        RoutingAllocation fallback = live(restricted);
        allocator.newLocalShardsBalancer(fallback, NodeGroup.DATA, () -> false).reconcile(original);
        assertEquals(1, fallback.routingNodes().getRelocatingShardCount());
        ShardRouting arrival = fallback.routingNodes().shardsWithState(INITIALIZING).get(0);
        assertEquals("alternative", arrival.currentNodeId());
        ClusterState moved = start(restricted, fallback, arrival);
        Settings reset = Settings.builder().put("index.routing.allocation.exclude._id", "").build();
        ClusterState state = ClusterState.builder(moved).metadata(Metadata.builder(moved.metadata()).updateSettings(reset, "test")).build();
        for (int round = 0; round < 8; round++) {
            RoutingAllocation next = live(state);
            allocator.allocate(next);
            if (next.routingNodesChanged() == false) {
                for (var node : state.getRoutingNodes()) {
                    int copies = node.numberOfOwningShards();
                    assertTrue(copies == 2 || copies == 3);
                }
                return;
            }
            assertEquals(1, next.routingNodes().getRelocatingShardCount());
            state = start(state, next, next.routingNodes().shardsWithState(INITIALIZING).get(0));
        }
        fail("balancing did not settle after lifting the exclusion");
    }

    public void testDestinationAlreadyHoldingReplicaDoesNotBlockNextTarget() {
        ClusterState state = initial(true);
        RoutingAllocation allocation = live(state);
        ShardRouting first = state.routingTable().shardRoutingTable("test", 0).primaryShard();
        ShardRouting second = state.routingTable().shardRoutingTable("test", 1).primaryShard();
        DesiredPlacement plan = new DesiredPlacement(
            List.of(new DesiredPlacement.Target(first, "replica"), new DesiredPlacement.Target(second, "target")),
            List.of(),
            false
        );
        enabledAllocator().newLocalShardsBalancer(allocation, NodeGroup.DATA, () -> false).reconcile(plan);
        assertEquals(1, allocation.routingNodes().getRelocatingShardCount());
        assertTrue(allocation.routingNodes().node("source").getByShardId(first.shardId()).started());
        assertTrue(allocation.routingNodes().node("replica").getByShardId(first.shardId()).started());
        assertTrue(allocation.routingNodes().node("target").getByShardId(second.shardId()).initializing());
    }

    public void testMultiPassPlanReachesEveryOwnerUnderSingleSlotLimit() {
        ClusterState state = joinedCluster(6, 24, 8);
        BalancedShardsAllocator allocator = enabledAllocator();
        DesiredPlacementPlanner planner = allocator.planner();
        var plan = planner.currentFor(live(state));
        assertFalse(plan.fallback());
        assertTrue(planner.simulationPasses() > 2);
        assertTrue(planner.simulatedMoves() > plan.data().size());
        // Six new nodes need 16 shards each. No existing node needs to replace an outgoing shard.
        assertEquals(96, plan.data().size());
        for (var target : plan.data()) {
            assertEquals(0, state.getRoutingNodes().node(target.destination()).size());
        }
        executeSingleSlotPlan(state, planner, allocator, plan);
    }

    public void testCrossIndexTransfersThroughTheSameNodeStillComplete() {
        // With two primaries per index the planner fills some nodes using a different index than the one sent away.
        ClusterState state = joinedCluster(10, 120, 2);
        BalancedShardsAllocator allocator = enabledAllocator();
        DesiredPlacementPlanner planner = allocator.planner();
        var plan = planner.currentFor(live(state));
        assertTrue(
            plan.data()
                .stream()
                .anyMatch(
                    a -> plan.data()
                        .stream()
                        .anyMatch(b -> a.source().equals(b.destination()) && a.id().getIndex().equals(b.id().getIndex()) == false)
                )
        );
        executeSingleSlotPlan(state, planner, allocator, plan);
    }

    private void executeSingleSlotPlan(
        ClusterState state,
        DesiredPlacementPlanner planner,
        BalancedShardsAllocator allocator,
        DesiredPlacement plan
    ) {
        for (int i = 0; i < plan.data().size(); i++) {
            RoutingAllocation allocation = live(state);
            assertSame(plan, planner.currentFor(allocation));
            allocator.allocate(allocation);
            var starts = allocation.routingNodes().shardsWithState(INITIALIZING);
            assertEquals(1, starts.size());
            state = start(state, allocation, starts.get(0));
        }
        for (var target : plan.data()) {
            assertEquals(target.destination(), state.routingTable().shardRoutingTable(target.id()).primaryShard().currentNodeId());
        }
        assertTrue(planner.currentFor(live(state)).empty());
        assertEquals(2, planner.computations());
    }

    public void testTopologyChangesInvalidatePlacement() {
        ClusterState state = initial();
        DesiredPlacementPlanner planner = enabledAllocator().planner();
        DesiredPlacement plan = planner.currentFor(live(state));
        ClusterState joined = ClusterState.builder(state).nodes(DiscoveryNodes.builder(state.nodes()).add(newNode("third"))).build();
        DesiredPlacement updated = planner.currentFor(live(joined));
        assertNotSame(plan, updated);
        assertTrue(updated.data().stream().anyMatch(t -> t.destination().equals("third")));
        assertEquals(2, planner.computations());
    }

    public void testExpectedProgressReusesTargetsButPolicyChangeReplans() {
        ClusterState state = initial();
        BalancedShardsAllocator allocator = enabledAllocator();
        DesiredPlacementPlanner planner = allocator.planner();
        DesiredPlacement plan = planner.currentFor(live(state));
        RoutingAllocation allocation = live(state);
        allocator.allocate(allocation);
        ClusterState moved = start(state, allocation, allocation.routingNodes().shardsWithState(INITIALIZING).get(0));
        assertSame(plan, planner.currentFor(live(moved)));
        Settings restrict = Settings.builder().put("index.routing.allocation.include._id", "source").build();
        ClusterState restricted = ClusterState.builder(state)
            .metadata(Metadata.builder(state.metadata()).updateSettings(restrict, "test"))
            .build();
        assertTrue(planner.currentFor(live(restricted)).empty());
        assertEquals(2, planner.computations());
    }
}
