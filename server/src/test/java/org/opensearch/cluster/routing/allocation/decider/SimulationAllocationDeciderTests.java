/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation.decider;

import org.opensearch.Version;
import org.opensearch.cluster.ClusterInfo;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.DiskUsage;
import org.opensearch.cluster.OpenSearchAllocationTestCase;
import org.opensearch.cluster.SnapshotsInProgress;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.RoutingNode;
import org.opensearch.cluster.routing.RoutingNodes;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.allocation.RoutingAllocation;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.repositories.IndexId;
import org.opensearch.snapshots.Snapshot;
import org.opensearch.snapshots.SnapshotId;
import org.opensearch.snapshots.SnapshotShardSizeInfo;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.opensearch.cluster.OpenSearchAllocationWithConstraintsTestCase.shardIdentifierFromRouting;
import static org.opensearch.cluster.routing.TestShardRouting.newShardRouting;
import static org.opensearch.cluster.routing.allocation.decider.Decision.Type.NO;
import static org.opensearch.cluster.routing.allocation.decider.Decision.Type.THROTTLE;
import static org.opensearch.cluster.routing.allocation.decider.Decision.Type.YES;

public class SimulationAllocationDeciderTests extends OpenSearchAllocationTestCase {

    public void testFullRecoveryBudgetsOnlyThrottleLiveAllocation() {
        Settings settings = Settings.builder()
            .put("cluster.routing.allocation.cluster_concurrent_rebalance", 1)
            .put("cluster.routing.allocation.cluster_concurrent_recoveries", 1)
            .put("cluster.routing.allocation.node_concurrent_recoveries", 1)
            .build();
        ClusterSettings clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        ConcurrentRecoveriesAllocationDecider cluster = new ConcurrentRecoveriesAllocationDecider(settings, clusterSettings);
        ThrottlingAllocationDecider node = new ThrottlingAllocationDecider(settings, clusterSettings);
        AllocationDeciders deciders = new AllocationDeciders(
            List.of(new ConcurrentRebalanceAllocationDecider(settings, clusterSettings), cluster, node)
        );
        ClusterState state = initialState();
        RoutingAllocation live = liveAllocation(deciders, state, ClusterInfo.EMPTY, settings);
        RoutingAllocation plan = simulation(deciders, state, ClusterInfo.EMPTY, settings);
        assertFalse(live.isSimulating());
        assertTrue(plan.isSimulating());
        assertSame(state, plan.originalState());

        ShardRouting first = state.routingTable().shardRoutingTable("test", 0).primaryShard();
        ShardRouting second = state.routingTable().shardRoutingTable("test", 1).primaryShard();
        for (RoutingAllocation allocation : List.of(live, plan)) {
            RoutingNode target = allocation.routingNodes().node("target");
            assertEquals(YES, deciders.canAllocate(second, target, allocation).type());
            allocation.routingNodes().relocateShard(first, "target", 90, allocation.changes());
            Decision.Type expected = allocation == live ? THROTTLE : YES;
            assertEquals(expected, deciders.canRebalance(allocation).type());
            assertEquals(expected, deciders.canRebalance(second, allocation).type());
            assertEquals(expected, deciders.canMoveAnyShard(allocation).type());
            assertEquals(expected, deciders.canMoveAway(second, allocation).type());
            assertEquals(expected, deciders.canAllocateAnyShardToNode(target, allocation).type());
            assertEquals(expected, cluster.canAllocate(second, target, allocation).type());
            assertEquals(expected, node.canAllocate(second, target, allocation).type());
            // A different target has a free incoming slot but the primary has no outgoing capacity left.
            assertEquals(expected, node.canAllocate(second, allocation.routingNodes().node("other"), allocation).type());
        }
        assertEquals(0, state.getRoutingNodes().getRelocatingShardCount());
        assertEquals(THROTTLE, deciders.canRebalance(live).type());
    }

    public void testSearchRebalanceBudgetRemainsIndependentDuringExecution() {
        Settings settings = Settings.builder().put("cluster.routing.allocation.cluster_concurrent_search_replica_rebalance", 0).build();
        ClusterSettings clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        AllocationDeciders deciders = new AllocationDeciders(List.of(new ConcurrentRebalanceAllocationDecider(settings, clusterSettings)));
        ClusterState state = initialState(true);
        ShardRouting primary = state.routingTable().shardRoutingTable("test", 0).primaryShard();
        ShardRouting search = state.getRoutingNodes().node("search").getByShardId(primary.shardId());
        RoutingAllocation live = liveAllocation(deciders, state, ClusterInfo.EMPTY, settings);
        RoutingAllocation plan = simulation(deciders, state, ClusterInfo.EMPTY, settings);
        assertEquals(YES, deciders.canRebalance(primary, live).type());
        assertEquals(THROTTLE, deciders.canRebalance(search, live).type());
        assertEquals(YES, deciders.canRebalance(search, plan).type());
        assertEquals(THROTTLE, deciders.canRebalance(search, live).type());
    }

    public void testPlacementConstraintsAndSnapshotThrottleStillApply() {
        ClusterState state = initialState();
        ShardRouting first = state.routingTable().shardRoutingTable("test", 0).primaryShard();
        ShardRouting second = state.routingTable().shardRoutingTable("test", 1).primaryShard();
        SnapshotsInProgress.Entry snapshot = SnapshotsInProgress.startedEntry(
            new Snapshot("repo", new SnapshotId("snapshot", "uuid")),
            true,
            false,
            List.of(new IndexId("test", "index-id")),
            List.of(),
            1L,
            1L,
            Map.of(first.shardId(), new SnapshotsInProgress.ShardSnapshotStatus("source", "generation")),
            Map.of(),
            Version.CURRENT,
            false
        );
        state = ClusterState.builder(state).putCustom(SnapshotsInProgress.TYPE, SnapshotsInProgress.of(List.of(snapshot))).build();
        Settings settings = Settings.builder().put("cluster.routing.allocation.node_concurrent_recoveries", 0).build();
        ClusterSettings clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        AllocationDeciders deciders = new AllocationDeciders(
            List.of(
                new ThrottlingAllocationDecider(settings, clusterSettings),
                new SameShardAllocationDecider(settings, clusterSettings),
                new SnapshotInProgressAllocationDecider()
            )
        );
        RoutingAllocation plan = simulation(deciders, state, ClusterInfo.EMPTY, settings);
        RoutingNode target = plan.routingNodes().node("target");
        assertEquals(THROTTLE, deciders.canRebalance(first, plan).type());
        assertEquals(THROTTLE, deciders.canAllocate(first, target, plan).type());
        assertEquals(YES, deciders.canAllocate(second, target, plan).type());
        assertEquals(NO, deciders.canAllocate(second, plan.routingNodes().node("source"), plan).type());
        ShardRouting replicaWithoutPrimary = newShardRouting("test", 2, null, false, ShardRoutingState.UNASSIGNED);
        assertEquals(NO, deciders.canAllocate(replicaWithoutPrimary, target, plan).type());
    }

    public void testCompletedMovesConsumeDiskAcrossPassesAndOnlyReleaseSimulatedBytes() {
        ClusterState state = initialState();
        ShardRouting first = state.routingTable().shardRoutingTable("test", 0).primaryShard();
        ShardRouting second = state.routingTable().shardRoutingTable("test", 1).primaryShard();
        ClusterInfo info = diskInfo(first, second, Map.of());
        AllocationDeciders deciders = diskDeciders();
        RoutingAllocation live = liveAllocation(deciders, state, info, Settings.EMPTY);
        RoutingAllocation plan = simulation(deciders, state, info, Settings.EMPTY);
        RoutingNode target = plan.routingNodes().node("target");
        assertEquals(YES, deciders.canAllocate(first, target, plan).type());
        ShardRouting incoming = plan.routingNodes().relocateShard(first, "target", 90L, plan.changes()).v2();
        assertEquals(0L, plan.simulatedIncomingBytes("target"));
        assertEquals(NO, deciders.canAllocate(second, target, plan).type());
        ShardRouting started = plan.routingNodes().startShard(logger, incoming, plan.changes());
        assertEquals(90L, plan.simulatedIncomingBytes("target"));
        assertEquals(0L, plan.simulatedIncomingBytes("source"));
        assertEquals(NO, deciders.canAllocate(second, target, plan).type());
        assertEquals(YES, deciders.canAllocate(second, live.routingNodes().node("target"), live).type());
        assertEquals(0L, live.simulatedIncomingBytes("target"));
        assertFalse(live.routingNodesChanged());

        ShardRouting next = plan.routingNodes().relocateShard(started, "other", 90L, plan.changes()).v2();
        ShardRouting onOther = plan.routingNodes().startShard(logger, next, plan.changes());
        assertEquals(0L, plan.simulatedIncomingBytes("target"));
        assertEquals(90L, plan.simulatedIncomingBytes("other"));
        assertEquals(YES, deciders.canAllocate(second, target, plan).type());
        ShardRouting returning = plan.routingNodes().relocateShard(onOther, "source", 90L, plan.changes()).v2();
        plan.routingNodes().startShard(logger, returning, plan.changes());
        assertEquals(0L, plan.simulatedIncomingBytes("other"));
        assertEquals(0L, plan.simulatedIncomingBytes("source"));
    }

    public void testDiskReservationIsNotChargedTwice() {
        ClusterState state = initialState();
        ShardRouting first = state.routingTable().shardRoutingTable("test", 0).primaryShard();
        ShardRouting second = state.routingTable().shardRoutingTable("test", 1).primaryShard();
        ClusterInfo.ReservedSpace reserved = new ClusterInfo.ReservedSpace.Builder().add(first.shardId(), 90L).build();
        ClusterInfo info = diskInfo(first, second, Map.of(new ClusterInfo.NodeAndPath("target", "/path"), reserved));
        RoutingAllocation plan = simulation(diskDeciders(), state, info, Settings.EMPTY);
        ShardRouting incoming = plan.routingNodes().relocateShard(first, "target", 90L, plan.changes()).v2();
        plan.routingNodes().startShard(logger, incoming, plan.changes());
        assertEquals(0L, plan.simulatedIncomingBytes("target"));
        assertEquals(NO, plan.deciders().canAllocate(second, plan.routingNodes().node("target"), plan).type());
    }

    private static ClusterInfo diskInfo(
        ShardRouting first,
        ShardRouting second,
        Map<ClusterInfo.NodeAndPath, ClusterInfo.ReservedSpace> reservations
    ) {
        // 220 free bytes allow either move independently. The first leaves 130 bytes, below the 15% free watermark.
        Map<String, DiskUsage> usage = Map.of("target", new DiskUsage("target", "target", "/path", 1000L, 220L));
        Map<String, Long> sizes = Map.of(shardIdentifierFromRouting(first), 90L, shardIdentifierFromRouting(second), 60L);
        return new ClusterInfo(usage, usage, sizes, Map.of(), reservations, Map.of(), Map.of());
    }

    private static AllocationDeciders diskDeciders() {
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        return new AllocationDeciders(List.of(new DiskThresholdDecider(Settings.EMPTY, clusterSettings)));
    }

    private static RoutingAllocation liveAllocation(AllocationDeciders deciders, ClusterState state, ClusterInfo info, Settings settings) {
        return new RoutingAllocation(deciders, new RoutingNodes(state, false), state, info, SnapshotShardSizeInfo.EMPTY, 0, settings);
    }

    private static RoutingAllocation simulation(AllocationDeciders deciders, ClusterState state, ClusterInfo info, Settings settings) {
        return RoutingAllocation.forSimulation(deciders, state, info, SnapshotShardSizeInfo.EMPTY, 0, settings);
    }

    private static ClusterState initialState() {
        return initialState(false);
    }

    private static ClusterState initialState(boolean withSearch) {
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder().add(newNode("source")).add(newNode("target")).add(newNode("other"));
        IndexMetadata.Builder index = IndexMetadata.builder("test")
            .settings(settings(Version.CURRENT))
            .numberOfShards(2)
            .numberOfReplicas(0);
        if (withSearch) {
            nodes.add(newSearchNode("search"));
            index.numberOfSearchReplicas(1);
        }
        IndexRoutingTable.Builder table = IndexRoutingTable.builder(index.build().getIndex());
        for (int i = 0; i < 2; i++) {
            ShardRouting shard = newShardRouting("test", i, "source", true, ShardRoutingState.STARTED);
            table.addShard(shard);
            if (withSearch) {
                table.addShard(newShardRouting(shard.shardId(), "search", null, false, true, ShardRoutingState.STARTED, null));
            }
            index.putInSyncAllocationIds(i, Set.of(shard.allocationId().getId()));
        }
        return ClusterState.builder(ClusterName.DEFAULT)
            .nodes(nodes)
            .metadata(Metadata.builder().put(index))
            .routingTable(RoutingTable.builder().add(table).build())
            .build();
    }
}
