/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation;

import org.opensearch.Version;
import org.opensearch.cluster.ClusterModule;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.OpenSearchAllocationTestCase;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.RecoverySource;
import org.opensearch.cluster.routing.RoutingNode;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.UnassignedInfo;
import org.opensearch.cluster.routing.allocation.allocator.BalancedShardsAllocator;
import org.opensearch.cluster.routing.allocation.decider.AllocationDeciders;
import org.opensearch.cluster.routing.allocation.decider.Decision;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.index.shard.ShardId;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;

import static org.opensearch.cluster.routing.ShardRoutingState.INITIALIZING;
import static org.opensearch.cluster.routing.ShardRoutingState.RELOCATING;
import static org.opensearch.cluster.routing.ShardRoutingState.STARTED;
import static org.opensearch.cluster.routing.TestShardRouting.newShardRouting;

public class ThrottledRebalanceTests extends OpenSearchAllocationTestCase {
    private final Metadata.Builder metadata = Metadata.builder();
    private final RoutingTable.Builder routing = RoutingTable.builder();

    private ClusterState stateWithOneIncomingRecovery() {
        // First move one shard from other to source. The next incoming recovery is throttled.
        addIndex("incoming", 4, "other", "other,source");
        addIndex("candidate", 2, "source", "source,target");
        addIndex("fixed", 4, "target", "target");
        Settings firstMoveOnly = throttledSettings().put("cluster.routing.allocation.cluster_concurrent_rebalance", 1).build();
        ClusterState state = createAllocationService(firstMoveOnly).reroute(initialState(), "start one real incoming recovery");
        assertEquals(1, state.getRoutingNodes().node("source").shardsWithState("incoming", INITIALIZING).size());
        assertEquals(3, state.getRoutingNodes().node("source").numberOfOwningShards());
        assertEquals(4, state.getRoutingNodes().node("target").numberOfOwningShards());
        return state;
    }

    public void testOneSimulatedArrivalDoesNotJustifyMovingAnotherIndex() {
        ClusterState state = stateWithOneIncomingRecovery();
        // Keep that real recovery in flight. Suppress only further planning for the incoming index.
        Settings freeze = Settings.builder().put("index.routing.rebalance.enable", "none").build();
        ClusterState control = ClusterState.builder(state)
            .metadata(Metadata.builder(state.metadata()).updateSettings(freeze, "incoming"))
            .build();
        AllocationService service = createAllocationService(throttledSettings().build());
        ClusterState baseline = service.reroute(control, "no simulated arrival");
        assertEquals(0, baseline.getRoutingNodes().node("source").shardsWithState("candidate", RELOCATING).size());

        ClusterState result = service.reroute(state, "one simulated arrival");
        RoutingNode source = result.getRoutingNodes().node("source");
        assertEquals(1, source.shardsWithState("incoming", INITIALIZING).size());
        // Owned totals before moving candidate are 3 vs 4, candidate counts 2 vs 0.
        // The actual weight gap is 0.65. One model-only arrival raises it to 1.10.
        assertEquals("one simulated arrival triggered an outbound move", 0, source.shardsWithState("candidate", RELOCATING).size());
    }

    public void testConfiguredWeightsAndThresholdWithOneSimulatedArrival() {
        ClusterState state = stateWithOneIncomingRecovery();
        // The actual gap becomes 0.8 * 2 - 0.2 = 1.4, while the projected gap is 1.6.
        Settings.Builder settings = throttledSettings().put("cluster.routing.allocation.balance.index", 0.8)
            .put("cluster.routing.allocation.balance.shard", 0.2);
        ClusterState allowed = createAllocationService(settings.build()).reroute(state, "index imbalance justifies relocation");
        assertEquals(1, allowed.getRoutingNodes().node("source").shardsWithState("candidate", RELOCATING).size());
        assertEquals(1, allowed.getRoutingNodes().node("target").shardsWithState("candidate", INITIALIZING).size());

        settings.put("cluster.routing.allocation.balance.threshold", 1.5);
        ClusterState deferred = createAllocationService(settings.build()).reroute(state, "only the projection exceeds the threshold");
        assertEquals(0, deferred.getRoutingNodes().node("source").shardsWithState("candidate", RELOCATING).size());
    }

    public void testSimulatedDepartureDoesNotMakeTargetLighter() {
        addIndex("outgoing", 5, "target", "target,other");
        addIndex("candidate", 2, "source", "source,target");
        addIndex("fixed", 1, "source", "source");
        ClusterState result = createAllocationService(throttledSettings().build()).reroute(initialState(), "throttle second departure");
        RoutingNode target = result.getRoutingNodes().node("target");
        assertEquals(1, target.shardsWithState("outgoing", RELOCATING).size());
        // Only the projected departure makes the target light enough to accept a candidate.
        assertEquals(0, target.shardsWithState("candidate", INITIALIZING).size());
        assertEquals(4, target.numberOfOwningShards());
        assertEquals(2, result.getRoutingNodes().node("source").shardsWithState("candidate", STARTED).size());
    }

    public void testRejectedTargetLeavesShardAvailableForAnotherNodeAndRebalanceCompletes() {
        // Only one recovery to other can start. Three more departures make target look lighter than alternate.
        addIndex("outgoing-a", 3, "target", "target,other");
        addIndex("outgoing-b", 2, "target", "target,other");
        addIndex("outgoing-c", 2, "target", "target,other");
        addIndex("fixed-source", 5, "source", "source");
        addIndex("fixed-alternate", 4, "alternate", "alternate");
        addIndex("candidate", 1, "source", "source,target,alternate");

        AllocationService service = createAllocationService(throttledSettings().build());
        ClusterState state = service.reroute(initialState("alternate"), "try both destinations in one reroute");
        RoutingNode target = state.getRoutingNodes().node("target");
        assertEquals(1, target.numberOfShardsWithState(RELOCATING));
        assertEquals(6, target.numberOfOwningShards());
        assertEquals(0, target.shardsWithState("candidate", INITIALIZING).size());
        // Source owns six shards. The actual weight gap is 0.55 to target and 1.45 to alternate.
        assertEquals(1, state.getRoutingNodes().node("alternate").shardsWithState("candidate", INITIALIZING).size());

        ClusterState settled = applyStartedShardsUntilNoChange(state, service);
        assertEquals(0, settled.getRoutingNodes().unassigned().size());
        assertEquals(0, settled.getRoutingNodes().shardsWithState(INITIALIZING, RELOCATING).size());
        assertEquals(17, settled.getRoutingNodes().shardsWithState(STARTED).size());
        assertEquals(1, settled.getRoutingNodes().node("alternate").shardsWithState("candidate", STARTED).size());
        assertEquals(4, settled.getRoutingNodes().node("target").numberOfOwningShards());
        assertEquals(3, settled.getRoutingNodes().node("other").numberOfOwningShards());
        assertEquals(settled.routingTable(), service.reroute(settled, "verify stable placement").routingTable());
    }

    public void testThrottledMoveDoesNotTriggerAllSourceTargetPairs() {
        int count = 12;
        List<String> sources = new ArrayList<>();
        List<String> targets = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            sources.add("source-" + i);
            targets.add("target-" + i);
        }
        List<String> nodes = new ArrayList<>(sources);
        nodes.addAll(targets);
        addIndex("candidate", 2 * count, i -> sources.get(i / 2), String.join(",", nodes));
        addIndex("outgoing", 3 * count + 1, i -> targets.get(i % count), "other," + String.join(",", targets));

        // One real and one simulated arrival leave other with two projected shards. Every
        // donor then has at most three, so no further departure improves that index.
        Settings settings = throttledSettings().build();
        ClusterSettings clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        AtomicInteger candidateChecks = new AtomicInteger();
        AllocationDeciders deciders = new AllocationDeciders(ClusterModule.createAllocationDeciders(settings, clusterSettings, List.of())) {
            @Override
            public Decision canRebalance(ShardRouting shard, RoutingAllocation allocation) {
                if (shard.getIndexName().equals("candidate")) {
                    candidateChecks.incrementAndGet();
                }
                return super.canRebalance(shard, allocation);
            }
        };
        RoutingAllocation allocation = newRoutingAllocation(deciders, initialState(nodes.toArray(String[]::new)));
        new BalancedShardsAllocator(settings).allocate(allocation);

        assertEquals(1, allocation.routingNodes().node("other").shardsWithState("outgoing", INITIALIZING).size());
        assertEquals(1, allocation.routingNodes().shardsWithState(RELOCATING).size());
        // A stale destination weight would simulate departures from all twelve targets,
        // making every source try all twelve even though the ownership gap is just 0.65.
        assertTrue("candidate checks: " + candidateChecks, candidateChecks.get() <= count);
    }

    public void testSimulatedArrivalDoesNotCreateANodePrimaryImbalance() {
        addIndex("incoming", 7, "other", "other,source");
        addIndex("candidate", 2, "source", "source,target");
        addIndex("fixed", 2, "target", "target");
        ClusterState initial = initialState();
        Settings settings = throttledSettings().put("cluster.routing.allocation.rebalance.primary.enable", true).build();
        ClusterState result = createAllocationService(settings).reroute(initial, "one real and one simulated arrival");
        RoutingNode source = result.getRoutingNodes().node("source");
        // The projection has four primaries versus two. In routing it is three versus two, so moving a primary just swaps the gap.
        assertEquals(1, source.shardsWithState("incoming", INITIALIZING).size());
        assertEquals(3, source.numberOfOwningPrimaryShards());
        assertEquals(0, source.shardsWithState("candidate", RELOCATING).size());

        ClusterState control = createAllocationService(throttledSettings().build()).reroute(initial, "ordinary balancing");
        assertEquals(1, control.getRoutingNodes().node("source").shardsWithState("candidate", RELOCATING).size());
    }

    public void testIndexPrimaryConstraintCanJustifyMoveAfterThrottling() {
        ClusterState initial = stateWithOneIncomingRecovery();
        Settings settings = throttledSettings().put("cluster.routing.allocation.balance.prefer_primary", true).build();
        ClusterState result = createAllocationService(settings).reroute(initial, "balance primaries for the candidate index");
        // The ordinary gap is 0.65. The per-index primary constraint favors splitting the two primaries.
        assertEquals(1, result.getRoutingNodes().node("source").shardsWithState("candidate", RELOCATING).size());
    }

    public void testMisplacedSearchReplicaDoesNotBlockDataRebalance() {
        // Other has one primary. A real arrival followed by a throttled arrival triggers the routing check for candidate.
        addIndex("incoming", 5, "donor", "donor,other");
        addIndex("candidate", 2, "source", "source,target");
        addIndex("fixed", 2, "target", "target");
        IndexMetadata.Builder index = IndexMetadata.builder("searchable")
            .settings(settings(Version.CURRENT))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .numberOfSearchReplicas(1);
        ShardId shard = new ShardId(index.build().getIndex(), 0);
        ShardRouting primary = newShardRouting(shard, "other", true, STARTED);
        ShardRouting searchReplica = newShardRouting(shard, "target", null, false, true, STARTED, null);
        metadata.put(index.putInSyncAllocationIds(0, Set.of(primary.allocationId().getId())));
        routing.add(IndexRoutingTable.builder(shard.getIndex()).addShard(primary).addShard(searchReplica));

        // No search node can take the misplaced copy. Counting it as a data copy would lower the gap from 1.10 to 0.65.
        ClusterState result = createAllocationService(throttledSettings().build()).reroute(initialState("donor"), "balance data copies");
        assertEquals(1, result.getRoutingNodes().node("other").shardsWithState("incoming", INITIALIZING).size());
        RoutingNode target = result.getRoutingNodes().node("target");
        assertEquals(1, target.shardsWithState("searchable", STARTED).size());
        assertEquals(1, target.shardsWithState("candidate", INITIALIZING).size());
    }

    public void testOneSimulatedReplicaWhenTotalMatches() {
        // The missing replica can land on source or other. Source has fewer shards and wins.
        // An outgoing simulated transfer of a different index then cancels this +1 in the node total.
        addPartiallyReplicatedIndex();
        addIndex("transfer", 6, "source", "source,other");
        addIndex("fixed-other", 7, "other", "other");
        addIndex("fixed-target", 6, "target", "target");
        ClusterState state = initialState();
        Settings settings = throttledSettings().put("cluster.routing.rebalance.enable", "primaries")
            .put("cluster.routing.allocation.node_initial_replicas_recoveries", 0)
            .build();

        // Same real shards and same permitted primary moves, with the unassigned replica excluded from planning.
        Settings control = Settings.builder().put(settings).put("cluster.routing.allocation.enable", "primaries").build();
        ClusterState baseline = createAllocationService(control).reroute(state, "no simulated replica");
        RoutingNode baselineSource = baseline.getRoutingNodes().node("source");
        assertEquals(1, baselineSource.shardsWithState("transfer", RELOCATING).size());
        assertEquals(7, baselineSource.numberOfOwningShards());
        assertEquals(7, baseline.getRoutingNodes().node("target").numberOfOwningShards());
        assertEquals(0, baselineSource.shardsWithState("candidate", RELOCATING).size());

        ClusterState result = createAllocationService(settings).reroute(state, "one simulated replica");
        RoutingNode source = result.getRoutingNodes().node("source");
        assertEquals(1, result.getRoutingNodes().unassigned().size());
        assertEquals(1, source.shardsWithState("transfer", RELOCATING).size());
        // Actual per-index counts 2 vs 1 give a gap of 0.55. Projected 3 vs 1 gives 1.10.
        assertEquals("one simulated replica triggered an outbound move", 0, source.shardsWithState("candidate", RELOCATING).size());
    }

    private Settings.Builder throttledSettings() {
        return Settings.builder()
            .put("cluster.routing.allocation.allow_rebalance", "always")
            .put("cluster.routing.allocation.cluster_concurrent_rebalance", 4)
            .put("cluster.routing.allocation.node_concurrent_incoming_recoveries", 1);
    }

    private ClusterState initialState(String... extraNodes) {
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder().add(newNode("source")).add(newNode("target")).add(newNode("other"));
        for (String node : extraNodes) {
            nodes.add(newNode(node));
        }
        return ClusterState.builder(ClusterName.DEFAULT).nodes(nodes).metadata(metadata).routingTable(routing.build()).build();
    }

    private void addIndex(String name, int count, String node, String allowed) {
        addIndex(name, count, i -> node, allowed);
    }

    private void addIndex(String name, int count, IntFunction<String> owner, String allowed) {
        IndexMetadata.Builder index = IndexMetadata.builder(name)
            .settings(settings(Version.CURRENT).put("index.routing.allocation.include._id", allowed))
            .numberOfShards(count)
            .numberOfReplicas(0);
        IndexRoutingTable.Builder table = IndexRoutingTable.builder(index.build().getIndex());
        for (int i = 0; i < count; i++) {
            ShardRouting primary = newShardRouting(name, i, owner.apply(i), true, STARTED);
            table.addShard(primary);
            index.putInSyncAllocationIds(i, Set.of(primary.allocationId().getId()));
        }
        metadata.put(index);
        routing.add(table);
    }

    private void addPartiallyReplicatedIndex() {
        IndexMetadata.Builder index = IndexMetadata.builder("candidate")
            .settings(settings(Version.CURRENT))
            .numberOfShards(3)
            .numberOfReplicas(1);
        IndexMetadata candidate = index.build();
        IndexRoutingTable.Builder table = IndexRoutingTable.builder(candidate.getIndex());
        for (int i = 0; i < candidate.getNumberOfShards(); i++) {
            ShardId shard = new ShardId(candidate.getIndex(), i);
            ShardRouting primary = newShardRouting(shard, i == 0 ? "target" : "source", true, STARTED);
            table.addShard(primary);
            Set<String> ids = new HashSet<>();
            ids.add(primary.allocationId().getId());
            if (i == 0) {
                table.addShard(
                    ShardRouting.newUnassigned(
                        shard,
                        false,
                        RecoverySource.PeerRecoverySource.INSTANCE,
                        new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, null)
                    )
                );
            } else {
                ShardRouting replica = newShardRouting(shard, "other", false, STARTED);
                table.addShard(replica);
                ids.add(replica.allocationId().getId());
            }
            index.putInSyncAllocationIds(i, ids);
        }
        metadata.put(index);
        routing.add(table);
    }
}
