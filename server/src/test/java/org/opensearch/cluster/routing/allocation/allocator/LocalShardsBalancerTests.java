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
import org.opensearch.cluster.OpenSearchAllocationTestCase;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.NodeGroup;
import org.opensearch.cluster.routing.RoutingNode;
import org.opensearch.cluster.routing.RoutingNodes;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.allocation.AllocationService;
import org.opensearch.cluster.routing.allocation.ConstraintTypes;
import org.opensearch.cluster.routing.allocation.RoutingAllocation;
import org.opensearch.cluster.routing.allocation.decider.AllocationDecider;
import org.opensearch.cluster.routing.allocation.decider.AllocationDeciders;
import org.opensearch.cluster.routing.allocation.decider.Decision;
import org.opensearch.cluster.routing.allocation.decider.SameShardAllocationDecider;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class LocalShardsBalancerTests extends OpenSearchAllocationTestCase {

    private final DiscoveryNode node1 = newNode("node1", "node1", Collections.singletonMap("zone", "1a"));
    private final DiscoveryNode node2 = newNode("node2", "node2", Collections.singletonMap("zone", "1b"));
    private final DiscoveryNode node3 = newNode("node3", "node3", Collections.singletonMap("zone", "1c"));
    private final DiscoveryNode node4 = newNode("node4", "node4", Collections.singletonMap("zone", "1a"));
    private final DiscoveryNode node5 = newNode("node5", "node5", Collections.singletonMap("zone", "1b"));
    private final DiscoveryNode node6 = newNode("node6", "node6", Collections.singletonMap("zone", "1c"));

    public void testAllocateUnassignedWhenAllShardsCanBeAllocated() {
        int numberOfIndices = 2;
        int numberOfShards = 1;
        int numberOfReplicas = 2;
        int numberOfSearchReplicas = 3;

        Metadata metadata = buildMetadata(Metadata.builder(), numberOfIndices, numberOfShards, numberOfReplicas, numberOfSearchReplicas);
        RoutingTable routingTable = buildRoutingTable(metadata);
        ClusterState state = ClusterState.builder(ClusterName.CLUSTER_NAME_SETTING.getDefault(Settings.EMPTY))
            .metadata(metadata)
            .routingTable(routingTable)
            .nodes(DiscoveryNodes.builder().add(node1).add(node2).add(node3).add(node4).add(node5).add(node6))
            .build();

        RoutingAllocation allocation = new RoutingAllocation(
            yesAllocationDeciders(),
            new RoutingNodes(state, false),
            state,
            ClusterInfo.EMPTY,
            null,
            System.nanoTime()
        );

        BalancedShardsAllocator.WeightFunction weightFunction = mock(BalancedShardsAllocator.WeightFunction.class);
        when(weightFunction.weightWithAllocationConstraints(any(), any(), any())).thenReturn(0.5F);

        final ShardsBalancer localShardsBalancer = new LocalShardsBalancer(
            logger,
            allocation,
            null,
            weightFunction,
            0,
            false,
            false,
            false,
            false,
            null
        );

        localShardsBalancer.allocateUnassigned();

        List<ShardRouting> initializingShards = allocation.routingNodes().shardsWithState(ShardRoutingState.INITIALIZING);
        assertEquals(12, initializingShards.size());

        List<ShardRouting> unassignedShards = allocation.routingNodes().shardsWithState(ShardRoutingState.UNASSIGNED);
        assertEquals(0, unassignedShards.size());
    }

    public void testAllocateUnassignedWhenSearchShardsCannotBeAllocated() {
        int numberOfIndices = 2;
        int numberOfShards = 1;
        int numberOfReplicas = 2;
        int numberOfSearchReplicas = 3;

        Metadata metadata = buildMetadata(Metadata.builder(), numberOfIndices, numberOfShards, numberOfReplicas, numberOfSearchReplicas);
        RoutingTable routingTable = buildRoutingTable(metadata);
        ClusterState state = ClusterState.builder(ClusterName.CLUSTER_NAME_SETTING.getDefault(Settings.EMPTY))
            .metadata(metadata)
            .routingTable(routingTable)
            .nodes(DiscoveryNodes.builder().add(node1).add(node2).add(node3).add(node4).add(node5).add(node6))
            .build();

        RoutingAllocation allocation = new RoutingAllocation(
            provideAllocationDecidersWithNoDecisionForSearchReplica(),
            new RoutingNodes(state, false),
            state,
            ClusterInfo.EMPTY,
            null,
            System.nanoTime()
        );

        BalancedShardsAllocator.WeightFunction weightFunction = mock(BalancedShardsAllocator.WeightFunction.class);
        when(weightFunction.weightWithAllocationConstraints(any(), any(), any())).thenReturn(0.5F);

        final ShardsBalancer localShardsBalancer = new LocalShardsBalancer(
            logger,
            allocation,
            null,
            weightFunction,
            0,
            false,
            false,
            false,
            false,
            null
        );

        localShardsBalancer.allocateUnassigned();

        List<ShardRouting> initializingShards = allocation.routingNodes().shardsWithState(ShardRoutingState.INITIALIZING);
        assertEquals(6, initializingShards.size());

        List<ShardRouting> unassignedShards = allocation.routingNodes().unassigned().ignored();
        assertEquals(6, unassignedShards.size());
    }

    public void testAllocateUnassignedWhenRegularReplicaShardsCannotBeAllocated() {
        int numberOfIndices = 2;
        int numberOfShards = 1;
        int numberOfReplicas = 2;
        int numberOfSearchReplicas = 3;

        Metadata metadata = buildMetadata(Metadata.builder(), numberOfIndices, numberOfShards, numberOfReplicas, numberOfSearchReplicas);
        RoutingTable routingTable = buildRoutingTable(metadata);
        ClusterState state = ClusterState.builder(ClusterName.CLUSTER_NAME_SETTING.getDefault(Settings.EMPTY))
            .metadata(metadata)
            .routingTable(routingTable)
            .nodes(DiscoveryNodes.builder().add(node1).add(node2).add(node3).add(node4).add(node5).add(node6))
            .build();

        RoutingAllocation allocation = new RoutingAllocation(
            provideAllocationDecidersWithNoDecisionForRegularReplica(),
            new RoutingNodes(state, false),
            state,
            ClusterInfo.EMPTY,
            null,
            System.nanoTime()
        );

        BalancedShardsAllocator.WeightFunction weightFunction = mock(BalancedShardsAllocator.WeightFunction.class);
        when(weightFunction.weightWithAllocationConstraints(any(), any(), any())).thenReturn(0.5F);

        final ShardsBalancer localShardsBalancer = new LocalShardsBalancer(
            logger,
            allocation,
            null,
            weightFunction,
            0,
            false,
            false,
            false,
            false,
            null
        );

        localShardsBalancer.allocateUnassigned();

        List<ShardRouting> initializingShards = allocation.routingNodes().shardsWithState(ShardRoutingState.INITIALIZING);
        assertEquals(8, initializingShards.size());

        List<ShardRouting> unassignedShards = allocation.routingNodes().unassigned().ignored();
        assertEquals(4, unassignedShards.size());
    }

    public void testAveragesOfAGroupCountItsOwnNodesAndShardCopies() {
        // six shards, one replica and two search replicas: twelve copies for data nodes and twelve for search nodes
        Metadata metadata = buildMetadata(Metadata.builder(), 1, 6, 1, 2);
        ClusterState state = ClusterState.builder(ClusterName.CLUSTER_NAME_SETTING.getDefault(Settings.EMPTY))
            .metadata(metadata)
            .routingTable(buildRoutingTable(metadata))
            .nodes(
                DiscoveryNodes.builder()
                    .add(node1)
                    .add(node2)
                    .add(node3)
                    .add(newSearchNode("search1"))
                    .add(newSearchNode("search2"))
                    .add(newSearchNode("search3"))
                    .add(newSearchNode("search4"))
            )
            .build();

        ShardsBalancer dataNodes = newBalancer(state, NodeGroup.DATA);
        assertEquals(4f, dataNodes.avgShardsPerNode("test_0"), 0f);
        assertEquals(2f, dataNodes.avgPrimaryShardsPerNode("test_0"), 0f);
        assertEquals(2f, dataNodes.avgPrimaryShardsPerNode(), 0f);

        ShardsBalancer searchNodes = newBalancer(state, NodeGroup.SEARCH);
        assertEquals(3f, searchNodes.avgShardsPerNode("test_0"), 0f);

        // without a group, as the public constructor builds it: every node and every shard copy in one model
        ShardsBalancer allNodes = newBalancer(state, null);
        assertEquals(24f / 7, allNodes.avgShardsPerNode("test_0"), 0f);
        assertEquals(6f / 7, allNodes.avgPrimaryShardsPerNode("test_0"), 0f);
        assertEquals(6f / 7, allNodes.avgPrimaryShardsPerNode(), 0f);

        // a node that an allocation filter shuts out leaves the average of its own group, and of no other
        assertEquals(6f, newBalancer(state, NodeGroup.DATA, "node3", "search4").avgShardsPerNode("test_0"), 0f);
        assertEquals(4f, newBalancer(state, NodeGroup.SEARCH, "node3", "search4").avgShardsPerNode("test_0"), 0f);
    }

    public void testSearchNodesCarryNoLimitOnPrimaries() {
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        BalancedShardsAllocator allocator = new BalancedShardsAllocator(Settings.EMPTY, clusterSettings);
        clusterSettings.applySettings(
            Settings.builder()
                .put(BalancedShardsAllocator.PREFER_PRIMARY_SHARD_BALANCE.getKey(), true)
                .put(BalancedShardsAllocator.PREFER_PRIMARY_SHARD_REBALANCE.getKey(), true)
                .build()
        );
        // a node without primaries, as every search node is, where a limit on primaries rounds to zero
        ShardsBalancer balancer = mock(ShardsBalancer.class);
        when(balancer.avgShardsPerNode("index")).thenReturn(1f);
        BalancedShardsAllocator.ModelNode node = new BalancedShardsAllocator.ModelNode(
            new RoutingNode("search1", newSearchNode("search1"))
        );

        BalancedShardsAllocator.WeightFunction search = allocator.weightFunction(NodeGroup.SEARCH);
        float weight = search.weight(balancer, node, "index");
        assertEquals(weight, search.weightWithAllocationConstraints(balancer, node, "index"), 0f);
        assertEquals(weight, search.weightWithRebalanceConstraints(balancer, node, "index"), 0f);

        BalancedShardsAllocator.WeightFunction data = allocator.weightFunction(NodeGroup.DATA);
        assertTrue(data.weightWithAllocationConstraints(balancer, node, "index") > weight);
        assertTrue(data.weightWithRebalanceConstraints(balancer, node, "index") > weight);
    }

    public void testSearchBalancerSkipsIndicesWithoutSearchReplicas() {
        Metadata metadata = Metadata.builder()
            .put(
                IndexMetadata.builder("with")
                    .settings(settings(Version.CURRENT))
                    .numberOfShards(1)
                    .numberOfReplicas(0)
                    .numberOfSearchReplicas(1)
            )
            .put(IndexMetadata.builder("without").settings(settings(Version.CURRENT)).numberOfShards(1).numberOfReplicas(0))
            .build();
        ClusterState state = ClusterState.builder(ClusterName.CLUSTER_NAME_SETTING.getDefault(Settings.EMPTY))
            .metadata(metadata)
            .routingTable(buildRoutingTable(metadata))
            .nodes(DiscoveryNodes.builder().add(node1).add(newSearchNode("search1")).add(newSearchNode("search2")))
            .build();
        BalancedShardsAllocator.WeightFunction weight = mock(BalancedShardsAllocator.WeightFunction.class);

        newBalancer(state, NodeGroup.SEARCH, weight).balance();
        verify(weight, atLeastOnce()).weightWithRebalanceConstraints(any(), any(), eq("with"));
        verify(weight, never()).weightWithRebalanceConstraints(any(), any(), eq("without"));

        newBalancer(state, NodeGroup.DATA, weight).balance();
        verify(weight, never()).weightWithRebalanceConstraints(any(), any(), eq("without"));
    }

    public void testSearchWeightFunctionGetsPrimaryConstraintThresholdFromSettings() {
        Settings settings = Settings.builder().put(BalancedShardsAllocator.PRIMARY_CONSTRAINT_THRESHOLD_SETTING.getKey(), 50).build();
        BalancedShardsAllocator allocator = new BalancedShardsAllocator(settings);

        assertSameWeightOnceClusterPrimaryBalanceIsOn(allocator);
    }

    public void testSearchWeightFunctionFollowsPrimaryConstraintThresholdUpdate() {
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        BalancedShardsAllocator allocator = new BalancedShardsAllocator(Settings.EMPTY, clusterSettings);
        clusterSettings.applySettings(
            Settings.builder().put(BalancedShardsAllocator.PRIMARY_CONSTRAINT_THRESHOLD_SETTING.getKey(), 70).build()
        );

        assertSameWeightOnceClusterPrimaryBalanceIsOn(allocator);
    }

    /**
     * The weight functions of the two groups differ only in the limits on primaries. With the same limit switched on by hand,
     * both have to weigh a node the same, which shows that every other setting reached both.
     */
    private static void assertSameWeightOnceClusterPrimaryBalanceIsOn(BalancedShardsAllocator allocator) {
        BalancedShardsAllocator.WeightFunction data = allocator.weightFunction(NodeGroup.DATA);
        BalancedShardsAllocator.WeightFunction search = allocator.weightFunction(NodeGroup.SEARCH);
        data.updateAllocationConstraint(ConstraintTypes.CLUSTER_PRIMARY_SHARD_BALANCE_CONSTRAINT_ID, true);
        search.updateAllocationConstraint(ConstraintTypes.CLUSTER_PRIMARY_SHARD_BALANCE_CONSTRAINT_ID, true);

        ShardsBalancer balancer = mock(ShardsBalancer.class);
        when(balancer.avgShardsPerNode("index")).thenReturn(1f);
        BalancedShardsAllocator.ModelNode node = new BalancedShardsAllocator.ModelNode(
            new RoutingNode("search1", newSearchNode("search1"))
        );

        assertEquals(
            data.weightWithAllocationConstraints(balancer, node, "index"),
            search.weightWithAllocationConstraints(balancer, node, "index"),
            0f
        );
    }

    public void testAveragesOfAGroupWithoutNodesAreFinite() {
        Metadata metadata = buildMetadata(Metadata.builder(), 1, 6, 1, 2);

        ClusterState noSearchNodes = ClusterState.builder(ClusterName.CLUSTER_NAME_SETTING.getDefault(Settings.EMPTY))
            .metadata(metadata)
            .routingTable(buildRoutingTable(metadata))
            .nodes(DiscoveryNodes.builder().add(node1).add(node2))
            .build();
        assertAveragesAreFinite(newBalancer(noSearchNodes, NodeGroup.SEARCH));

        ClusterState noDataNodes = ClusterState.builder(ClusterName.CLUSTER_NAME_SETTING.getDefault(Settings.EMPTY))
            .metadata(metadata)
            .routingTable(buildRoutingTable(metadata))
            .nodes(DiscoveryNodes.builder().add(newSearchNode("search1")).add(newSearchNode("search2")))
            .build();
        assertAveragesAreFinite(newBalancer(noDataNodes, NodeGroup.DATA));
    }

    private static void assertAveragesAreFinite(ShardsBalancer balancer) {
        assertTrue("avgShardsPerNode(index)", Float.isFinite(balancer.avgShardsPerNode("test_0")));
        assertTrue("avgPrimaryShardsPerNode(index)", Float.isFinite(balancer.avgPrimaryShardsPerNode("test_0")));
        assertTrue("avgPrimaryShardsPerNode()", Float.isFinite(balancer.avgPrimaryShardsPerNode()));
        assertTrue("avgShardsPerNode()", Float.isFinite(balancer.avgShardsPerNode()));
    }

    private ShardsBalancer newBalancer(ClusterState state, NodeGroup group, String... excludedNodes) {
        return newBalancer(state, group, mock(BalancedShardsAllocator.WeightFunction.class), excludedNodes);
    }

    private ShardsBalancer newBalancer(
        ClusterState state,
        NodeGroup group,
        BalancedShardsAllocator.WeightFunction weight,
        String... excludedNodes
    ) {
        RoutingAllocation allocation = new RoutingAllocation(
            new AllocationDeciders(Collections.singletonList(new StaticClusterFilterDecider(Set.of(excludedNodes)))),
            new RoutingNodes(state, false),
            state,
            ClusterInfo.EMPTY,
            null,
            System.nanoTime()
        );
        return new LocalShardsBalancer(logger, allocation, null, weight, 0, false, false, true, false, null, group);
    }

    private RoutingTable buildRoutingTable(Metadata metadata) {
        RoutingTable.Builder routingTableBuilder = RoutingTable.builder();
        for (Map.Entry<String, IndexMetadata> entry : metadata.getIndices().entrySet()) {
            routingTableBuilder.addAsNew(entry.getValue());
        }
        return routingTableBuilder.build();
    }

    private Metadata buildMetadata(
        Metadata.Builder mb,
        int numberOfIndices,
        int numberOfShards,
        int numberOfReplicas,
        int numberOfSearchReplicas
    ) {
        for (int i = 0; i < numberOfIndices; i++) {
            mb.put(
                IndexMetadata.builder("test_" + i)
                    .settings(settings(Version.CURRENT))
                    .numberOfShards(numberOfShards)
                    .numberOfReplicas(numberOfReplicas)
                    .numberOfSearchReplicas(numberOfSearchReplicas)
            );
        }

        return mb.build();
    }

    private AllocationDeciders provideAllocationDecidersWithNoDecisionForSearchReplica() {
        return new AllocationDeciders(Arrays.asList(new TestAllocateDecision((shardRouting -> {
            if (shardRouting.isSearchOnly()) {
                return Decision.NO;
            } else {
                return Decision.YES;
            }
        })), new SameShardAllocationDecider(Settings.EMPTY, new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)))
        );
    }

    private AllocationDeciders provideAllocationDecidersWithNoDecisionForRegularReplica() {
        return new AllocationDeciders(Arrays.asList(new TestAllocateDecision((shardRouting -> {
            if (!shardRouting.isSearchOnly() && !shardRouting.primary()) {
                return Decision.NO;
            } else {
                return Decision.YES;
            }
        })), new SameShardAllocationDecider(Settings.EMPTY, new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)))
        );
    }

    public static class TestAllocateDecision extends AllocationDecider {

        private final Function<ShardRouting, Decision> decider;

        public TestAllocateDecision(Function<ShardRouting, Decision> decider) {
            this.decider = decider;
        }

        @Override
        public Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
            return decider.apply(shardRouting);
        }

        @Override
        public Decision canAllocate(ShardRouting shardRouting, RoutingAllocation allocation) {
            return decider.apply(shardRouting);
        }
    }

    public void testAvgShardsPerNodeRefreshesWhenFilterChanges() {
        int numberOfShards = 6;
        Metadata metadata = buildMetadata(Metadata.builder(), 1, numberOfShards, 1, 0);
        RoutingTable routingTable = buildRoutingTable(metadata);
        ClusterState state = ClusterState.builder(ClusterName.CLUSTER_NAME_SETTING.getDefault(Settings.EMPTY))
            .metadata(metadata)
            .routingTable(routingTable)
            .nodes(DiscoveryNodes.builder().add(node1).add(node2).add(node3).add(node4).add(node5).add(node6))
            .build();

        // Drive all shards to STARTED so totalShardCount reflects the assigned shard count (12).
        AllocationService allocationService = createAllocationService(Settings.EMPTY);
        state = allocationService.reroute(state, "initial-allocation");
        state = applyStartedShardsUntilNoChange(state, allocationService);
        assertEquals(12, state.getRoutingNodes().shardsWithState(ShardRoutingState.STARTED).size());

        // ---- Round 1: exclude {node4,node5,node6} -> 3 eligible -> 6 / 3 = 2.0, total 12 / 3 = 4.0
        RoutingAllocation allocation1 = new RoutingAllocation(
            new AllocationDeciders(
                Collections.singletonList(new StaticClusterFilterDecider(new HashSet<>(Arrays.asList("node4", "node5", "node6"))))
            ),
            new RoutingNodes(state, false),
            state,
            ClusterInfo.EMPTY,
            null,
            System.nanoTime()
        );
        LocalShardsBalancer balancer1 = new LocalShardsBalancer(
            logger,
            allocation1,
            null,
            mock(BalancedShardsAllocator.WeightFunction.class),
            0,
            false,
            false,
            true,
            false,
            null
        );
        assertEquals("round1 primary per-index", 2.0f, balancer1.avgPrimaryShardsPerNode("test_0"), 0.0001f);
        assertEquals("round1 primary cluster-level", 2.0f, balancer1.avgPrimaryShardsPerNode(), 0.0001f);
        assertEquals("round1 shards per-index", 12.0f / 3.0f, balancer1.avgShardsPerNode("test_0"), 0.0001f);
        assertEquals("round1 shards cluster-level", 12.0f / 3.0f, balancer1.avgShardsPerNode(), 0.0001f);

        // ---- Round 2: filter shrinks to {node6} -> 5 eligible -> 6 / 5 = 1.2
        RoutingAllocation allocation2 = new RoutingAllocation(
            new AllocationDeciders(
                Collections.singletonList(new StaticClusterFilterDecider(new HashSet<>(Collections.singletonList("node6"))))
            ),
            new RoutingNodes(state, false),
            state,
            ClusterInfo.EMPTY,
            null,
            System.nanoTime()
        );
        LocalShardsBalancer balancer2 = new LocalShardsBalancer(
            logger,
            allocation2,
            null,
            mock(BalancedShardsAllocator.WeightFunction.class),
            0,
            false,
            false,
            true,
            false,
            null
        );
        assertEquals("round2 primary per-index", 6.0f / 5.0f, balancer2.avgPrimaryShardsPerNode("test_0"), 0.0001f);
        assertEquals("round2 primary cluster-level", 6.0f / 5.0f, balancer2.avgPrimaryShardsPerNode(), 0.0001f);
        assertEquals("round2 shards per-index", 12.0f / 5.0f, balancer2.avgShardsPerNode("test_0"), 0.0001f);
        assertEquals("round2 shards cluster-level", 12.0f / 5.0f, balancer2.avgShardsPerNode(), 0.0001f);

        // ---- Round 3: filter cleared -> 6 eligible -> 6 / 6 = 1.0
        RoutingAllocation allocation3 = new RoutingAllocation(
            new AllocationDeciders(Collections.singletonList(new StaticClusterFilterDecider(Collections.emptySet()))),
            new RoutingNodes(state, false),
            state,
            ClusterInfo.EMPTY,
            null,
            System.nanoTime()
        );
        LocalShardsBalancer balancer3 = new LocalShardsBalancer(
            logger,
            allocation3,
            null,
            mock(BalancedShardsAllocator.WeightFunction.class),
            0,
            false,
            false,
            true,
            false,
            null
        );
        assertEquals("round3 primary per-index", 1.0f, balancer3.avgPrimaryShardsPerNode("test_0"), 0.0001f);
        assertEquals("round3 primary cluster-level", 1.0f, balancer3.avgPrimaryShardsPerNode(), 0.0001f);
        assertEquals("round3 shards per-index", 2.0f, balancer3.avgShardsPerNode("test_0"), 0.0001f);
        assertEquals("round3 shards cluster-level", 2.0f, balancer3.avgShardsPerNode(), 0.0001f);
    }

    public static class StaticClusterFilterDecider extends AllocationDecider {
        private final Set<String> excluded;

        public StaticClusterFilterDecider(Set<String> excluded) {
            this.excluded = excluded;
        }

        @Override
        public Decision canAllocateAnyShardToNode(RoutingNode node, RoutingAllocation allocation) {
            return excluded.contains(node.nodeId()) ? Decision.NO : Decision.ALWAYS;
        }
    }

}
