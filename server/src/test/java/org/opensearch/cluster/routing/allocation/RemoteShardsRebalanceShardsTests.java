/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation;

import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.EmptyClusterInfoService;
import org.opensearch.cluster.routing.RoutingNode;
import org.opensearch.cluster.routing.RoutingNodes;
import org.opensearch.cluster.routing.RoutingPool;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.allocation.decider.ConcurrentRebalanceAllocationDecider;
import org.opensearch.common.settings.Settings;
import org.opensearch.test.gateway.TestGatewayAllocator;

import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.opensearch.cluster.routing.ShardRoutingState.RELOCATING;

public class RemoteShardsRebalanceShardsTests extends RemoteShardsBalancerBaseTestCase {

    /**
     * Test remote shard allocation and balancing for standard new cluster setup.
     * <p>
     * Post rebalance primaries should be balanced across all the nodes.
     */
    public void testShardAllocationAndRebalance() {
        final int localOnlyNodes = 20;
        final int remoteCapableNodes = 40;
        final int halfRemoteCapableNodes = remoteCapableNodes / 2;
        final int localIndices = 40;
        final int remoteIndices = 80;
        ClusterState clusterState = createInitialCluster(localOnlyNodes, remoteCapableNodes, localIndices, remoteIndices);
        final StringBuilder excludeNodes = new StringBuilder();
        for (int i = 0; i < halfRemoteCapableNodes; i++) {
            excludeNodes.append(getNodeId(i, true));
            if (i != (remoteCapableNodes / 2 - 1)) {
                excludeNodes.append(", ");
            }
        }
        AllocationService service = this.createRemoteCapableAllocationService(excludeNodes.toString());
        clusterState = allocateShardsAndBalance(clusterState, service);
        RoutingNodes routingNodes = clusterState.getRoutingNodes();
        RoutingAllocation allocation = getRoutingAllocation(clusterState, routingNodes);

        Map<String, Integer> nodePrimariesCounter = getShardCounterPerNodeForRemoteCapablePool(clusterState, allocation, true);
        Map<String, Integer> nodeReplicaCounter = getShardCounterPerNodeForRemoteCapablePool(clusterState, allocation, false);
        int avgPrimariesPerNode = getTotalShardCountAcrossNodes(nodePrimariesCounter) / remoteCapableNodes;

        // Primary and replica are balanced after first allocating unassigned
        for (RoutingNode node : routingNodes) {
            if (RoutingPool.REMOTE_CAPABLE.equals(RoutingPool.getNodePool(node))) {
                if (Integer.parseInt(node.nodeId().split("-")[4]) < halfRemoteCapableNodes) {
                    assertEquals(0, (int) nodePrimariesCounter.getOrDefault(node.nodeId(), 0));
                } else {
                    assertEquals(avgPrimariesPerNode * 2, (int) nodePrimariesCounter.get(node.nodeId()));
                }
                assertTrue(nodeReplicaCounter.getOrDefault(node.nodeId(), 0) >= 0);
            }
        }

        // Remove exclude constraint and rebalance
        service = this.createRemoteCapableAllocationService();
        clusterState = allocateShardsAndBalance(clusterState, service);
        routingNodes = clusterState.getRoutingNodes();
        allocation = getRoutingAllocation(clusterState, routingNodes);
        nodePrimariesCounter = getShardCounterPerNodeForRemoteCapablePool(clusterState, allocation, true);
        nodeReplicaCounter = getShardCounterPerNodeForRemoteCapablePool(clusterState, allocation, false);
        for (RoutingNode node : routingNodes) {
            if (RoutingPool.REMOTE_CAPABLE.equals(RoutingPool.getNodePool(node))) {
                assertEquals(avgPrimariesPerNode, (int) nodePrimariesCounter.get(node.nodeId()));
                assertTrue(nodeReplicaCounter.getOrDefault(node.nodeId(), 0) >= 0);
            }
        }
    }

    private Map<String, Integer> getShardCounterPerNodeForRemoteCapablePool(
        ClusterState clusterState,
        RoutingAllocation allocation,
        boolean primary
    ) {
        final Map<String, Integer> nodePrimariesCounter = new HashMap<>();
        for (ShardRouting shard : clusterState.getRoutingTable().allShards()) {
            if (RoutingPool.REMOTE_CAPABLE.equals(RoutingPool.getShardPool(shard, allocation)) && shard.primary() == primary) {
                nodePrimariesCounter.compute(shard.currentNodeId(), (k, v) -> (v == null) ? 1 : v + 1);
            }
        }
        return nodePrimariesCounter;
    }

    private int getTotalShardCountAcrossNodes(final Map<String, Integer> nodePrimariesCounter) {
        int totalShardCount = 0;
        for (int value : nodePrimariesCounter.values()) {
            totalShardCount += value;
        }
        return totalShardCount;
    }

    /**
     * A local pool that has rebalancing work in every round must not take the whole rebalance budget, which would
     * leave remote capable shards unbalanced.
     */
    public void testRemoteCapableRebalanceNotStarvedByLocalRebalance() {
        final int nodesPerPool = 20;
        ClusterState clusterState = createInitialCluster(nodesPerPool, nodesPerPool, 40, 40);
        String excludeNodes = IntStream.range(0, nodesPerPool / 2)
            .mapToObj(i -> getNodeId(i, false) + "," + getNodeId(i, true))
            .collect(Collectors.joining(","));
        clusterState = allocateShardsAndBalance(clusterState, createRemoteCapableAllocationService(excludeNodes));

        final int localBudget = randomIntBetween(1, 4);
        final int remoteBudget = randomIntBetween(0, 4);
        AllocationService service = createBudgetedAllocationService(localBudget, remoteBudget);
        // one round with the exclusion lifted: both pools now have half of their nodes empty
        clusterState = service.reroute(clusterState, "reroute");

        int[] relocations = countRelocations(clusterState);
        assertEquals(localBudget, relocations[0]);
        assertEquals(remoteBudget, relocations[1]);
    }

    /**
     * Remote capable relocations that are in flight must not use the local rebalance budget, which would leave
     * local only shards unbalanced.
     */
    public void testLocalRebalanceNotStarvedByRemoteCapableRebalance() {
        final int nodesPerPool = 20;
        ClusterState clusterState = createInitialCluster(nodesPerPool, nodesPerPool, 40, 40);
        String excludeNodes = IntStream.range(0, nodesPerPool / 2)
            .mapToObj(i -> getNodeId(i, false) + "," + getNodeId(i, true))
            .collect(Collectors.joining(","));
        clusterState = allocateShardsAndBalance(clusterState, createRemoteCapableAllocationService(excludeNodes));

        final int localBudget = randomIntBetween(1, 3);
        // at least as many remote capable relocations in flight as the local budget, so a shared count would throttle
        final int remoteBudget = localBudget + randomIntBetween(0, 2);
        // first round: only the remote capable pool may rebalance, and its relocations stay in flight
        clusterState = createBudgetedAllocationService(0, remoteBudget).reroute(clusterState, "reroute");
        int[] relocations = countRelocations(clusterState);
        assertEquals(0, relocations[0]);
        assertEquals(remoteBudget, relocations[1]);

        // second round: the local pool gets its whole budget although remote capable relocations are still running
        clusterState = createBudgetedAllocationService(localBudget, remoteBudget).reroute(clusterState, "reroute");
        relocations = countRelocations(clusterState);
        assertEquals(localBudget, relocations[0]);
        assertEquals(remoteBudget, relocations[1]);
    }

    private AllocationService createBudgetedAllocationService(int localBudget, int remoteBudget) {
        Settings settings = Settings.builder()
            .put(ConcurrentRebalanceAllocationDecider.CLUSTER_ROUTING_ALLOCATION_CLUSTER_CONCURRENT_REBALANCE_SETTING.getKey(), localBudget)
            .put(
                ConcurrentRebalanceAllocationDecider.CLUSTER_ROUTING_ALLOCATION_CLUSTER_CONCURRENT_REMOTE_CAPABLE_REBALANCE_SETTING
                    .getKey(),
                remoteBudget
            )
            .build();
        return new MockAllocationService(
            randomAllocationDeciders(settings, EMPTY_CLUSTER_SETTINGS, random()),
            new TestGatewayAllocator(),
            createShardAllocator(settings),
            EmptyClusterInfoService.INSTANCE,
            SNAPSHOT_INFO_SERVICE_WITH_NO_SHARD_SIZES
        );
    }

    /** Returns the number of relocating local only shards and remote capable shards. */
    private static int[] countRelocations(ClusterState clusterState) {
        int[] relocations = new int[2];
        for (RoutingNode node : clusterState.getRoutingNodes()) {
            for (ShardRouting shard : node.shardsWithState(RELOCATING)) {
                boolean remote = RoutingPool.getIndexPool(
                    clusterState.metadata().getIndexSafe(shard.index())
                ) == RoutingPool.REMOTE_CAPABLE;
                relocations[remote ? 1 : 0]++;
            }
        }
        return relocations;
    }
}
