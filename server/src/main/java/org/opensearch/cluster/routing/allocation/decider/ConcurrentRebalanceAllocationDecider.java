/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/*
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.opensearch.cluster.routing.allocation.decider;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.routing.NodeGroup;
import org.opensearch.cluster.routing.RoutingNode;
import org.opensearch.cluster.routing.RoutingNodes;
import org.opensearch.cluster.routing.RoutingPool;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.allocation.RoutingAllocation;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Setting.Property;
import org.opensearch.common.settings.Settings;

import java.util.Map;
import java.util.function.IntSupplier;

/**
 * Similar to the {@link ClusterRebalanceAllocationDecider} this
 * {@link AllocationDecider} controls the number of currently in-progress
 * re-balance (relocation) operations and restricts node allocations if the
 * configured threshold is reached. The default number of concurrent rebalance
 * operations is set to {@code 2}
 * <p>
 * Re-balance operations can be controlled in real-time via the cluster update API using
 * {@code cluster.routing.allocation.cluster_concurrent_rebalance}. Iff this
 * setting is set to {@code -1} the number of concurrent re-balance operations
 * are unlimited.
 * <p>
 * Relocations of {@link RoutingPool#REMOTE_CAPABLE} shards off remote capable nodes have a separate budget,
 * {@code cluster.routing.allocation.cluster_concurrent_remote_capable_rebalance}. The remote shards balancer runs
 * after the local shards balancer, so with one shared budget a busy local pool would leave none for remote shards.
 * <p>
 * Relocations of search replicas off search nodes have a separate budget as well,
 * {@code cluster.routing.allocation.cluster_concurrent_search_replica_rebalance}. Search nodes are balanced after the
 * other nodes, so with one shared budget a busy group of data nodes would leave none for search replicas.
 *
 * @opensearch.internal
 */
public class ConcurrentRebalanceAllocationDecider extends AllocationDecider {

    private static final Logger logger = LogManager.getLogger(ConcurrentRebalanceAllocationDecider.class);

    public static final String NAME = "concurrent_rebalance";

    public static final Setting<Integer> CLUSTER_ROUTING_ALLOCATION_CLUSTER_CONCURRENT_REBALANCE_SETTING = Setting.intSetting(
        "cluster.routing.allocation.cluster_concurrent_rebalance",
        2,
        -1,
        Property.Dynamic,
        Property.NodeScope
    );
    public static final Setting<Integer> CLUSTER_ROUTING_ALLOCATION_CLUSTER_CONCURRENT_REMOTE_CAPABLE_REBALANCE_SETTING = Setting
        .intSetting("cluster.routing.allocation.cluster_concurrent_remote_capable_rebalance", 2, -1, Property.Dynamic, Property.NodeScope);

    public static final Setting<Integer> CLUSTER_ROUTING_ALLOCATION_CLUSTER_CONCURRENT_SEARCH_REPLICA_REBALANCE_SETTING = Setting
        .intSetting("cluster.routing.allocation.cluster_concurrent_search_replica_rebalance", 2, -1, Property.Dynamic, Property.NodeScope);

    private volatile int clusterConcurrentRebalance;
    private volatile int clusterConcurrentRemoteCapableRebalance;
    private volatile int clusterConcurrentSearchReplicaRebalance;

    public ConcurrentRebalanceAllocationDecider(Settings settings, ClusterSettings clusterSettings) {
        this.clusterConcurrentRebalance = CLUSTER_ROUTING_ALLOCATION_CLUSTER_CONCURRENT_REBALANCE_SETTING.get(settings);
        this.clusterConcurrentRemoteCapableRebalance = CLUSTER_ROUTING_ALLOCATION_CLUSTER_CONCURRENT_REMOTE_CAPABLE_REBALANCE_SETTING.get(
            settings
        );
        this.clusterConcurrentSearchReplicaRebalance = CLUSTER_ROUTING_ALLOCATION_CLUSTER_CONCURRENT_SEARCH_REPLICA_REBALANCE_SETTING.get(
            settings
        );
        logger.debug(
            "using [cluster_concurrent_rebalance] with [{}], [cluster_concurrent_remote_capable_rebalance] with [{}], "
                + "[cluster_concurrent_search_replica_rebalance] with [{}]",
            clusterConcurrentRebalance,
            clusterConcurrentRemoteCapableRebalance,
            clusterConcurrentSearchReplicaRebalance
        );
        clusterSettings.addSettingsUpdateConsumer(
            CLUSTER_ROUTING_ALLOCATION_CLUSTER_CONCURRENT_REBALANCE_SETTING,
            this::setClusterConcurrentRebalance
        );
        clusterSettings.addSettingsUpdateConsumer(
            CLUSTER_ROUTING_ALLOCATION_CLUSTER_CONCURRENT_REMOTE_CAPABLE_REBALANCE_SETTING,
            this::setClusterConcurrentRemoteCapableRebalance
        );
        clusterSettings.addSettingsUpdateConsumer(
            CLUSTER_ROUTING_ALLOCATION_CLUSTER_CONCURRENT_SEARCH_REPLICA_REBALANCE_SETTING,
            this::setClusterConcurrentSearchReplicaRebalance
        );
    }

    private void setClusterConcurrentSearchReplicaRebalance(int concurrentRebalance) {
        clusterConcurrentSearchReplicaRebalance = concurrentRebalance;
    }

    private void setClusterConcurrentRemoteCapableRebalance(int concurrentRebalance) {
        clusterConcurrentRemoteCapableRebalance = concurrentRebalance;
    }

    private void setClusterConcurrentRebalance(int concurrentRebalance) {
        clusterConcurrentRebalance = concurrentRebalance;
    }

    @Override
    public Decision canRebalance(ShardRouting shardRouting, RoutingAllocation allocation) {
        if (isRemoteCapableShardOnRemoteCapableNode(shardRouting, allocation)) {
            return canRebalanceRemoteCapable(allocation);
        }
        if (isSearchReplicaOnSearchNode(shardRouting, allocation)) {
            return canRebalanceSearchReplicas(allocation);
        }
        return canRebalanceOthers(allocation);
    }

    /**
     * Whether any rebalancing may start. The local shards balancer asks this before it looks at a single shard, for the
     * data nodes and for the search nodes, so the answer is yes as long as one of the two budgets has room.
     * {@link #canRebalance(ShardRouting, RoutingAllocation)} then holds every shard to the budget it belongs to.
     */
    @Override
    public Decision canRebalance(RoutingAllocation allocation) {
        final Decision others = canRebalanceOthers(allocation);
        if (others.type() == Decision.Type.YES || hasSearchNodes(allocation) == false) {
            return others;
        }
        final Decision searchReplicas = canRebalanceSearchReplicas(allocation);
        return searchReplicas.type() == Decision.Type.YES ? searchReplicas : others;
    }

    private Decision canRebalanceOthers(RoutingAllocation allocation) {
        final int limit = clusterConcurrentRebalance;
        return canRebalance(allocation, "", CLUSTER_ROUTING_ALLOCATION_CLUSTER_CONCURRENT_REBALANCE_SETTING, limit, () -> {
            final int relocatingShards = allocation.routingNodes().getRelocatingShardCount();
            if (relocatingShards < limit) {
                return relocatingShards;
            }
            // relocations between remote capable nodes and between search nodes have their own budgets and must not use up this one
            return relocatingShards - relocatingRemoteCapableShards(allocation) - relocatingSearchReplicas(allocation);
        });
    }

    private Decision canRebalanceRemoteCapable(RoutingAllocation allocation) {
        return canRebalance(
            allocation,
            "remote capable ",
            CLUSTER_ROUTING_ALLOCATION_CLUSTER_CONCURRENT_REMOTE_CAPABLE_REBALANCE_SETTING,
            clusterConcurrentRemoteCapableRebalance,
            () -> relocatingRemoteCapableShards(allocation)
        );
    }

    private Decision canRebalanceSearchReplicas(RoutingAllocation allocation) {
        return canRebalance(
            allocation,
            "search replica ",
            CLUSTER_ROUTING_ALLOCATION_CLUSTER_CONCURRENT_SEARCH_REPLICA_REBALANCE_SETTING,
            clusterConcurrentSearchReplicaRebalance,
            () -> relocatingSearchReplicas(allocation)
        );
    }

    /**
     * Decides for one budget.
     *
     * @param kind             the shards of the budget as the explanation names them, empty for the budget of all other shards
     * @param setting          the setting that holds the limit
     * @param limit            the limit, -1 for none
     * @param relocatingShards the number of relocations that count against the limit, only asked for when there is a limit
     */
    private static Decision canRebalance(
        RoutingAllocation allocation,
        String kind,
        Setting<Integer> setting,
        int limit,
        IntSupplier relocatingShards
    ) {
        if (allocation.isSimulating()) {
            return allocation.decision(Decision.YES, NAME, "concurrent rebalance limits apply when executing the plan");
        }
        if (limit == -1) {
            return allocation.decision(Decision.YES, NAME, "unlimited concurrent %srebalances are allowed", kind);
        }
        final int relocating = relocatingShards.getAsInt();
        if (relocating >= limit) {
            return allocation.decision(
                Decision.THROTTLE,
                NAME,
                "reached the limit of concurrently rebalancing %sshards [%d], cluster setting [%s=%d]",
                kind,
                relocating,
                setting.getKey(),
                limit
            );
        }
        return allocation.decision(
            Decision.YES,
            NAME,
            "below threshold [%d] for concurrent %srebalances, current %srebalance shard count [%d]",
            limit,
            kind,
            kind,
            relocating
        );
    }

    private static boolean isRemoteCapableShardOnRemoteCapableNode(ShardRouting shard, RoutingAllocation allocation) {
        if (shard.assignedToNode() == false || allocation.nodes().getWarmNodes().containsKey(shard.currentNodeId()) == false) {
            return false;
        }
        return RoutingPool.REMOTE_CAPABLE.equals(RoutingPool.getShardPool(shard, allocation));
    }

    private static boolean isSearchReplicaOnSearchNode(ShardRouting shard, RoutingAllocation allocation) {
        return NodeGroup.of(shard) == NodeGroup.SEARCH && NodeGroup.of(allocation.nodes().get(shard.currentNodeId())) == NodeGroup.SEARCH;
    }

    private static boolean hasSearchNodes(RoutingAllocation allocation) {
        for (RoutingNode node : allocation.routingNodes()) {
            if (NodeGroup.of(node.node()) == NodeGroup.SEARCH) {
                return true;
            }
        }
        return false;
    }

    /**
     * Counts the relocations that start on a search node. A search node holds search replicas and nothing else, and a search
     * replica only moves to another search node, so these are the search replicas that are being rebalanced. A search replica
     * that leaves a node of another kind is not counted here.
     */
    private static int relocatingSearchReplicas(RoutingAllocation allocation) {
        int count = 0;
        for (RoutingNode node : allocation.routingNodes()) {
            if (NodeGroup.of(node.node()) == NodeGroup.SEARCH) {
                count += node.numberOfShardsWithState(ShardRoutingState.RELOCATING);
            }
        }
        return count;
    }

    /**
     * Counts the relocations of remote capable shards from one remote capable node to another. Any other relocation,
     * such as a remote capable shard leaving a local only node during a hot to warm migration, is not counted here.
     * Each relocation is counted once, on its source node, as in {@link RoutingNodes#getRelocatingShardCount()}.
     */
    private static int relocatingRemoteCapableShards(RoutingAllocation allocation) {
        final Map<String, DiscoveryNode> warmNodes = allocation.nodes().getWarmNodes();
        int count = 0;
        for (String nodeId : warmNodes.keySet()) {
            RoutingNode node = allocation.routingNodes().node(nodeId);
            if (node == null || node.numberOfShardsWithState(ShardRoutingState.RELOCATING) == 0) {
                continue;
            }
            for (ShardRouting shard : node.shardsWithState(ShardRoutingState.RELOCATING)) {
                if (warmNodes.containsKey(shard.relocatingNodeId())
                    && RoutingPool.REMOTE_CAPABLE.equals(RoutingPool.getShardPool(shard, allocation))) {
                    count++;
                }
            }
        }
        return count;
    }
}
