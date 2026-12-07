/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation.allocator;

import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.allocation.AllocateUnassignedDecision;
import org.opensearch.cluster.routing.allocation.MoveDecision;

/**
 * <p>
 * A {@link ShardsBalancer} helps the {@link BalancedShardsAllocator} to perform allocation and balancing
 * operations on the cluster.
 * </p>
 *
 * @opensearch.internal
 */
public abstract class ShardsBalancer {

    /**
     * Performs allocation of unassigned shards on nodes within the cluster.
     */
    abstract void allocateUnassigned();

    /**
     * Moves shards that cannot be allocated to a node anymore.
     */
    abstract void moveShards();

    /**
     *  Balances the nodes on the cluster model.
     */
    abstract void balance();

    /**
     * Make a decision for allocating an unassigned shard.
     * @param shardRouting the shard for which the decision has to be made
     * @return the allocation decision
     */
    abstract AllocateUnassignedDecision decideAllocateUnassigned(ShardRouting shardRouting);

    /**
     * Makes a decision on whether to move a started shard to another node.
     * @param shardRouting the shard for which the decision has to be made
     * @return a move decision for the shard
     */
    abstract MoveDecision decideMove(ShardRouting shardRouting);

    /**
     * Makes a decision about moving a single shard to a different node to form a more
     * optimally balanced cluster.
     * @param shardRouting the shard for which the move decision has to be made
     * @return a move decision for the shard
     */
    abstract MoveDecision decideRebalance(ShardRouting shardRouting);

    /**
     * Returns the average of shards per node for the given index
     */
    public float avgShardsPerNode() {
        return Float.MAX_VALUE;
    }

    /**
     * Returns the global average of shards per node
     */
    public float avgShardsPerNode(String index) {
        return Float.MAX_VALUE;
    }

    /**
     * Returns the average of primary shards per node for the given index
     */
    public float avgPrimaryShardsPerNode(String index) {
        return Float.MAX_VALUE;
    }

    /**
     * Returns the average of primary shards per node
     */
    public float avgPrimaryShardsPerNode() {
        return Float.MAX_VALUE;
    }

    /**
     * Returns the whole-byte part of the average disk usage per node, i.e. the tracked byte total divided by the
     * number of nodes shards are balanced across, rounded down. It is an integer so that
     * {@link BalancedShardsAllocator.WeightFunction#weight} can subtract it from a node's byte count exactly and
     * only convert to floating point for the final ratio. The default returns {@code 0}, which disables the
     * disk-usage term for balancers that do not track shard sizes.
     */
    public long avgDiskUsageInBytesPerNode() {
        return 0L;
    }

    /**
     * Returns the sub-byte remainder, in {@code [0, 1)}, that the integer division behind
     * {@link #avgDiskUsageInBytesPerNode()} discards. The exact average is the sum of both values. The remainder
     * only matters when the average is a handful of bytes, but keeping it lets the disk-usage term stay exact
     * (and non-zero) for totals smaller than the node count.
     */
    public double avgDiskUsageFractionalBytesPerNode() {
        return 0.0;
    }

}
