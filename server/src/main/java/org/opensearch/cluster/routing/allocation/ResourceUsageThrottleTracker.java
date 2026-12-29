/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation;

import org.opensearch.core.index.shard.ShardId;

import java.util.Collection;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Records, per node, the unassigned shards whose allocation to that node the CPU or JVM heap usage allocation deciders
 * throttled. The {@link ResourceUsageMonitor} reads it to reroute only when a shard that these deciders held back is
 * still waiting after its node cooled down, so that throttling by any other decider never makes the monitor reroute.
 * <p>
 * The deciders write to it from allocation runs and the monitor reads and prunes it from cluster info refreshes. Each
 * node's entry is only changed through atomic map operations, so a record added while the monitor removes the node's
 * last shard is never lost.
 *
 * @opensearch.internal
 */
public final class ResourceUsageThrottleTracker {

    private final ConcurrentMap<String, Set<ShardId>> throttledShardsByNode = new ConcurrentHashMap<>();

    /**
     * Records that allocating a copy of the given shard to the given node was throttled because of the node's resource
     * usage.
     */
    public void onThrottled(String nodeId, ShardId shardId) {
        throttledShardsByNode.compute(nodeId, (id, shards) -> {
            final Set<ShardId> result = shards == null ? ConcurrentHashMap.newKeySet() : shards;
            result.add(shardId);
            return result;
        });
    }

    /**
     * Returns a snapshot of the nodes with at least one recorded shard.
     */
    public Set<String> throttledNodeIds() {
        return Set.copyOf(throttledShardsByNode.keySet());
    }

    /**
     * Returns a snapshot of the shards recorded for the given node, or an empty set if there are none.
     */
    public Set<ShardId> throttledShards(String nodeId) {
        final Set<ShardId> shards = throttledShardsByNode.get(nodeId);
        return shards == null ? Set.of() : Set.copyOf(shards);
    }

    /**
     * Removes the given shards from the given node's records, and the node itself once it has none left.
     */
    public void remove(String nodeId, Collection<ShardId> shardIds) {
        throttledShardsByNode.computeIfPresent(nodeId, (id, shards) -> {
            shards.removeAll(shardIds);
            return shards.isEmpty() ? null : shards;
        });
    }

    /**
     * Removes every record for the given node, once a reroute has been triggered for it.
     */
    public void clear(String nodeId) {
        throttledShardsByNode.remove(nodeId);
    }

    /**
     * Removes every record, for example when both deciders are disabled.
     */
    public void clearAll() {
        throttledShardsByNode.clear();
    }
}
