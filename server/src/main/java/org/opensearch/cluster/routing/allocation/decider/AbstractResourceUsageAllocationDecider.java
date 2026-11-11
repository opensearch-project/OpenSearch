/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation.decider;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.cluster.ClusterInfo;
import org.opensearch.cluster.routing.RoutingNode;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.allocation.ResourceUsageAllocationSettings;
import org.opensearch.cluster.routing.allocation.ResourceUsageThrottleTracker;
import org.opensearch.cluster.routing.allocation.ResourceUsageType;
import org.opensearch.cluster.routing.allocation.RoutingAllocation;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.node.NodeResourceUsageStats;

import java.util.Locale;
import java.util.Map;
import java.util.function.LongSupplier;

/**
 * Base class for allocation deciders that throttle placing shards on a node whose resource usage, as reported in
 * {@link ClusterInfo#getNodeResourceUsageStats()}, is too high. The settings live in {@link ResourceUsageAllocationSettings}.
 * <p>
 * Only {@link #canAllocate(ShardRouting, RoutingNode, RoutingAllocation)} is gated, which covers new shard assignment and
 * relocation targets. Shards that are already placed are never moved by these deciders.
 * <p>
 * Primaries and replicas are treated identically:
 * <ul>
 *     <li>usage at or above the throttle threshold: {@link Decision#THROTTLE}</li>
 *     <li>otherwise: {@link Decision#YES}</li>
 * </ul>
 * These deciders never return {@link Decision#NO}. High usage is transient, so the shard waits for the node to cool
 * down rather than being ruled out of the node. Every throttle of an unassigned shard is recorded in the
 * {@link ResourceUsageThrottleTracker} so that the {@link org.opensearch.cluster.routing.allocation.ResourceUsageMonitor}
 * can reroute once the node cools down.
 * <p>
 * The decider fails open (returns {@link Decision#YES}) when it is disabled, when the cluster has a single data node, and
 * when the usage value is missing, unknown (zero, negative or not finite) or older than the configured max age.
 *
 * @opensearch.internal
 */
abstract class AbstractResourceUsageAllocationDecider extends AllocationDecider {

    private static final Logger logger = LogManager.getLogger(AbstractResourceUsageAllocationDecider.class);

    private final String name;
    private final ResourceUsageType resource;
    private final ResourceUsageAllocationSettings resourceUsageSettings;
    private final ResourceUsageThrottleTracker throttleTracker;
    private final LongSupplier currentTimeMillisSupplier;

    AbstractResourceUsageAllocationDecider(
        String name,
        ResourceUsageType resource,
        Settings settings,
        ClusterSettings clusterSettings,
        ResourceUsageThrottleTracker throttleTracker,
        LongSupplier currentTimeMillisSupplier
    ) {
        this.name = name;
        this.resource = resource;
        this.resourceUsageSettings = new ResourceUsageAllocationSettings(settings, clusterSettings);
        this.throttleTracker = throttleTracker;
        this.currentTimeMillisSupplier = currentTimeMillisSupplier;
    }

    @Override
    public final Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
        final String resourceName = resource.displayName();
        if (resourceUsageSettings.isEnabled(resource) == false) {
            return allocation.decision(Decision.YES, name, "the %s usage allocation decider is disabled", resourceName);
        }
        if (allocation.nodes().getDataNodes().size() <= 1) {
            return allocation.decision(Decision.YES, name, "there is only a single data node present");
        }
        final ClusterInfo clusterInfo = allocation.clusterInfo();
        if (clusterInfo == null) {
            return allocation.decision(Decision.YES, name, "the cluster info is unavailable");
        }
        final Map<String, NodeResourceUsageStats> usageStats = clusterInfo.getNodeResourceUsageStats();
        if (usageStats == null || usageStats.isEmpty()) {
            return allocation.decision(Decision.YES, name, "node resource usage stats are unavailable");
        }
        final NodeResourceUsageStats stats = usageStats.get(node.nodeId());
        if (stats == null) {
            return allocation.decision(Decision.YES, name, "no resource usage stats are available for the node");
        }

        // Read each setting once so that one decision uses consistent values.
        final double threshold = resourceUsageSettings.getThrottleThreshold(resource);
        final TimeValue maxAge = resourceUsageSettings.getStatsMaxAge(resource);
        final double usage = resource.usagePercent(stats);
        // The timestamp comes from the data node's clock. A negative age (data node clock ahead) counts as fresh.
        final long ageMillis = currentTimeMillisSupplier.getAsLong() - stats.getTimestamp();
        final String thresholdString = resource.throttleThresholdSetting().getKey() + "=" + formatPercent(threshold);

        if (Double.isFinite(usage) == false || usage <= 0) {
            // The trackers report 0 until their window is full and the CPU probe reports -1 when unavailable.
            return allocation.decision(Decision.YES, name, "the node's %s usage is unknown [%s]", resourceName, usage);
        }
        if (ageMillis > maxAge.millis()) {
            return allocation.decision(
                Decision.YES,
                name,
                "the node's resource usage stats are stale, age [%s] is greater than the max age [%s]",
                TimeValue.timeValueMillis(ageMillis),
                maxAge.getStringRep()
            );
        }
        if (usage >= threshold) {
            logger.trace("[{}] usage [{}] on node [{}] at or above the throttle threshold, throttling", name, usage, node.nodeId());
            if (shardRouting.unassigned()) {
                // Only unassigned shards can be left waiting by a throttle: an assigned shard throttled as a relocation or
                // rebalance target keeps serving from its current node, so it is not recorded.
                throttleTracker.onThrottled(node.nodeId(), shardRouting.shardId());
            }
            return allocation.decision(
                Decision.THROTTLE,
                name,
                "the node's %s usage [%s] is at or above the throttle threshold [%s]",
                resourceName,
                formatPercent(usage),
                thresholdString
            );
        }
        return allocation.decision(
            Decision.YES,
            name,
            "the node's %s usage [%s] is below the throttle threshold [%s]",
            resourceName,
            formatPercent(usage),
            thresholdString
        );
    }

    private static String formatPercent(double value) {
        return String.format(Locale.ROOT, "%.1f%%", value);
    }
}
