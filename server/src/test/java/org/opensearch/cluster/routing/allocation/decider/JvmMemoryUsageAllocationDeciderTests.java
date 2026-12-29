/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation.decider;

import org.opensearch.cluster.routing.allocation.ResourceUsageAllocationSettings;
import org.opensearch.cluster.routing.allocation.ResourceUsageThrottleTracker;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.node.NodeResourceUsageStats;

import java.util.function.LongSupplier;

public class JvmMemoryUsageAllocationDeciderTests extends AbstractResourceUsageAllocationDeciderTestCase {

    @Override
    protected AbstractResourceUsageAllocationDecider createDecider(
        Settings settings,
        ClusterSettings clusterSettings,
        ResourceUsageThrottleTracker throttleTracker,
        LongSupplier currentTimeMillis
    ) {
        return new JvmMemoryUsageAllocationDecider(settings, clusterSettings, throttleTracker, currentTimeMillis);
    }

    @Override
    protected String deciderName() {
        return JvmMemoryUsageAllocationDecider.NAME;
    }

    @Override
    protected String resourceName() {
        return "JVM heap";
    }

    @Override
    protected Setting<Boolean> enabledSetting() {
        return ResourceUsageAllocationSettings.CLUSTER_ROUTING_ALLOCATION_RESOURCE_JVM_ENABLED_SETTING;
    }

    @Override
    protected Setting<Double> throttleThresholdSetting() {
        return ResourceUsageAllocationSettings.CLUSTER_ROUTING_ALLOCATION_RESOURCE_JVM_THROTTLE_THRESHOLD_SETTING;
    }

    @Override
    protected Setting<TimeValue> statsMaxAgeSetting() {
        return ResourceUsageAllocationSettings.CLUSTER_ROUTING_ALLOCATION_RESOURCE_JVM_STATS_MAX_AGE_SETTING;
    }

    @Override
    protected NodeResourceUsageStats stats(String nodeId, long timestamp, double usage, double otherUsage) {
        return newStats(nodeId, timestamp, usage, otherUsage);
    }
}
