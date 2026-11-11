/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation;

import org.opensearch.common.settings.Setting;
import org.opensearch.node.NodeResourceUsageStats;

import java.util.function.ToDoubleFunction;

/**
 * A resource the CPU and JVM heap usage allocation deciders gate on: its name in decision explanations, its throttle
 * threshold setting in {@link ResourceUsageAllocationSettings}, and the value it reads from {@link NodeResourceUsageStats}.
 *
 * @opensearch.internal
 */
public enum ResourceUsageType {
    CPU(
        "CPU",
        ResourceUsageAllocationSettings.CLUSTER_ROUTING_ALLOCATION_RESOURCE_CPU_THROTTLE_THRESHOLD_SETTING,
        NodeResourceUsageStats::getCpuUtilizationPercent
    ),
    JVM(
        "JVM heap",
        ResourceUsageAllocationSettings.CLUSTER_ROUTING_ALLOCATION_RESOURCE_JVM_THROTTLE_THRESHOLD_SETTING,
        NodeResourceUsageStats::getMemoryUtilizationPercent
    );

    private final String displayName;
    private final Setting<Double> throttleThresholdSetting;
    private final ToDoubleFunction<NodeResourceUsageStats> usagePercent;

    ResourceUsageType(String displayName, Setting<Double> throttleThresholdSetting, ToDoubleFunction<NodeResourceUsageStats> usagePercent) {
        this.displayName = displayName;
        this.throttleThresholdSetting = throttleThresholdSetting;
        this.usagePercent = usagePercent;
    }

    /** The name used in decision explanations, for example "CPU". */
    public String displayName() {
        return displayName;
    }

    /** The throttle threshold setting, named in decision explanations. */
    public Setting<Double> throttleThresholdSetting() {
        return throttleThresholdSetting;
    }

    /** The usage percentage (0 to 100) of this resource in the given stats. */
    public double usagePercent(NodeResourceUsageStats stats) {
        return usagePercent.applyAsDouble(stats);
    }
}

/**
 * How a node's usage of one resource compares with that resource's settings.
 *
 * @opensearch.internal
 */
