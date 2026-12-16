/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation;

import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Setting.Property;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;

/**
 * Settings of the CPU and JVM heap usage allocation deciders, read by the deciders and by the {@link ResourceUsageMonitor}.
 * Like {@link DiskThresholdSettings}, it only holds settings: each user creates its own instance, which follows every
 * setting dynamically, and applies its own checks.
 * <p>
 * For each {@link ResourceUsageType}:
 * <ul>
 *     <li>{@code cluster.routing.allocation.resource.<resource>.enabled} turns the decider on. Defaults to {@code false}.</li>
 *     <li>{@code cluster.routing.allocation.resource.<resource>.throttle_threshold} is the usage percentage at or above
 *     which allocations to a node are throttled. Defaults to {@code 95}.</li>
 *     <li>{@code cluster.routing.allocation.resource.<resource>.stats_max_age} is the maximum age of a node's stats sample.
 *     Older samples are ignored. Defaults to {@code 60s}.</li>
 * </ul>
 *
 * @opensearch.internal
 */
public class ResourceUsageAllocationSettings {

    public static final Setting<Boolean> CLUSTER_ROUTING_ALLOCATION_RESOURCE_CPU_ENABLED_SETTING = enabledSetting("cpu");
    public static final Setting<Double> CLUSTER_ROUTING_ALLOCATION_RESOURCE_CPU_THROTTLE_THRESHOLD_SETTING = throttleThresholdSetting(
        "cpu"
    );
    public static final Setting<TimeValue> CLUSTER_ROUTING_ALLOCATION_RESOURCE_CPU_STATS_MAX_AGE_SETTING = statsMaxAgeSetting("cpu");

    public static final Setting<Boolean> CLUSTER_ROUTING_ALLOCATION_RESOURCE_JVM_ENABLED_SETTING = enabledSetting("jvm");
    public static final Setting<Double> CLUSTER_ROUTING_ALLOCATION_RESOURCE_JVM_THROTTLE_THRESHOLD_SETTING = throttleThresholdSetting(
        "jvm"
    );
    public static final Setting<TimeValue> CLUSTER_ROUTING_ALLOCATION_RESOURCE_JVM_STATS_MAX_AGE_SETTING = statsMaxAgeSetting("jvm");

    private static Setting<Boolean> enabledSetting(String resource) {
        return Setting.boolSetting(
            "cluster.routing.allocation.resource." + resource + ".enabled",
            false,
            Property.Dynamic,
            Property.NodeScope
        );
    }

    private static Setting<Double> throttleThresholdSetting(String resource) {
        return Setting.doubleSetting(
            "cluster.routing.allocation.resource." + resource + ".throttle_threshold",
            95.0,
            0.0,
            100.0,
            Property.Dynamic,
            Property.NodeScope
        );
    }

    private static Setting<TimeValue> statsMaxAgeSetting(String resource) {
        return Setting.timeSetting(
            "cluster.routing.allocation.resource." + resource + ".stats_max_age",
            TimeValue.timeValueSeconds(60),
            TimeValue.timeValueMillis(1),
            Property.Dynamic,
            Property.NodeScope
        );
    }

    // Updated by settings-update consumers on the cluster applier thread and read during allocation and cluster info
    // refreshes, hence volatile.
    private volatile boolean cpuEnabled;
    private volatile double cpuThrottleThreshold;
    private volatile TimeValue cpuStatsMaxAge;
    private volatile boolean jvmEnabled;
    private volatile double jvmThrottleThreshold;
    private volatile TimeValue jvmStatsMaxAge;

    public ResourceUsageAllocationSettings(Settings settings, ClusterSettings clusterSettings) {
        this.cpuEnabled = CLUSTER_ROUTING_ALLOCATION_RESOURCE_CPU_ENABLED_SETTING.get(settings);
        this.cpuThrottleThreshold = CLUSTER_ROUTING_ALLOCATION_RESOURCE_CPU_THROTTLE_THRESHOLD_SETTING.get(settings);
        this.cpuStatsMaxAge = CLUSTER_ROUTING_ALLOCATION_RESOURCE_CPU_STATS_MAX_AGE_SETTING.get(settings);
        this.jvmEnabled = CLUSTER_ROUTING_ALLOCATION_RESOURCE_JVM_ENABLED_SETTING.get(settings);
        this.jvmThrottleThreshold = CLUSTER_ROUTING_ALLOCATION_RESOURCE_JVM_THROTTLE_THRESHOLD_SETTING.get(settings);
        this.jvmStatsMaxAge = CLUSTER_ROUTING_ALLOCATION_RESOURCE_JVM_STATS_MAX_AGE_SETTING.get(settings);
        clusterSettings.addSettingsUpdateConsumer(CLUSTER_ROUTING_ALLOCATION_RESOURCE_CPU_ENABLED_SETTING, value -> cpuEnabled = value);
        clusterSettings.addSettingsUpdateConsumer(
            CLUSTER_ROUTING_ALLOCATION_RESOURCE_CPU_THROTTLE_THRESHOLD_SETTING,
            value -> cpuThrottleThreshold = value
        );
        clusterSettings.addSettingsUpdateConsumer(
            CLUSTER_ROUTING_ALLOCATION_RESOURCE_CPU_STATS_MAX_AGE_SETTING,
            value -> cpuStatsMaxAge = value
        );
        clusterSettings.addSettingsUpdateConsumer(CLUSTER_ROUTING_ALLOCATION_RESOURCE_JVM_ENABLED_SETTING, value -> jvmEnabled = value);
        clusterSettings.addSettingsUpdateConsumer(
            CLUSTER_ROUTING_ALLOCATION_RESOURCE_JVM_THROTTLE_THRESHOLD_SETTING,
            value -> jvmThrottleThreshold = value
        );
        clusterSettings.addSettingsUpdateConsumer(
            CLUSTER_ROUTING_ALLOCATION_RESOURCE_JVM_STATS_MAX_AGE_SETTING,
            value -> jvmStatsMaxAge = value
        );
    }

    public boolean isEnabled(ResourceUsageType resource) {
        return resource == ResourceUsageType.CPU ? cpuEnabled : jvmEnabled;
    }

    public double getThrottleThreshold(ResourceUsageType resource) {
        return resource == ResourceUsageType.CPU ? cpuThrottleThreshold : jvmThrottleThreshold;
    }

    public TimeValue getStatsMaxAge(ResourceUsageType resource) {
        return resource == ResourceUsageType.CPU ? cpuStatsMaxAge : jvmStatsMaxAge;
    }
}
