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
import org.opensearch.cluster.routing.allocation.ResourceUsageType;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;

import java.util.function.LongSupplier;

/**
 * An allocation decider that throttles placing shards on a node whose CPU usage is too high, as reported in
 * {@link org.opensearch.cluster.ClusterInfo#getNodeResourceUsageStats()}.
 * <p>
 * It is controlled by the {@code cluster.routing.allocation.resource.cpu.*} settings in
 * {@link ResourceUsageAllocationSettings}.
 *
 * @opensearch.internal
 */
public class CpuUsageAllocationDecider extends AbstractResourceUsageAllocationDecider {

    public static final String NAME = "cpu_usage";

    public CpuUsageAllocationDecider(Settings settings, ClusterSettings clusterSettings, ResourceUsageThrottleTracker throttleTracker) {
        this(settings, clusterSettings, throttleTracker, System::currentTimeMillis);
    }

    CpuUsageAllocationDecider(
        Settings settings,
        ClusterSettings clusterSettings,
        ResourceUsageThrottleTracker throttleTracker,
        LongSupplier currentTimeMillisSupplier
    ) {
        super(NAME, ResourceUsageType.CPU, settings, clusterSettings, throttleTracker, currentTimeMillisSupplier);
    }
}
