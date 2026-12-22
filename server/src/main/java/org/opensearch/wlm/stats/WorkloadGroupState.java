/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm.stats;

import org.opensearch.common.metrics.CounterMetric;
import org.opensearch.wlm.ResourceType;

import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * This class will keep the point in time view of the workload group stats
 */
public class WorkloadGroupState {
    /**
     * co-ordinator level completions at the workload group level, this is a cumulative counter since the Opensearch start time
     */
    public final CounterMetric totalCompletions = new CounterMetric();

    /**
     * rejections at the workload group level, this is a cumulative counter since the OpenSearch start time
     */
    public final CounterMetric totalRejections = new CounterMetric();

    /**
     * this will track the cumulative failures in a workload group
     */
    public final CounterMetric failures = new CounterMetric();

    /**
     * This will track total number of cancellations in the workload group due to all resource type breaches
     */
    public final CounterMetric totalCancellations = new CounterMetric();

    /**
     * This will track the cumulative requests throttled in the workload group since the OpenSearch start time. A request is
     * counted when it is rejected because it exceeded the group's {@code node_limit} and/or {@code shared_limit}, or because
     * the shared limit could not be checked (cluster-wide throttle unavailable). A request that waits in the queue instead is
     * not counted.
     */
    public final CounterMetric totalThrottled = new CounterMetric();

    /**
     * This will track the cumulative requests that would have been throttled in MONITOR mode but were admitted anyway, in the
     * workload group since the OpenSearch start time, for the same causes as {@link #totalThrottled} ({@code node_limit},
     * {@code shared_limit}, or the shared tier being unavailable). It gives operators a signal to size those limits before
     * switching a group to an enforcing mode. Unlike {@link #totalThrottled}, no request was actually rejected. MONITOR never
     * queues, so this also counts breaches an enforcing group would have queued.
     */
    public final CounterMetric totalWouldThrottle = new CounterMetric();

    /** Requests rejected because the group's request queue was full (also counted in {@link #totalThrottled}). */
    public final CounterMetric queueRejections = new CounterMetric();

    /** Requests that left the request queue, admitted or cancelled. */
    public final CounterMetric queueCompletions = new CounterMetric();

    /**
     * Total time requests spent waiting in the request queue, in nanos. Summed in nanos and converted to millis only when
     * read, so each request's sub-millisecond remainder is not dropped.
     */
    public final CounterMetric queueWaitTimeNanos = new CounterMetric();

    /**
     * This is used to store the resource type state both for CPU and MEMORY
     */
    private final Map<ResourceType, ResourceTypeState> resourceState;

    public WorkloadGroupState() {
        resourceState = new EnumMap<>(ResourceType.class);
        for (ResourceType resourceType : ResourceType.values()) {
            if (resourceType.hasStatsEnabled()) {
                resourceState.put(resourceType, new ResourceTypeState(resourceType));
            }
        }
    }

    /**
     *
     * @return co-ordinator completions in the workload group
     */
    public long getTotalCompletions() {
        return totalCompletions.count();
    }

    /**
     *
     * @return rejections in the workload group
     */
    public long getTotalRejections() {
        return totalRejections.count();
    }

    /**
     *
     * @return failures in the workload group
     */
    public long getFailures() {
        return failures.count();
    }

    public long getTotalCancellations() {
        return totalCancellations.count();
    }

    /**
     *
     * @return requests throttled in the workload group
     */
    public long getTotalThrottled() {
        return totalThrottled.count();
    }

    /**
     *
     * @return requests that would have been throttled in MONITOR mode in the workload group
     */
    public long getTotalWouldThrottle() {
        return totalWouldThrottle.count();
    }

    /**
     *
     * @return requests rejected because the workload group's request queue was full
     */
    public long getQueueRejections() {
        return queueRejections.count();
    }

    /**
     *
     * @return requests that left the request queue, admitted or cancelled
     */
    public long getQueueCompletions() {
        return queueCompletions.count();
    }

    /**
     *
     * @return total time requests spent waiting in the request queue, in millis
     */
    public long getQueueWaitTimeMillis() {
        return TimeUnit.NANOSECONDS.toMillis(queueWaitTimeNanos.count());
    }

    /**
     * getter for workload group resource state
     * @return the workload group resource state
     */
    public Map<ResourceType, ResourceTypeState> getResourceState() {
        return resourceState;
    }

    /**
     * This class holds the resource level stats for the workload group
     */
    public static class ResourceTypeState {
        public final ResourceType resourceType;
        public final CounterMetric cancellations = new CounterMetric();
        public final CounterMetric rejections = new CounterMetric();
        private double lastRecordedUsage = 0;

        public ResourceTypeState(ResourceType resourceType) {
            this.resourceType = resourceType;
        }

        public void setLastRecordedUsage(double recordedUsage) {
            lastRecordedUsage = recordedUsage;
        }

        public double getLastRecordedUsage() {
            return lastRecordedUsage;
        }
    }
}
