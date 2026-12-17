/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.Version;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;

import java.util.Map;

/**
 * Keys of the workload group {@code queue} object, a nested {@link Settings} bag alongside {@code throttling}.
 * <p>
 * {@code size_per_bucket} is the maximum number of requests that wait for a throttle permit per throttle bucket on each
 * coordinator, after the group's {@code node_limit} or {@code shared_limit} could not grant them one. {@code 0} disables
 * queueing, and MONITOR groups never queue. A fixed per-group ceiling ({@link #MAX_GROUP_QUEUE_DEPTH}) bounds the requests
 * a group retains on one coordinator, both the waiting ones and those whose {@code shared_limit} acquire is still in flight.
 * <p>
 * There is no queue timeout, since legitimate wait grows with backlog and any fixed timeout would cancel healthy requests
 * under a large slow burst. A waiting request leaves when admitted or when its task is cancelled. A search is cancelled on
 * client disconnect or by its {@code cancel_after_time_interval}. A scroll page is not queued and gets the same immediate
 * rejection, since a page that waited past its client's timeout would still consume the page the client retries for. Freed
 * permits go to the queue first, so a scroll page is rejected while its bucket has a backlog, unless the bucket's owner
 * has more free shared permits than coordinators waiting for them.
 * <p>
 * Queueing on {@code shared_limit} needs every node that can own a {@code shared_limit} bucket on or after
 * {@link #MIN_SUPPORTED_VERSION}, since the bucket's owner must push a freed permit to the waiting coordinator. Those are
 * the data nodes on {@link WorkloadGroupThrottleSettings#MIN_SUPPORTED_VERSION} or later, so the version of a dedicated
 * cluster-manager or coordinating-only node does not matter. While one of them is on an older version, a request that
 * {@code shared_limit} denies, or that the shared tier cannot answer, gets the same immediate rejection as without a
 * queue, and a waiting request that only {@code shared_limit} could admit is admitted without a permit. Queueing on
 * {@code node_limit} is local to each coordinator.
 * <p>
 * Workload group XContent writes {@code size_per_bucket} as a JSON number when its stored value is an integer. Any other
 * value, and every other stored key, is written verbatim as a string.
 */
@ExperimentalApi
public class WorkloadGroupQueueSettings {

    /**
     * First version with request queueing and its formats, which are queue config in workload group metadata and in
     * create/update requests, and queue stats. Later than {@link WorkloadGroupThrottleSettings#MIN_SUPPORTED_VERSION},
     * since 3.10 shipped throttling without them.
     */
    public static final Version MIN_SUPPORTED_VERSION = Version.V_3_11_0;

    /** Default of {@link #SIZE_PER_BUCKET}, which disables queueing. */
    public static final int DEFAULT_SIZE_PER_BUCKET = 0;

    /**
     * Fixed ceiling on the requests one group retains across all its buckets on one coordinator, both the waiting ones
     * and those whose {@code shared_limit} acquire is still in flight. It is not a setting because it bounds
     * coordinator memory when buckets follow principals, whose number clients control.
     */
    public static final int MAX_GROUP_QUEUE_DEPTH = 1_000;

    /**
     * Upper bound of {@link #SIZE_PER_BUCKET}. It equals the group ceiling so a group throttled as a whole, which has one
     * bucket, can queue the full group budget.
     */
    public static final int MAX_SIZE_PER_BUCKET = MAX_GROUP_QUEUE_DEPTH;

    /**
     * Per-coordinator bounded queue depth per throttle bucket. {@code 0} disables queueing. The value must be non-negative
     * and must not exceed {@link #MAX_SIZE_PER_BUCKET}.
     */
    public static final Setting<Integer> SIZE_PER_BUCKET = Setting.intSetting(
        "size_per_bucket",
        DEFAULT_SIZE_PER_BUCKET,
        Integer.MIN_VALUE,
        value -> {
            if (value < 0) {
                throw new IllegalArgumentException("queue.size_per_bucket must be non-negative but was " + value);
            }
            if (value > MAX_SIZE_PER_BUCKET) {
                throw new IllegalArgumentException("queue.size_per_bucket must not exceed " + MAX_SIZE_PER_BUCKET + " but was " + value);
            }
        }
    );

    private static final Map<String, Setting<?>> REGISTERED_SETTINGS = Map.of(SIZE_PER_BUCKET.getKey(), SIZE_PER_BUCKET);

    private WorkloadGroupQueueSettings() {
        throw new UnsupportedOperationException("Utility class");
    }

    /**
     * Per-key validation: every key must be registered and {@code size_per_bucket} must be an integer within its bounds.
     * Safe on a partial update fragment. {@code size_per_bucket} is the only queue key, so there are no cross-field rules
     * and no merged-config validator (unlike {@link WorkloadGroupThrottleSettings}).
     *
     * @param queue the queue settings to validate
     * @throws IllegalArgumentException if any key is unknown or any value is invalid
     */
    public static void validate(Settings queue) {
        if (queue == null) {
            return;
        }
        for (String key : queue.keySet()) {
            String value = queue.get(key);
            Setting<?> setting = REGISTERED_SETTINGS.get(key);
            if (setting == null) {
                throw new IllegalArgumentException("Unknown queue setting: " + key);
            }
            // null value means "clear this key" — skip value validation
            if (value == null) {
                continue;
            }
            try {
                setting.get(Settings.builder().put(key, value).build());
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Invalid value '" + value + "' for queue." + key + ": " + e.getMessage(), e);
            }
        }
    }
}
