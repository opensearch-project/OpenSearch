/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.metadata.WorkloadGroup;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.settings.Settings;
import org.opensearch.wlm.MutableWorkloadGroupFragment.ResiliencyMode;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.AcquirePermitRequest;

import java.util.Map;
import java.util.OptionalLong;
import java.util.function.BiFunction;

import org.mockito.Mockito;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

/**
 * Fixtures the shared-tier tests share. It builds acquire requests, bucket keys, workload groups and cluster states, and a
 * stand-in for a coordinator's request queues.
 */
final class SharedThrottleTestPermits {

    // A coordinator task id no test registers, so a task check reports the permit's search as finished.
    static final long NO_SUCH_TASK = Long.MAX_VALUE;
    // What a stand-in queue answers a grant with. ADMITTED names an admitted request whose task is NO_SUCH_TASK, and
    // NOT_ADMITTED says the queue had nothing to admit.
    static final OptionalLong ADMITTED = OptionalLong.of(NO_SUCH_TASK);
    static final OptionalLong NOT_ADMITTED = OptionalLong.empty();

    private SharedThrottleTestPermits() {}

    static boolean tryAcquire(
        SharedThrottleTracker tracker,
        String bucketKey,
        int sharedLimit,
        String permitId,
        long ttlNanos,
        String coordinatorId
    ) {
        return tryAcquire(tracker, bucketKey, sharedLimit, permitId, ttlNanos, coordinatorId, NO_SUCH_TASK);
    }

    static boolean tryAcquire(
        SharedThrottleTracker tracker,
        String bucketKey,
        int sharedLimit,
        String permitId,
        long ttlNanos,
        String coordinatorId,
        long coordinatorTaskId
    ) {
        // The tracker never reads wants_queue.
        return tracker.tryAcquire(
            new AcquirePermitRequest(bucketKey, sharedLimit, permitId, ttlNanos, coordinatorId, coordinatorTaskId, false)
        );
    }

    /** The bucket key {@link WorkloadGroupService} builds for a group throttled as a whole, with no {@code by}. */
    static String groupBucketKey(String groupId) {
        return groupId + WorkloadGroupService.BUCKET_KEY_DELIMITER + WorkloadGroupThrottleSettings.GROUP_SCOPE
            + WorkloadGroupService.BUCKET_KEY_DELIMITER + WorkloadGroupThrottleSettings.GROUP_SCOPE;
    }

    /** A workload group named {@code <groupId>-name} with the given mode, throttling and queue settings. */
    static WorkloadGroup workloadGroup(String groupId, ResiliencyMode mode, Settings throttling, Settings queue) {
        return new WorkloadGroup(
            groupId + "-name",
            groupId,
            new MutableWorkloadGroupFragment(mode, Map.of(ResourceType.MEMORY, 0.5), Settings.EMPTY, throttling, queue),
            1L
        );
    }

    /** An ENFORCED group whose only throttle tier is {@code shared_limit}, with the given queue settings. */
    static WorkloadGroup sharedLimitGroup(String groupId, int sharedLimit, Settings queue) {
        return workloadGroup(groupId, ResiliencyMode.ENFORCED, Settings.builder().put("shared_limit", sharedLimit).build(), queue);
    }

    /** A cluster state with {@code nodes}, whose metadata holds exactly {@code groups}. */
    static ClusterState clusterState(DiscoveryNodes nodes, Map<String, WorkloadGroup> groups) {
        return ClusterState.builder(ClusterName.DEFAULT).nodes(nodes).metadata(Metadata.builder().workloadGroups(groups)).build();
    }

    /**
     * Wires a stand-in for a coordinator's request queues into {@code service}, with a no-op settle step, and returns it so a
     * test can stub more of it. It answers every grant with {@code admit}, given the grant's bucket key and permit, and
     * reports no retained request.
     */
    static WorkloadGroupQueueService wireQueue(
        WorkloadGroupSharedThrottleService service,
        BiFunction<String, Releasable, OptionalLong> admit
    ) {
        final WorkloadGroupQueueService queue = Mockito.mock(WorkloadGroupQueueService.class);
        when(queue.admitWithPermit(anyString(), any())).thenAnswer(
            invocation -> admit.apply(invocation.getArgument(0), invocation.getArgument(1))
        );
        service.setQueueService(queue, (groupId, bucketKey) -> {});
        return queue;
    }
}
