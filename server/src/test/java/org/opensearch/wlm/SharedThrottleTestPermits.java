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
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.settings.Settings;
import org.opensearch.wlm.MutableWorkloadGroupFragment.ResiliencyMode;
import org.opensearch.wlm.SharedThrottleTracker.TicketOutcome;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

import org.mockito.Mockito;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

/** Fixtures the shared-tier tests share, from acquire requests and cluster states to a stand-in for a coordinator's queues. */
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

    // A probe, for a bucket that holds no ticket. Its view owns no bucket, so the probe's compute never pops a ticket.
    static boolean tryAcquire(
        SharedThrottleTracker tracker,
        String bucketKey,
        int sharedLimit,
        String permitId,
        long ttlNanos,
        String coordinatorId,
        long coordinatorTaskId
    ) {
        final List<SharedThrottleTracker.TicketAnswer> answers = new ArrayList<>();
        final boolean granted = tracker.tryAcquire(
            request(bucketKey, sharedLimit, permitId, ttlNanos, coordinatorId, coordinatorTaskId),
            new TestOwnerView(sharedLimit).owns(bucketKey, false),
            answers
        );
        assert answers.isEmpty() : "a view that owns no bucket pops nothing";
        return granted;
    }

    // A probe request. The tracker never reads hold, which the service decides on.
    static WorkloadGroupSharedThrottleService.AcquirePermitRequest request(
        String bucketKey,
        int sharedLimit,
        String permitId,
        long ttlNanos,
        String coordinatorId,
        long coordinatorTaskId
    ) {
        return new WorkloadGroupSharedThrottleService.AcquirePermitRequest(
            bucketKey,
            sharedLimit,
            permitId,
            ttlNanos,
            coordinatorId,
            coordinatorTaskId,
            false
        );
    }

    // A ticket as the coordinator sends it.
    static WorkloadGroupSharedThrottleService.AcquirePermitRequest holdRequest(
        String bucketKey,
        int sharedLimit,
        String permitId,
        DiscoveryNode coordinator
    ) {
        return new WorkloadGroupSharedThrottleService.AcquirePermitRequest(
            bucketKey,
            sharedLimit,
            permitId,
            WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS,
            coordinator.getEphemeralId(),
            SharedThrottleTracker.TICKET_TASK_ID,
            true,
            WorkloadGroupSharedThrottleService.HOLD_REPLY_TIMEOUT.millis()
        );
    }

    /**
     * A scripted {@link SharedThrottleTracker.OwnerView}. By default its ring is initialized, it owns and can hold every
     * bucket at its default live limit, and every coordinator is a member. It counts the reads of {@link #owns} and
     * {@link #liveLimit}. Safe for concurrent use.
     */
    static final class TestOwnerView implements SharedThrottleTracker.OwnerView {
        private volatile boolean ringInitialized = true;
        private volatile int defaultLiveLimit;
        private final Map<String, Boolean> owns = new ConcurrentHashMap<>();
        private final Map<String, Integer> liveLimits = new ConcurrentHashMap<>();
        private final Map<String, Boolean> holdable = new ConcurrentHashMap<>();
        private final Map<String, Boolean> members = new ConcurrentHashMap<>();
        final AtomicInteger ownsReads = new AtomicInteger();
        final AtomicInteger liveLimitReads = new AtomicInteger();

        TestOwnerView(int defaultLiveLimit) {
            this.defaultLiveLimit = defaultLiveLimit;
        }

        TestOwnerView ringInitialized(boolean initialized) {
            this.ringInitialized = initialized;
            return this;
        }

        TestOwnerView owns(String bucketKey, boolean owned) {
            owns.put(bucketKey, owned);
            return this;
        }

        TestOwnerView liveLimit(int limit) {
            this.defaultLiveLimit = limit;
            return this;
        }

        TestOwnerView liveLimit(String bucketKey, int limit) {
            liveLimits.put(bucketKey, limit);
            return this;
        }

        TestOwnerView holdable(String bucketKey, boolean holdable) {
            this.holdable.put(bucketKey, holdable);
            return this;
        }

        TestOwnerView member(String coordinatorId, boolean member) {
            members.put(coordinatorId, member);
            return this;
        }

        // The state without counting a read, for assertions and reference models.
        boolean ownsNow(String bucketKey) {
            return owns.getOrDefault(bucketKey, true);
        }

        int liveLimitNow(String bucketKey) {
            return liveLimits.getOrDefault(bucketKey, defaultLiveLimit);
        }

        boolean holdableFlag(String bucketKey) {
            return holdable.getOrDefault(bucketKey, true);
        }

        @Override
        public boolean ringInitialized() {
            return ringInitialized;
        }

        @Override
        public boolean owns(String bucketKey) {
            ownsReads.incrementAndGet();
            return ownsNow(bucketKey);
        }

        @Override
        public int liveLimit(String bucketKey) {
            liveLimitReads.incrementAndGet();
            return liveLimitNow(bucketKey);
        }

        // As the service's holdable, which requires an initialized ring, ownership and a live limit of at least 1.
        @Override
        public boolean holdable(String bucketKey) {
            return ringInitialized && ownsNow(bucketKey) && liveLimitNow(bucketKey) >= 1 && holdableFlag(bucketKey);
        }

        @Override
        public boolean isMember(String coordinatorId) {
            return members.getOrDefault(coordinatorId, true);
        }
    }

    /**
     * A held request whose task a test can cancel. It records the service's answers, which may arrive on GENERIC while a
     * test reads them. The tracker never answers a holder itself.
     */
    static class TestHolder implements WorkloadGroupSharedThrottleService.Holder {
        // The requester timeout of a remote holder, unless a test needs another.
        static final long REPLY_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(60);

        private final String name;
        private final long replyTimeoutNanos;
        final List<TicketOutcome> outcomes = new CopyOnWriteArrayList<>();
        final List<Boolean> queued = new CopyOnWriteArrayList<>();
        volatile boolean cancelled;

        TestHolder(String name, long replyTimeoutNanos) {
            this.name = name;
            this.replyTimeoutNanos = replyTimeoutNanos;
        }

        /** A held request from another node, answered on its channel. Its timeout is the service's HOLD_REPLY_TIMEOUT. */
        static TestHolder remote(String name) {
            return new TestHolder(name, REPLY_TIMEOUT_NANOS);
        }

        /** The owner's own ticket, which never expires. */
        static TestHolder local(String name) {
            return new TestHolder(name, SharedThrottleTracker.NO_REPLY_TIMEOUT);
        }

        @Override
        public boolean isCancelled() {
            return cancelled;
        }

        @Override
        public long replyTimeoutNanos() {
            return replyTimeoutNanos;
        }

        @Override
        public void answer(TicketOutcome outcome, boolean wasQueued) {
            outcomes.add(outcome);
            queued.add(wasQueued);
        }

        @Override
        public String toString() {
            return name;
        }
    }

    // Runs a and b on two threads released together, alternating with iteration which starts first, and fails with what
    // either threw.
    static void race(int iteration, Runnable a, Runnable b) throws InterruptedException {
        final CyclicBarrier barrier = new CyclicBarrier(2);
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread threadA = new Thread(() -> awaitThenRun(barrier, a, failure));
        final Thread threadB = new Thread(() -> awaitThenRun(barrier, b, failure));
        final Thread startedFirst = iteration % 2 == 0 ? threadA : threadB;
        startedFirst.start();
        (startedFirst == threadA ? threadB : threadA).start();
        threadA.join();
        threadB.join();
        if (failure.get() != null) {
            throw new AssertionError("a racing action failed", failure.get());
        }
    }

    private static void awaitThenRun(CyclicBarrier barrier, Runnable runnable, AtomicReference<Throwable> failure) {
        try {
            barrier.await();
            runnable.run();
        } catch (Throwable t) {
            failure.compareAndSet(null, t);
        }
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

    // Wires into service a stand-in for a coordinator's request queues, with a no-op settle step, that answers every grant
    // with admit(bucketKey, permit) and reports no retained request. Returns it so a test can stub more of it.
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
