/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.opensearch.action.search.SearchTask;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.OpenSearchExecutors;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.search.backpressure.trackers.NodeDuressTrackers;
import org.opensearch.test.MockLogAppender;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;
import org.opensearch.wlm.MutableWorkloadGroupFragment.ResiliencyMode;
import org.opensearch.wlm.cancellation.WorkloadGroupTaskCancellationService;
import org.opensearch.wlm.stats.WorkloadGroupState;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.mockito.Mockito;

import static org.opensearch.wlm.SharedThrottleTestPermits.groupBucketKey;
import static org.opensearch.wlm.SharedThrottleTestPermits.workloadGroup;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.deniedMarker;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.unavailableMarker;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/**
 * Accounting of the shared-tier queueing paths that {@link WorkloadGroupService} takes through
 * {@link WorkloadGroupSharedThrottleService#acquireOrPark}. The shared service is real, but its acquire is stubbed, so each
 * owner verdict (a grant, a denial, an unavailable shared tier, a search-pool rejection) is forced deterministically
 * without a transport.
 */
public class WlmSharedDenialAccountingTests extends OpenSearchTestCase {

    private static final String GROUP = "wg-shared";
    private static final String BUCKET = groupBucketKey(GROUP);
    private static final String QUEUE_FULL_DENIAL = "Request throttled: workload group ["
        + GROUP
        + "-name] reached its shared limit of 1 concurrent requests, and its request queue is full.";
    private static final String QUEUE_FULL_UNAVAILABLE = "Request throttled: workload group ["
        + GROUP
        + "-name] could not check its shared limit of 1 concurrent requests (cluster-wide throttle unavailable), "
        + "and its request queue is full.";

    private WorkloadGroupsStateAccessor stateAccessor;
    private WorkloadGroupService service;
    private WorkloadGroupQueueService queueService;
    private WorkloadGroupSharedThrottleService shared;
    private Metadata metadata;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        ClusterService mockClusterService = Mockito.mock(ClusterService.class);
        ThreadPool mockThreadPool = Mockito.mock(ThreadPool.class);
        // The queue wraps retained requests' listeners to restore the caller's thread context, so the mock needs a real one.
        when(mockThreadPool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        WorkloadManagementSettings mockSettings = Mockito.mock(WorkloadManagementSettings.class);
        NodeDuressTrackers duress = Mockito.mock(NodeDuressTrackers.class);
        when(duress.isNodeInDuress()).thenReturn(false);
        when(mockSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        // Direct executor so the queue's admit/reject dispatch completes synchronously and assertions stay simple.
        when(mockThreadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(OpenSearchExecutors.newDirectExecutorService());

        stateAccessor = new WorkloadGroupsStateAccessor();
        stateAccessor.addNewWorkloadGroup(GROUP);

        queueService = new WorkloadGroupQueueService(mockThreadPool, stateAccessor);
        service = new WorkloadGroupService(
            Mockito.mock(WorkloadGroupTaskCancellationService.class),
            mockClusterService,
            mockThreadPool,
            mockSettings,
            duress,
            stateAccessor,
            new HashSet<>(),
            new HashSet<>(),
            queueService
        );

        // shared_limit only (no node tier) so every request goes straight to the shared/queueing path.
        ClusterState clusterState = Mockito.mock(ClusterState.class);
        metadata = Mockito.mock(Metadata.class);
        when(mockClusterService.state()).thenReturn(clusterState);
        when(clusterState.metadata()).thenReturn(metadata);
        when(mockClusterService.getSettings()).thenReturn(Settings.EMPTY);
        stubGroup(Settings.builder().put("shared_limit", 1).build(), 1);

        // The owner ring has an eligible owner, so shared_limit applies, and every node that can own a bucket supports
        // queueing, so a shared-tier denial may park.
        shared = spy(new WorkloadGroupSharedThrottleService(mockClusterService, mockThreadPool, Mockito.mock(TransportService.class)));
        doReturn(true).when(shared).hasEligibleOwner();
        doReturn(true).when(shared).ownersSupportQueueing();
        service.setSharedThrottleService(shared);
    }

    // node_limit=nodeLimit and shared_limit=1, so a request the node tier denies goes on to the shared tier.
    private void stubNodeAndSharedGroup(int nodeLimit) {
        stubGroup(Settings.builder().put("node_limit", nodeLimit).put("shared_limit", 1).build(), 5);
    }

    private void stubGroup(Settings throttling, int sizePerBucket) {
        Settings queue = Settings.builder().put("size_per_bucket", sizePerBucket).build();
        when(metadata.workloadGroups()).thenReturn(Map.of(GROUP, workloadGroup(GROUP, ResiliencyMode.ENFORCED, throttling, queue)));
    }

    private WorkloadGroupState state() {
        return stateAccessor.getWorkloadGroupState(GROUP);
    }

    /** Issues one request through the full acquire path, returning what the listener saw. */
    private Outcome request() {
        WorkloadGroupTask task = newTask();
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.putHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, GROUP);
        task.setWorkloadGroupId(threadContext);
        Outcome outcome = new Outcome();
        outcome.task = task;
        ActionListener<Releasable> listener = ActionListener.wrap(p -> {
            outcome.permit.set(p);
            outcome.admitted.incrementAndGet();
        }, e -> {
            outcome.failure.set(e);
            outcome.failed.incrementAndGet();
        });
        service.acquireThrottlePermit(task, () -> false, listener);
        return outcome;
    }

    private static final class Outcome {
        final AtomicReference<Releasable> permit = new AtomicReference<>();
        final AtomicReference<Exception> failure = new AtomicReference<>();
        final AtomicInteger admitted = new AtomicInteger();
        final AtomicInteger failed = new AtomicInteger();
        WorkloadGroupTask task;
    }

    // Stubs the shared tier's acquire, whether it asks to queue or not, so verdict completes the acquire's listener.
    private void stubAcquire(Consumer<ActionListener<Releasable>> verdict) {
        doAnswer(invocation -> {
            ActionListener<Releasable> listener = invocation.getArgument(5);
            verdict.accept(listener);
            return null;
        }).when(shared).acquireAsync(anyString(), anyInt(), anyLong(), anyBoolean(), anyBoolean(), any());
    }

    // The request was never retained, since a retained request asks the owner to register this coordinator on a denial.
    private void verifyNoQueueingAcquire() {
        Mockito.verify(shared, Mockito.never()).acquireAsync(anyString(), anyInt(), anyLong(), anyBoolean(), eq(true), any());
    }

    private static final AtomicLong TASK_IDS = new AtomicLong();

    private static WorkloadGroupTask newTask() {
        return new SearchTask(TASK_IDS.incrementAndGet(), "", "", () -> "", null, null);
    }

    // ---------------------------------------------------------------------------------------------------------------

    /** A granted acquire admits the request and counts neither a queue wait nor a throttle. */
    public void testGrantedAdmitsWithoutCountingQueuedOrThrottled() {
        Releasable permit = () -> {};
        stubAcquire(listener -> listener.onResponse(permit));

        Outcome o = request();
        assertEquals("granted request must be admitted", 1, o.admitted.get());
        assertSame(permit, o.permit.get());
        assertTrue("a request admitted against a shared permit carries the throttle charge", o.task.isThrottleCounted());
        assertEquals(0, queueService.waitingDepth(GROUP));
        assertEquals("an enqueue-first pass-through is not a wait", 0, state().getQueueCompletions());
        assertEquals(0, state().getTotalThrottled());
        assertEquals("no queue wait recorded for a self-supplied admission", 0, state().getQueueWaitTimeMillis());
    }

    /**
     * A pending request, whose acquire the owner has not answered, is retained, but {@code isQueued} is false for it. A
     * denial makes it wait, so {@code isQueued} turns true, and nothing is rejected. The owner's pushed grant then
     * admits it, and only that admission ends its wait, which is then recorded and counted once in
     * {@code queue.completions}.
     */
    public void testIsQueuedIsFalseWhilePendingAcquireAndTrueOnceADenialMovesItToWaiting() {
        List<ActionListener<Releasable>> ownerReplies = new ArrayList<>();
        stubAcquire(ownerReplies::add);

        Outcome o = request();
        assertEquals(1, ownerReplies.size());
        assertEquals("the request is retained as PENDING_ACQUIRE", 1, queueService.retainedDepth(GROUP));
        assertEquals(0, queueService.waitingDepth(GROUP));
        assertFalse("a PENDING_ACQUIRE request is not queued", service.isQueued(GROUP, o.task.getId()));

        ownerReplies.get(0).onFailure(deniedMarker());
        assertEquals("the request must stay parked, not completed", 0, o.admitted.get() + o.failed.get());
        assertEquals(1, queueService.waitingDepth(GROUP));
        assertTrue("a denial moves it to WAITING, so it is queued", service.isQueued(GROUP, o.task.getId()));
        assertEquals("no wait has ended yet", 0, state().getQueueCompletions());
        assertEquals("so no wait is recorded yet", 0, state().getQueueWaitTimeMillis());
        assertEquals("nothing was rejected", 0, state().getTotalThrottled());

        assertTrue(queueService.admitWithPermit(BUCKET, () -> {}).isPresent());
        assertEquals(1, o.admitted.get());
        assertTrue(o.task.isThrottleCounted());
        assertFalse("an admitted request is no longer queued", service.isQueued(GROUP, o.task.getId()));
        assertEquals("the wait ends exactly once", 1, state().getQueueCompletions());
        assertEquals(0, queueService.waitingDepth(GROUP));
    }

    /**
     * When the shared tier cannot answer, or fails unexpectedly, the request parks as WAITING (taking the bucket's waiting
     * room) instead of getting a 429. It is never admitted untracked. No owner registered this coordinator, so the waiter
     * reconcile registers its bucket, and the grant that follows admits it.
     */
    public void testUnavailableSharedTierParksUntilTheBackstopRegistersIt() {
        for (Exception refusal : List.of(unavailableMarker(), new IllegalStateException("boom"))) {
            stubAcquire(listener -> listener.onFailure(refusal));

            Outcome o = request();
            assertEquals("neither admitted nor rejected after " + refusal, 0, o.admitted.get() + o.failed.get());
            assertEquals("it parks as WAITING", 1, queueService.waitingDepth(GROUP));
            assertFalse("not admitted, so not counted against a throttle", o.task.isThrottleCounted());
            assertEquals(0, state().getTotalThrottled());
            assertEquals(0, state().getQueueRejections());

            Mockito.clearInvocations(shared);
            shared.reconcileWaitingBuckets();
            Mockito.verify(shared).reconcileRetainedWaiters(BUCKET);

            assertTrue(queueService.admitWithPermit(BUCKET, () -> {}).isPresent());
            assertEquals(1, o.admitted.get());
            assertTrue(o.task.isThrottleCounted());
            assertEquals(0, queueService.waitingDepth(GROUP));
        }
        assertEquals("each admission ends its wait once", 2, state().getQueueCompletions());
    }

    /**
     * An unavailable outcome that finds the bucket's waiting budget full gets the unavailable 429, worded to say the
     * queue is full, and counts a queue rejection. The request already waiting there is left alone.
     */
    public void testUnavailableSharedTierWithAFullBucketRejectsWithTheUnavailable429() {
        stubAcquire(listener -> listener.onFailure(unavailableMarker()));
        Outcome waiting = request(); // queue.size_per_bucket is 1
        assertEquals(1, queueService.waitingDepth(GROUP));

        Outcome rejected = request();
        assertEquals(1, rejected.failed.get());
        assertTrue(rejected.failure.get() instanceof OpenSearchRejectedExecutionException);
        assertEquals(QUEUE_FULL_UNAVAILABLE, rejected.failure.get().getMessage());
        assertEquals(1, state().getQueueRejections());
        assertEquals(1, state().getTotalThrottled());
        assertEquals("the refusal never waited, so no wait has ended", 0, state().getQueueCompletions());
        assertEquals("the request already waiting is untouched", 0, waiting.admitted.get() + waiting.failed.get());
        assertEquals(1, queueService.waitingDepth(GROUP));
        assertEquals(1, queueService.retainedDepth(GROUP));
    }

    /**
     * With node_limit set too, a request the node tier denied and the shared tier could not answer parks in its bucket,
     * and the node permit a completing request hands to that bucket admits it.
     */
    public void testUnavailableSharedTierParksAndAFreedNodePermitAdmitsIt() {
        stubNodeAndSharedGroup(1);
        Outcome running = request();
        assertNotNull("the first request takes the only node permit", running.permit.get());
        stubAcquire(listener -> listener.onFailure(unavailableMarker()));

        Outcome parked = request();
        assertEquals(0, parked.admitted.get() + parked.failed.get());
        assertEquals(1, queueService.waitingDepth(GROUP));

        running.permit.get().close();
        assertEquals("the freed node permit admits the parked request", 1, parked.admitted.get());
        assertTrue(parked.task.isThrottleCounted());
        assertEquals(0, state().getTotalThrottled());
        parked.permit.get().close();
    }

    /**
     * A node permit can admit a pending request of its bucket. A new arrival gives a free node permit to it first, and
     * a completing request hands its node permit to it. The acquire's late outcome then finds it gone, and a late
     * grant's shared permit is returned.
     */
    public void testNodePermitsAdmitARequestStillWaitingForItsSharedAcquire() {
        stubNodeAndSharedGroup(1);
        Outcome running = request();
        assertNotNull("the first request takes the only node permit", running.permit.get());
        List<ActionListener<Releasable>> ownerReplies = new ArrayList<>();
        stubAcquire(ownerReplies::add);
        Outcome first = request();
        assertEquals("it waits for its shared acquire's outcome", 1, queueService.retainedDepth(GROUP));
        assertEquals(0, queueService.waitingDepth(GROUP));

        // A node_limit increase adds a node permit, which the next arrival gives to the request retained before it.
        stubNodeAndSharedGroup(2);
        Outcome arrival = request();
        assertEquals("the free node permit admits the queued request", 1, first.admitted.get());
        assertTrue(first.task.isThrottleCounted());
        assertEquals("the arrival waits for its own shared acquire's outcome", 0, arrival.admitted.get() + arrival.failed.get());

        running.permit.get().close();
        assertEquals("the completing request hands its node permit to the arrival", 1, arrival.admitted.get());
        assertTrue(arrival.task.isThrottleCounted());
        assertEquals(0, queueService.retainedDepth(GROUP));

        AtomicInteger sharedPermitCloses = new AtomicInteger();
        ownerReplies.get(0).onResponse(sharedPermitCloses::incrementAndGet);
        assertEquals("the late grant's unused shared permit is returned", 1, sharedPermitCloses.get());
        ownerReplies.get(1).onFailure(deniedMarker());
        assertEquals("a late outcome completes neither request again", 1, first.admitted.get() + first.failed.get());
        assertEquals(1, arrival.admitted.get() + arrival.failed.get());
        assertEquals(0, queueService.retainedDepth(GROUP));
        assertEquals(0, state().getTotalThrottled());
        assertEquals("neither request waited", 0, state().getQueueCompletions());
        first.permit.get().close();
        arrival.permit.get().close();
    }

    /**
     * A search-pool rejection of the acquire hand-off (any granted permit already released) is passed through as the
     * pool's own 429. It is not a shared-limit denial, so it must not park the request as WAITING or count a throttle.
     */
    public void testSearchPoolRejectionIsPassedThroughAndNeverParks() {
        OpenSearchRejectedExecutionException poolRejection = new OpenSearchRejectedExecutionException("search pool full");
        stubAcquire(listener -> listener.onFailure(poolRejection));

        Outcome o = request();
        assertSame("the pool's rejection reaches the client unchanged", poolRejection, o.failure.get());
        assertEquals(0, queueService.retainedDepth(GROUP));
        assertEquals(0, state().getQueueRejections());
        assertEquals("not a throttle breach", 0, state().getTotalThrottled());
    }

    /** An early pushed grant followed by the original denial response completes the request exactly once. */
    public void testPushedGrantBeforeRegisteredDenialResponseMakesDenialNoOp() {
        stubAcquire(listener -> {
            assertTrue(queueService.admitWithPermit(BUCKET, () -> {}).isPresent());
            listener.onFailure(deniedMarker());
        });

        Outcome outcome = request();
        assertEquals(1, outcome.admitted.get());
        assertEquals(0, outcome.failed.get());
        assertEquals(0, queueService.retainedDepth(GROUP));
        assertEquals("the request never waited", 0, state().getQueueCompletions());
        assertEquals(0, state().getTotalThrottled());
    }

    /**
     * Only a refusal's move to waiting takes the bucket's one waiting slot, and a pending request takes none. Pending
     * requests are retained beyond {@code queue.size_per_bucket} and count nowhere in {@code queue.current}.
     */
    public void testSecondRegisteredDenialIsRejectedWhenWaitingQueueIsFull() {
        List<ActionListener<Releasable>> ownerReplies = new ArrayList<>();
        stubAcquire(ownerReplies::add);

        Outcome first = request();
        Outcome second = request();
        assertEquals(0, queueService.waitingDepth(GROUP));
        assertEquals(2, queueService.retainedDepth(GROUP));
        assertEquals(
            "the stats report WAITING depth only",
            0L,
            service.nodeStats(Set.of(GROUP), null).getStats().get(GROUP).getQueueCurrent()
        );
        assertEquals("PENDING_ACQUIRE is not a wait", 0, state().getQueueCompletions());

        ownerReplies.get(0).onFailure(deniedMarker());
        ownerReplies.get(1).onFailure(deniedMarker());

        assertEquals(0, first.admitted.get() + first.failed.get());
        assertEquals(1, second.failed.get());
        assertTrue(second.failure.get() instanceof OpenSearchRejectedExecutionException);
        assertEquals(QUEUE_FULL_DENIAL, second.failure.get().getMessage());
        assertEquals("only the denial that moved to WAITING is waiting", 1, queueService.waitingDepth(GROUP));
        assertEquals(1, queueService.retainedDepth(GROUP));
        assertEquals(1, state().getQueueRejections());
        assertEquals(1, state().getTotalThrottled());
        assertEquals("and its wait has not ended, while the bucket-full one never waited", 0, state().getQueueCompletions());
    }

    /**
     * With the group's ceiling on retained requests full, a request is not retained, but the owner is still asked. A grant
     * admits it, since a full queue must never reject a request whose bucket has shared capacity. A denial, and an
     * unavailable shared tier, get the queue-full wording of their 429 and count a queue rejection, since the request would
     * have waited had it fit.
     */
    public void testFullRetainedCeilingStillAsksTheOwnerWithoutQueueing() {
        fillRetainedCeilingWithOtherBuckets();
        Releasable permit = () -> {};
        stubAcquire(listener -> listener.onResponse(permit));
        Outcome granted = request();
        assertSame("a full queue must not reject a request the owner admits", permit, granted.permit.get());
        assertTrue(granted.task.isThrottleCounted());
        assertEquals(0, state().getQueueRejections());

        stubAcquire(listener -> listener.onFailure(deniedMarker()));
        Outcome denied = request();
        assertEquals(1, denied.failed.get());
        assertEquals(QUEUE_FULL_DENIAL, denied.failure.get().getMessage());
        assertEquals(1, state().getQueueRejections());

        stubAcquire(listener -> listener.onFailure(unavailableMarker()));
        Outcome unavailable = request();
        assertEquals(1, unavailable.failed.get());
        assertEquals(QUEUE_FULL_UNAVAILABLE, unavailable.failure.get().getMessage());
        assertEquals(2, state().getQueueRejections());
        assertEquals(2, state().getTotalThrottled());
        verifyNoQueueingAcquire();
    }

    /**
     * While a node that can own a shared bucket predates queueing, that owner could never push a grant to a parked
     * request. So a shared-tier denial gets the 429 it would get without a queue. It never asks to queue, parks nothing,
     * and is no queue rejection.
     */
    public void testSharedDenialInAMixedVersionClusterRejectsWithoutQueueing() {
        doReturn(false).when(shared).ownersSupportQueueing();
        stubAcquire(listener -> listener.onFailure(deniedMarker()));

        Outcome o = request();
        assertEquals(0, o.admitted.get());
        assertEquals(1, o.failed.get());
        assertEquals(
            "Request throttled: workload group [" + GROUP + "-name] reached its shared limit of 1 concurrent requests.",
            o.failure.get().getMessage()
        );
        assertEquals("nothing parks", 0, queueService.retainedDepth(GROUP));
        assertEquals("queueing is unavailable, so this is no queue rejection", 0, state().getQueueRejections());
        assertEquals(0, state().getQueueCompletions());
        assertEquals(1, state().getTotalThrottled());
        verifyNoQueueingAcquire();
    }

    private void fillRetainedCeilingWithOtherBuckets() {
        for (int i = 0; i < WorkloadGroupQueueSettings.MAX_GROUP_QUEUE_DEPTH; i++) {
            assertNotNull(
                queueService.tryRegisterPendingAcquire(
                    GROUP,
                    GROUP + ":username:noisy-" + (i % 10),
                    newTask(),
                    ActionListener.wrap(p -> {}, e -> {})
                )
            );
        }
    }

    /**
     * With no eligible owner, no node counts shared_limit, so it is treated as unset. A shared-only group then has no tier
     * that applies, and the service loop's sweep runs its WAITING requests untracked, as a new arrival would run, instead
     * of rejecting them. The release log says why.
     */
    public void testNoEligibleOwnerAdmitsASharedOnlyGroupsWaitingRequestsUntracked() throws Exception {
        stubAcquire(listener -> listener.onFailure(deniedMarker()));
        Outcome waiting = request();
        assertEquals(1, queueService.waitingDepth(GROUP));
        assertEquals(0, state().getQueueCompletions());

        doReturn(false).when(shared).hasEligibleOwner();
        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(WorkloadGroupNodeThrottleService.class))) {
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation(
                    "the release names the missing owner",
                    WorkloadGroupNodeThrottleService.class.getName(),
                    Level.WARN,
                    "Released 1 queued request(s) for workload group [" + GROUP + "]: no node can own its shared_limit bucket."
                )
            );
            service.doRun();
            appender.assertAllExpectationsMatched();
        }

        assertEquals(1, waiting.admitted.get());
        assertEquals(0, waiting.failed.get());
        assertFalse("an untracked admission carries no throttle charge", waiting.task.isThrottleCounted());
        assertEquals(0, queueService.retainedDepth(GROUP));
        assertEquals(0, state().getTotalThrottled());
        assertEquals("the untracked release ends its wait once", 1, state().getQueueCompletions());
    }

    /**
     * With no eligible owner and node_limit set, node_limit alone decides. The WAITING requests are not rejected. They stay
     * parked while the node permit is held, and the service loop's sweep admits them on node permits that are free.
     */
    public void testNoEligibleOwnerLeavesWaitingRequestsToTheNodeTier() {
        stubNodeAndSharedGroup(1);
        Outcome running = request();
        assertNotNull("the first request takes the only node permit", running.permit.get());
        stubAcquire(listener -> listener.onFailure(deniedMarker()));
        Outcome first = request();
        Outcome second = request();
        assertEquals(2, queueService.waitingDepth(GROUP));

        doReturn(false).when(shared).hasEligibleOwner();
        service.doRun();
        assertEquals("the node permit is held, so both stay parked", 2, queueService.waitingDepth(GROUP));
        assertEquals(0, first.admitted.get() + first.failed.get() + second.admitted.get() + second.failed.get());

        // A node_limit increase adds node permits that no completing request hands to the queue.
        stubNodeAndSharedGroup(3);
        service.doRun();

        assertEquals(1, first.admitted.get());
        assertEquals(1, second.admitted.get());
        assertTrue("each runs on a node permit", first.task.isThrottleCounted() && second.task.isThrottleCounted());
        assertEquals(0, queueService.retainedDepth(GROUP));
        assertEquals(0, state().getTotalThrottled());
        assertEquals("each node-tier admission ends one wait", 2, state().getQueueCompletions());
        running.permit.get().close();
        first.permit.get().close();
        second.permit.get().close();
    }

    /**
     * With no eligible owner when the request arrives, shared_limit counts as unset, so node_limit alone decides. A request
     * the node tier denies parks at the node tier without asking any owner, and the freed node permit admits it.
     */
    public void testNoEligibleOwnerParksANewArrivalAtTheNodeTier() {
        stubNodeAndSharedGroup(1);
        doReturn(false).when(shared).hasEligibleOwner();
        Outcome running = request();
        assertNotNull("the first request takes the only node permit", running.permit.get());

        Outcome waiting = request();
        assertEquals("parked, not rejected", 0, waiting.admitted.get() + waiting.failed.get());
        assertEquals("parked at the node tier", 1, queueService.waitingDepth(GROUP));
        assertEquals("its wait has not ended yet", 0, state().getQueueCompletions());
        Mockito.verify(shared, Mockito.never()).acquireAsync(anyString(), anyInt(), anyLong(), anyBoolean(), anyBoolean(), any());

        running.permit.get().close();
        assertEquals("the freed node permit admits it", 1, waiting.admitted.get());
        assertTrue(waiting.task.isThrottleCounted());
        assertEquals(0, state().getTotalThrottled());
        assertEquals("the admission ends its wait once", 1, state().getQueueCompletions());
        waiting.permit.get().close();
    }
}
