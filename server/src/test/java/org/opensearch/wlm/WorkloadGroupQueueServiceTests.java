/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.action.search.SearchTask;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.OpenSearchExecutors;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.wlm.stats.WorkloadGroupState;

import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.mockito.Mockito;

import static org.mockito.Mockito.when;

public class WorkloadGroupQueueServiceTests extends OpenSearchTestCase {

    private ThreadPool threadPool;
    private WorkloadGroupsStateAccessor stateAccessor;
    private WorkloadGroupQueueService service;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        threadPool = new TestThreadPool(getTestName());
        stateAccessor = new WorkloadGroupsStateAccessor();
        stateAccessor.addNewWorkloadGroup("g1");
        service = new WorkloadGroupQueueService(threadPool, stateAccessor);
    }

    @Override
    public void tearDown() throws Exception {
        threadPool.shutdown();
        super.tearDown();
    }

    private static final AtomicLong TASK_IDS = new AtomicLong();

    private static SearchTask task() {
        return new SearchTask(TASK_IDS.incrementAndGet(), "", "", () -> "", null, null);
    }

    // Retains task in g1's whole-group bucket as PENDING_ACQUIRE, as the shared tier does before it sends the acquire.
    private static WorkloadGroupQueue.QueuedRequest registerPending(
        WorkloadGroupQueueService svc,
        SearchTask task,
        ActionListener<Releasable> listener
    ) {
        return svc.tryRegisterPendingAcquire("g1", "g1:group", task, listener);
    }

    public void testTryEnqueueBehindWaitingJoinsOnlyABucketWithWaitingRequests() throws Exception {
        assertEquals("no queue for the group yet", WorkloadGroupQueue.JoinResult.NO_WAITERS, joinBehind("g1:group", 5));
        assertNotNull(registerPending(service, task(), ActionListener.wrap(r -> {}, e -> {})));
        assertEquals(
            "a bucket with only a pending request has no waiting request to join",
            WorkloadGroupQueue.JoinResult.NO_WAITERS,
            joinBehind("g1:group", 5)
        );
        assertEquals("nor a bucket the group's queue lacks", WorkloadGroupQueue.JoinResult.NO_WAITERS, joinBehind("g1:username:absent", 5));
        assertTrue(service.tryEnqueue("g1", "g1:group", task(), 5, ActionListener.wrap(r -> {}, e -> fail(e.toString()))));

        final SearchTask joining = task();
        final AtomicReference<Exception> failure = new AtomicReference<>();
        final CountDownLatch failed = new CountDownLatch(1);
        assertEquals(
            WorkloadGroupQueue.JoinResult.JOINED,
            service.tryEnqueueBehindWaiting("g1", "g1:group", joining, 2, ActionListener.wrap(r -> fail("must not be admitted"), e -> {
                failure.set(e);
                failed.countDown();
            }))
        );
        assertEquals("the joined request waits at once", 2, service.waitingCount("g1:group"));
        assertTrue(service.isWaiting("g1", joining.getId()));
        assertEquals("a full bucket refuses it", WorkloadGroupQueue.JoinResult.BUCKET_FULL, joinBehind("g1:group", 2));
        assertEquals("the refused request takes no slot", 3, service.retainedDepth("g1"));
        assertEquals("a size of 0 turns queueing off", WorkloadGroupQueue.JoinResult.NO_WAITERS, joinBehind("g1:group", 0));
        // Requests of another bucket take the rest of the group's ceiling, so the bucket's room no longer helps.
        for (int retained = 3; retained < WorkloadGroupQueueSettings.MAX_GROUP_QUEUE_DEPTH; retained++) {
            assertNotNull(service.tryRegisterPendingAcquire("g1", "g1:other", task(), ActionListener.wrap(r -> {}, e -> {})));
        }
        assertEquals("a full group refuses it", WorkloadGroupQueue.JoinResult.GROUP_FULL, joinBehind("g1:group", 5));
        assertEquals(WorkloadGroupQueueSettings.MAX_GROUP_QUEUE_DEPTH, service.retainedDepth("g1"));
        assertEquals(
            "neither refusal counts a rejection, since the caller does",
            0,
            stateAccessor.getWorkloadGroupState("g1").getQueueRejections()
        );
        assertEquals(2, service.waitingCount("g1:group"));

        // Its cancellation was registered, so cancelling the task evicts and fails it.
        joining.cancel("client gone");
        assertTrue(failed.await(10, TimeUnit.SECONDS));
        assertTrue(failure.get() instanceof TaskCancelledException);
        assertEquals(1, service.waitingCount("g1:group"));
        assertFalse(service.isWaiting("g1", joining.getId()));
    }

    // A request of group g1 that tries to join the waiting requests of bucketKey, whose outcome the test never reads.
    private WorkloadGroupQueue.JoinResult joinBehind(String bucketKey, int sizePerBucket) {
        return service.tryEnqueueBehindWaiting("g1", bucketKey, task(), sizePerBucket, ActionListener.wrap(r -> {}, e -> {}));
    }

    // The waiting count sizes the shared tier's ticket window, so it follows every way a request of the bucket starts and
    // stops waiting. A pending request counts only once a refusal moves it to waiting, and leaving without waiting changes
    // nothing.
    public void testWaitingCountTracksEveryTransitionAndExit() {
        final String bucket = "g1:group";
        final ActionListener<Releasable> ignored = ActionListener.wrap(permit -> {}, e -> {});
        assertEquals(0, service.waitingCount(bucket));
        assertTrue(service.tryEnqueue("g1", bucket, task(), 10, ignored));
        assertEquals("enqueued", 1, service.waitingCount(bucket));
        assertEquals(WorkloadGroupQueue.JoinResult.JOINED, service.tryEnqueueBehindWaiting("g1", bucket, task(), 10, ignored));
        assertEquals("joined behind", 2, service.waitingCount(bucket));
        final WorkloadGroupQueue.QueuedRequest refused = registerPending(service, task(), ignored);
        assertEquals("a pending request is not waiting", 2, service.waitingCount(bucket));
        assertEquals(WorkloadGroupQueue.WaitingTransition.WAITING, service.transitionPendingAcquireToWaiting(refused, 10));
        assertEquals("until a refusal moves it to waiting", 3, service.waitingCount(bucket));
        final SearchTask cancelled = task();
        assertTrue(service.tryEnqueue("g1", bucket, cancelled, 10, ignored));
        final WorkloadGroupQueue.QueuedRequest granted = registerPending(service, task(), ignored);
        final WorkloadGroupQueue.QueuedRequest claimed = registerPending(service, task(), ignored);
        assertEquals(4, service.waitingCount(bucket));
        assertEquals("another bucket's count is its own", 0, service.waitingCount("g1:username:alice"));
        // Only buckets with a waiting request are listed, so one with only a pending request is left to that request's acquire.
        final WorkloadGroupQueue.QueuedRequest pendingElsewhere = service.tryRegisterPendingAcquire(
            "g1",
            "g1:username:bob",
            task(),
            ignored
        );
        assertEquals(Set.of(bucket), service.bucketKeysWithWaiting());
        assertTrue(service.admitPendingAcquire(pendingElsewhere, () -> {}));

        // Each exit of a waiting request stops one wait, oldest first.
        assertTrue("a ticket's grant", service.admitWithPermit(bucket, () -> {}).isPresent());
        assertEquals(3, service.waitingCount(bucket));
        assertTrue("a node hand-off", service.handoffNodePermit("g1", bucket, () -> {}));
        assertEquals(2, service.waitingCount(bucket));
        assertTrue("a node drain", service.drainNode("g1", bucket, () -> () -> {}));
        assertEquals(1, service.waitingCount(bucket));
        cancelled.cancel("client gone");
        assertEquals("a cancellation", 0, service.waitingCount(bucket));

        // Requests that leave while pending never waited.
        assertTrue(service.admitPendingAcquire(granted, () -> {}));
        assertTrue(service.claimPendingAcquire(claimed));
        assertEquals(0, service.waitingCount(bucket));

        // A release of the group's queue stops every wait.
        assertTrue(service.tryEnqueue("g1", bucket, task(), 10, ignored));
        assertEquals(WorkloadGroupQueue.JoinResult.JOINED, service.tryEnqueueBehindWaiting("g1", bucket, task(), 10, ignored));
        assertEquals(2, service.waitingCount(bucket));
        assertEquals(2, service.releaseAllUntracked("g1"));
        assertEquals("a release", 0, service.waitingCount(bucket));
        assertEquals("and an emptied bucket is no longer listed", Set.of(), service.bucketKeysWithWaiting());
    }

    public void testTryEnqueueRejectsWhenDisabled() {
        boolean parked = service.tryEnqueue("g1", "g1:group", task(), 0, ActionListener.wrap(r -> {}, e -> {}));
        assertFalse(parked);
        assertEquals(0, service.waitingDepth("g1"));
    }

    public void testTryEnqueueCapacityIsPerBucket() {
        // The size_per_bucket cap is threaded through tryEnqueue per bucket, not as one budget for the whole group:
        // saturating alice's bucket must not deny bob.
        assertTrue(service.tryEnqueue("g1", "g1:username:alice", task(), 1, ActionListener.wrap(r -> {}, e -> {})));
        assertFalse(service.tryEnqueue("g1", "g1:username:alice", task(), 1, ActionListener.wrap(r -> {}, e -> {})));
        assertTrue(service.tryEnqueue("g1", "g1:username:bob", task(), 1, ActionListener.wrap(r -> {}, e -> {})));
        assertEquals(2, service.waitingDepth("g1"));
        assertEquals("a full bucket counts a queue rejection", 1, stateAccessor.getWorkloadGroupState("g1").getQueueRejections());
    }

    public void testHandoffNodePermitAdmitsWaitingRequest() throws Exception {
        AtomicReference<Releasable> admittedPermit = new AtomicReference<>();
        assertTrue(
            service.tryEnqueue(
                "g1",
                "g1:group",
                task(),
                5,
                ActionListener.wrap(admittedPermit::set, e -> fail("handoff must admit, not fail: " + e))
            )
        );

        Releasable stillHeldPermit = () -> {};
        assertTrue(service.handoffNodePermit("g1", "g1:group", stillHeldPermit));

        assertBusy(() -> assertSame(stillHeldPermit, admittedPermit.get()));
        assertEquals(0, service.waitingDepth("g1"));
    }

    public void testHandoffNodePermitReturnsFalseWithoutDemand() {
        assertFalse(service.handoffNodePermit("g1", "g1:group", () -> {}));
    }

    public void testDrainNodeAdmitsAtMostOnePerFreedPermit() throws Exception {
        AtomicReference<Releasable> admittedPermit = new AtomicReference<>();
        AtomicInteger admitted = new AtomicInteger();
        for (int i = 0; i < 3; i++) {
            assertTrue(service.tryEnqueue("g1", "g1:group", task(), 5, ActionListener.wrap(p -> {
                admittedPermit.set(p);
                admitted.incrementAndGet();
            }, e -> {})));
        }
        assertEquals(3, service.waitingDepth("g1"));

        // A single freed node permit admits exactly one waiter.
        Releasable permit = () -> {};
        service.drainNode("g1", "g1:group", () -> permit);
        assertBusy(() -> assertEquals(1, admitted.get()));
        assertSame(permit, admittedPermit.get());
        assertEquals(2, service.waitingDepth("g1")); // two still parked
    }

    public void testHasRetainedIsPerBucket() {
        assertFalse(service.hasRetained("g1", "g1:username:alice"));
        assertTrue(service.tryEnqueue("g1", "g1:username:alice", task(), 1, ActionListener.wrap(p -> {}, e -> {})));
        assertNotNull(service.tryRegisterPendingAcquire("g1", "g1:username:carol", task(), ActionListener.wrap(p -> {}, e -> {})));

        assertTrue(service.hasRetained("g1", "g1:username:alice"));
        assertTrue("a PENDING_ACQUIRE request counts, since a node permit can admit it", service.hasRetained("g1", "g1:username:carol"));
        assertFalse("another bucket of the same group", service.hasRetained("g1", "g1:username:bob"));
        assertFalse("another group", service.hasRetained("g2", "g2:group:group"));

        assertTrue(service.drainNode("g1", "g1:username:alice", () -> () -> {}));
        assertFalse("an emptied bucket is pruned at once", service.hasRetained("g1", "g1:username:alice"));
    }

    // A direct grant admits its exact entry, which is still pending, inline as the shared path without a queue does, while
    // the older waiting request at the bucket's head stays queued. A ticket's grant admits the bucket's oldest request and
    // names its task, which answers the owner's check of that permit while the search runs. With nothing to admit there is
    // no task to name.
    public void testGrantsAdmitTheirEntryAndATicketsGrantNamesItsTask() throws Exception {
        assertEquals("no queue for the group yet", OptionalLong.empty(), service.admitWithPermit("g1:group", () -> {}));
        SearchTask older = task();
        AtomicReference<Releasable> olderPermit = new AtomicReference<>();
        assertTrue(service.tryEnqueue("g1", "g1:group", older, 5, ActionListener.wrap(olderPermit::set, e -> fail(e.getMessage()))));
        AtomicReference<Thread> pendingCompletedOn = new AtomicReference<>();
        WorkloadGroupQueue.QueuedRequest pending = registerPending(
            service,
            task(),
            ActionListener.wrap(p -> pendingCompletedOn.set(Thread.currentThread()), e -> fail(e.getMessage()))
        );

        assertTrue(service.admitPendingAcquire(pending, () -> {}));
        assertSame("completed inline", Thread.currentThread(), pendingCompletedOn.get());
        assertEquals("the older waiting request stays queued", 1, service.waitingDepth("g1"));
        assertNull(olderPermit.get());

        SearchTask newer = task();
        AtomicInteger newerAdmitted = new AtomicInteger();
        assertNotNull(
            registerPending(service, newer, ActionListener.wrap(p -> newerAdmitted.incrementAndGet(), e -> fail(e.getMessage())))
        );
        Releasable ticketPermit = () -> {};
        assertEquals("the oldest request is admitted", OptionalLong.of(older.getId()), service.admitWithPermit("g1:group", ticketPermit));
        assertEquals("a PENDING_ACQUIRE request too", OptionalLong.of(newer.getId()), service.admitWithPermit("g1:group", () -> {}));
        assertEquals("an emptied bucket admits nothing", OptionalLong.empty(), service.admitWithPermit("g1:group", () -> {}));
        assertBusy(() -> {
            assertSame("the admitted request holds the ticket's permit", ticketPermit, olderPermit.get());
            assertEquals(1, newerAdmitted.get());
        });
        assertEquals(0, service.retainedDepth("g1"));
    }

    public void testStaleAcquireOutcomeCannotClaimALaterRequest() throws Exception {
        // GENERIC runs inline, so a completion the claimed entry must not get would show at once.
        WorkloadGroupQueueService svc = serviceOnMockedPool(Mockito.mock(ThreadPool.class));
        WorkloadGroupState state = stateAccessor.getWorkloadGroupState("g1");
        AtomicInteger firstFailed = new AtomicInteger();
        AtomicInteger secondAdmitted = new AtomicInteger();
        AtomicInteger secondFailed = new AtomicInteger();
        SearchTask firstTask = task();
        WorkloadGroupQueue.QueuedRequest first = registerPending(
            svc,
            firstTask,
            ActionListener.wrap(p -> {}, e -> firstFailed.incrementAndGet())
        );
        assertNotNull(first);
        assertTrue("the first outcome claims its exact entry", svc.claimPendingAcquire(first));
        assertEquals("a claim hands the listener back without completing it", 0, firstFailed.get());
        assertEquals(0, svc.retainedDepth("g1"));
        assertEquals("a request refused outright never waited, so it ends no wait", 0, state.getQueueCompletions());
        assertEquals(0, state.getQueueWaitTimeMillis());
        firstTask.cancel("client gone after the claim");
        assertEquals("a claimed entry is not failed by a later cancellation", 0, firstFailed.get());

        WorkloadGroupQueue.QueuedRequest replacement = registerPending(
            svc,
            task(),
            ActionListener.wrap(p -> secondAdmitted.incrementAndGet(), e -> secondFailed.incrementAndGet())
        );
        assertNotNull(replacement);
        assertFalse("a stale outcome for the old entry must not touch the later one", svc.claimPendingAcquire(first));
        assertEquals(1, svc.retainedDepth("g1"));
        assertTrue(svc.admitPendingAcquire(replacement, () -> {}));
        assertEquals(1, secondAdmitted.get());
        assertEquals(0, secondFailed.get());
    }

    // A queue service on a mocked pool whose clock the test stubs. Listener completion runs inline on the direct GENERIC
    // executor.
    private WorkloadGroupQueueService serviceOnMockedPool(ThreadPool pool) {
        return serviceOnMockedPool(pool, stateAccessor);
    }

    private static WorkloadGroupQueueService serviceOnMockedPool(ThreadPool pool, WorkloadGroupsStateAccessor accessor) {
        when(pool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        when(pool.executor(ThreadPool.Names.GENERIC)).thenReturn(OpenSearchExecutors.newDirectExecutorService());
        return new WorkloadGroupQueueService(pool, accessor);
    }

    // As serviceOnMockedPool, with the precise clock reading nowNanos, so a test advances time explicitly.
    private WorkloadGroupQueueService serviceWithControlledClock(AtomicLong nowNanos) {
        ThreadPool pool = Mockito.mock(ThreadPool.class);
        WorkloadGroupQueueService svc = serviceOnMockedPool(pool);
        when(pool.preciseRelativeTimeInNanos()).thenAnswer(invocation -> nowNanos.get());
        return svc;
    }

    private static long millisToNanos(long millis) {
        return TimeUnit.MILLISECONDS.toNanos(millis);
    }

    public void testEveryAdmissionPathRecordsTheWaitOnce() {
        AtomicLong nowNanos = new AtomicLong();
        WorkloadGroupQueueService svc = serviceWithControlledClock(nowNanos);
        WorkloadGroupState state = stateAccessor.getWorkloadGroupState("g1");
        AtomicInteger admitted = new AtomicInteger();
        // One waiting request per bucket, all parked at t=0, each admitted by a different path.
        for (String bucketKey : new String[] { "g1:ticket", "g1:handoff", "g1:drain", "g1:policy" }) {
            assertTrue(
                svc.tryEnqueue("g1", bucketKey, task(), 1, ActionListener.wrap(p -> admitted.incrementAndGet(), e -> fail(e.toString())))
            );
        }
        assertEquals(4, svc.waitingDepth("g1"));
        assertEquals("no wait has ended yet", 0, state.getQueueCompletions());

        // Waits of 1, 2, 4 and 8 ms, and of 5 ms for a request that joins the last bucket at 3 ms, since a joiner waits from
        // when it joins. The sum shows which waits were recorded, and that none was recorded twice.
        nowNanos.set(millisToNanos(1));
        assertTrue(svc.admitWithPermit("g1:ticket", () -> {}).isPresent());
        nowNanos.set(millisToNanos(2));
        assertTrue(svc.handoffNodePermit("g1", "g1:handoff", () -> {}));
        nowNanos.set(millisToNanos(3));
        assertEquals(
            WorkloadGroupQueue.JoinResult.JOINED,
            svc.tryEnqueueBehindWaiting(
                "g1",
                "g1:policy",
                task(),
                5,
                ActionListener.wrap(p -> admitted.incrementAndGet(), e -> fail(e.toString()))
            )
        );
        nowNanos.set(millisToNanos(4));
        assertTrue(svc.drainNode("g1", "g1:drain", () -> () -> {}));
        nowNanos.set(millisToNanos(8));
        assertEquals("the policy-change release admits the last waiters", 2, svc.releaseAllUntracked("g1"));

        assertEquals(5, admitted.get());
        assertEquals(0, svc.waitingDepth("g1"));
        assertEquals("every admission ends one wait", 5, state.getQueueCompletions());
        assertEquals("every admission records its wait exactly once", 1 + 2 + 4 + 8 + 5, state.getQueueWaitTimeMillis());
    }

    // Sub-millisecond waits, the common case for a freed node permit handed straight to a parked request, add up instead of
    // each being cut down to 0 ms.
    public void testSubMillisecondWaitsAddUp() {
        AtomicLong nowNanos = new AtomicLong();
        WorkloadGroupQueueService svc = serviceWithControlledClock(nowNanos);
        WorkloadGroupState state = stateAccessor.getWorkloadGroupState("g1");
        for (int i = 0; i < 4; i++) {
            nowNanos.set(0);
            assertTrue(svc.tryEnqueue("g1", "g1:group", task(), 1, ActionListener.wrap(p -> {}, e -> fail(e.toString()))));
            nowNanos.set(TimeUnit.MICROSECONDS.toNanos(500));
            assertTrue(svc.handoffNodePermit("g1", "g1:group", () -> {}));
        }
        assertEquals(4, state.getQueueCompletions());
        assertEquals("four 0.5 ms waits sum to 2 ms", 2, state.getQueueWaitTimeMillis());
    }

    public void testCancellingAWaiterRecordsItsWait() {
        AtomicLong nowNanos = new AtomicLong();
        WorkloadGroupQueueService svc = serviceWithControlledClock(nowNanos);
        WorkloadGroupState state = stateAccessor.getWorkloadGroupState("g1");
        SearchTask t = task();
        AtomicInteger admitted = new AtomicInteger();
        AtomicReference<Exception> failure = new AtomicReference<>();
        assertTrue(svc.tryEnqueue("g1", "g1:group", t, 1, ActionListener.wrap(p -> admitted.incrementAndGet(), failure::set)));
        assertEquals(1, svc.waitingDepth("g1"));
        assertEquals(0, state.getQueueCompletions());

        nowNanos.set(millisToNanos(7));
        t.cancel("client disconnected");

        assertEquals(0, admitted.get());
        assertTrue(String.valueOf(failure.get()), failure.get() instanceof TaskCancelledException);
        assertEquals("the cancellation callback removes it at once", 0, svc.waitingDepth("g1"));
        assertEquals("the cancellation ends the wait once", 1, state.getQueueCompletions());
        assertEquals("the evicted wait is added to the sum", 7, state.getQueueWaitTimeMillis());
    }

    public void testCancellationRecordsAWaitForAWaitingRequestButNothingForAPendingAcquire() {
        AtomicLong nowNanos = new AtomicLong();
        WorkloadGroupQueueService svc = serviceWithControlledClock(nowNanos);
        WorkloadGroupState state = stateAccessor.getWorkloadGroupState("g1");
        SearchTask pendingTask = task();
        SearchTask waitingTask = task();
        AtomicInteger pendingFailures = new AtomicInteger();
        AtomicInteger waitingFailures = new AtomicInteger();
        WorkloadGroupQueue.QueuedRequest pending = registerPending(
            svc,
            pendingTask,
            ActionListener.wrap(p -> fail("a cancelled request must not be admitted"), e -> pendingFailures.incrementAndGet())
        );
        assertNotNull(pending);
        WorkloadGroupQueue.QueuedRequest waiting = registerPending(
            svc,
            waitingTask,
            ActionListener.wrap(p -> fail("a cancelled request must not be admitted"), e -> waitingFailures.incrementAndGet())
        );
        nowNanos.set(millisToNanos(2));
        assertEquals(WorkloadGroupQueue.WaitingTransition.WAITING, svc.transitionPendingAcquireToWaiting(waiting, 1));

        // Both were registered at t=0. The owner never answered the first, so it is still PENDING_ACQUIRE.
        nowNanos.set(millisToNanos(9));
        pendingTask.cancel("client disconnected");
        assertEquals(1, pendingFailures.get());
        assertEquals("a cancelled PENDING_ACQUIRE request never waited, so it ends no wait", 0, state.getQueueCompletions());
        assertEquals(0, state.getQueueWaitTimeMillis());
        // Its acquire's outcome arrives after the cancellation and finds the entry gone.
        assertFalse(svc.admitPendingAcquire(pending, () -> {}));
        assertFalse(svc.claimPendingAcquire(pending));
        assertEquals(WorkloadGroupQueue.WaitingTransition.REQUEST_GONE, svc.transitionPendingAcquireToWaiting(pending, 1));
        assertEquals("the late outcome completes nothing again", 1, pendingFailures.get());

        waitingTask.cancel("client disconnected");
        assertEquals(1, waitingFailures.get());
        assertEquals(0, svc.retainedDepth("g1"));
        assertEquals("the WAITING request's cancellation ends its wait", 1, state.getQueueCompletions());
        assertEquals("its wait is measured from the WAITING transition", 7, state.getQueueWaitTimeMillis());
    }

    public void testCancellationThatWinsThePostDequeueCheckRecordsItsWaitOnce() {
        AtomicLong nowNanos = new AtomicLong();
        WorkloadGroupQueueService svc = serviceWithControlledClock(nowNanos);
        WorkloadGroupState state = stateAccessor.getWorkloadGroupState("g1");
        AtomicInteger permitCloses = new AtomicInteger();
        // onCancelled() runs inside cancel() once the task reads as cancelled, before the queue's eviction callback. So the
        // cancelled request is dequeued for admission first, the eviction callback then finds nothing to remove, and the
        // admission's final cancellation check fails it.
        SearchTask t = new SearchTask(TASK_IDS.incrementAndGet(), "", "", () -> "", null, null) {
            @Override
            protected void onCancelled() {
                assertTrue(svc.handoffNodePermit("g1", "g1:group", permitCloses::incrementAndGet));
            }
        };
        AtomicInteger admitted = new AtomicInteger();
        AtomicReference<Exception> failure = new AtomicReference<>();
        assertTrue(svc.tryEnqueue("g1", "g1:group", t, 1, ActionListener.wrap(p -> admitted.incrementAndGet(), failure::set)));
        assertEquals(1, svc.waitingDepth("g1"));

        nowNanos.set(millisToNanos(7));
        t.cancel("client disconnected");

        assertEquals(0, admitted.get());
        assertTrue(String.valueOf(failure.get()), failure.get() instanceof TaskCancelledException);
        assertEquals("the unused permit is released", 1, permitCloses.get());
        assertEquals(0, svc.waitingDepth("g1"));
        assertEquals("one wait ended", 1, state.getQueueCompletions());
        assertEquals("the wait is recorded once, at dequeue, and not again on eviction", 7, state.getQueueWaitTimeMillis());
    }

    // An already-cancelled task is evicted inline while it is parked, under the enqueue's own (reentrant) bucket lock. The
    // listener's failure runs inline on the direct GENERIC executor right after the eviction recorded the wait, so it sees
    // the stats at the exit.
    public void testAlreadyCancelledParkRecordsItsWaitOnceBeforeFailing() {
        ThreadPool pool = Mockito.mock(ThreadPool.class);
        WorkloadGroupQueueService svc = serviceOnMockedPool(pool);
        // Two precise-clock reads, the park's wait start and then the inline eviction's wait end.
        when(pool.preciseRelativeTimeInNanos()).thenReturn(0L, millisToNanos(7));
        WorkloadGroupState state = stateAccessor.getWorkloadGroupState("g1");
        SearchTask t = task();
        t.cancel("already gone");
        AtomicReference<Exception> failure = new AtomicReference<>();
        AtomicInteger failures = new AtomicInteger();
        AtomicLong completedAtExit = new AtomicLong(-1);
        AtomicLong waitSumAtExit = new AtomicLong(-1);
        assertTrue(
            "a cancelled park is still accepted, so the caller does not also reject it",
            svc.tryEnqueue("g1", "g1:group", t, 1, ActionListener.wrap(p -> fail("a cancelled request must not be admitted"), e -> {
                failures.incrementAndGet();
                failure.set(e);
                completedAtExit.set(state.getQueueCompletions());
                waitSumAtExit.set(state.getQueueWaitTimeMillis());
            }))
        );

        assertTrue(String.valueOf(failure.get()), failure.get() instanceof TaskCancelledException);
        assertEquals("failed exactly once", 1, failures.get());
        assertEquals("the eviction recorded the wait before failing the request", 7, waitSumAtExit.get());
        assertEquals("and counted the ended wait", 1, completedAtExit.get());
        assertEquals("counted once", 1, state.getQueueCompletions());
        assertEquals(7, state.getQueueWaitTimeMillis());
        assertEquals(0, state.getQueueRejections());
        assertEquals(0, svc.waitingDepth("g1"));
    }

    // Admission completes off the caller thread, so close -> drain -> admit cannot recurse.
    public void testQueuedAdmissionCompletesOnGenericPool() throws Exception {
        AtomicReference<String> thread = new AtomicReference<>();
        assertTrue(
            service.tryEnqueue(
                "g1",
                "g1:group",
                task(),
                1,
                ActionListener.wrap(p -> thread.set(Thread.currentThread().getName()), e -> fail(e.getMessage()))
            )
        );
        assertTrue(service.handoffNodePermit("g1", "g1:group", () -> {}));
        assertBusy(() -> {
            assertNotNull(thread.get());
            assertTrue(thread.get(), thread.get().contains("[" + ThreadPool.Names.GENERIC + "]"));
        });
    }

    public void testDrainNodeLeavesWaiterQueuedWhenNoPermit() {
        assertTrue(service.tryEnqueue("g1", "g1:group", task(), 5, ActionListener.wrap(p -> {}, e -> {})));
        // nodeAcquire returns null (limit reached) -> nothing admitted, request stays queued.
        assertFalse(service.drainNode("g1", "g1:group", () -> null));
        assertEquals(1, service.waitingDepth("g1"));
    }

    // A queued request is admitted on whatever thread frees its slot. It must resume in its OWN thread context (security
    // transients, headers), never in the context of the request that happened to admit it.
    public void testNodeHandoffAdmitsInTheParkedRequestsOwnContext() throws Exception {
        final ThreadContext threadContext = threadPool.getThreadContext();
        final AtomicReference<String> seenHeader = new AtomicReference<>();
        final AtomicReference<String> seenUser = new AtomicReference<>();
        final AtomicReference<Map<String, List<String>>> seenResponseHeaders = new AtomicReference<>();
        final CountDownLatch done = new CountDownLatch(1);
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader("X", "1");
            threadContext.putTransient("user", "parked");
            threadContext.addResponseHeader("Warning", "parked");
            ActionListener<Releasable> listener = ActionListener.wrap(permit -> {
                seenHeader.set(threadContext.getHeader("X"));
                seenUser.set(threadContext.getTransient("user"));
                seenResponseHeaders.set(threadContext.getResponseHeaders());
                done.countDown();
            }, e -> fail("handoff must admit, not fail: " + e));
            assertTrue(service.tryEnqueue("g1", "g1:group", task(), 5, listener));
        }
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader("X", "2");
            threadContext.putTransient("user", "admitter");
            threadContext.addResponseHeader("Warning", "admitter");
            assertTrue(service.handoffNodePermit("g1", "g1:group", () -> {}));
        }
        assertTrue(done.await(10, TimeUnit.SECONDS));
        assertEquals("1", seenHeader.get());
        assertEquals("parked", seenUser.get());
        assertEquals(List.of("parked"), seenResponseHeaders.get().get("Warning"));
    }

    public void testIsWaitingInAGroupAsksOnlyThatGroupsQueue() {
        stateAccessor.addNewWorkloadGroup("g2");
        SearchTask waitingTask = task();
        assertTrue(service.tryEnqueue("g1", "g1:group", waitingTask, 5, ActionListener.wrap(p -> {}, e -> {})));
        assertTrue(service.tryEnqueue("g2", "g2:group", task(), 5, ActionListener.wrap(p -> {}, e -> {})));

        assertTrue(service.isWaiting("g1", waitingTask.getId()));
        assertFalse("the same task id under another group is not waiting", service.isWaiting("g2", waitingTask.getId()));
        assertFalse("a group with no queue is not asked", service.isWaiting("unknown", waitingTask.getId()));
    }

    public void testIsWaitingFollowsATaskThroughTheQueue() throws Exception {
        SearchTask admittedTask = task();
        SearchTask cancelledTask = task();
        SearchTask releasedTask = task();
        AtomicReference<Exception> evicted = new AtomicReference<>();
        assertTrue(service.tryEnqueue("g1", "g1:group", admittedTask, 5, ActionListener.wrap(p -> {}, e -> {})));
        assertTrue(service.tryEnqueue("g1", "g1:group", cancelledTask, 5, ActionListener.wrap(p -> {}, evicted::set)));
        assertTrue(service.tryEnqueue("g1", "g1:username:alice", releasedTask, 5, ActionListener.wrap(p -> {}, e -> {})));
        assertTrue(service.isWaiting("g1", admittedTask.getId()));
        assertFalse("a task that never queued is not waiting", service.isWaiting("g1", task().getId()));

        assertTrue(service.handoffNodePermit("g1", "g1:group", () -> {}));
        assertFalse("an admitted request no longer waits", service.isWaiting("g1", admittedTask.getId()));
        assertTrue(service.isWaiting("g1", cancelledTask.getId()));

        cancelledTask.cancel("client disconnected");
        assertBusy(() -> assertTrue(evicted.get() instanceof TaskCancelledException));
        assertFalse("an evicted request no longer waits", service.isWaiting("g1", cancelledTask.getId()));
        assertEquals(1, service.releaseAllUntracked("g1"));
        assertFalse("a released request no longer waits", service.isWaiting("g1", releasedTask.getId()));
    }

    public void testIsWaitingInAnyGroupCountsOnlyWaitingRequests() {
        // The shared tier asks about a task without naming its group. A pending request does not count, since the owner
        // may already have granted its acquire.
        SearchTask sharedTierTask = task();
        SearchTask otherGroupTask = task();
        WorkloadGroupQueue.QueuedRequest pending = registerPending(service, sharedTierTask, ActionListener.wrap(p -> {}, e -> {}));
        assertFalse("a PENDING_ACQUIRE request is not waiting", service.isWaiting(sharedTierTask.getId()));
        assertEquals(WorkloadGroupQueue.WaitingTransition.WAITING, service.transitionPendingAcquireToWaiting(pending, 5));
        assertTrue(service.isWaiting(sharedTierTask.getId()));
        assertTrue(service.tryEnqueue("g2", "g2:group", otherGroupTask, 5, ActionListener.wrap(p -> {}, e -> {})));
        assertTrue("every group is asked", service.isWaiting(otherGroupTask.getId()));
        assertFalse("a task that never queued is not waiting", service.isWaiting(task().getId()));

        assertEquals(OptionalLong.of(sharedTierTask.getId()), service.admitWithPermit("g1:group", () -> {}));
        assertFalse("an admitted request no longer waits", service.isWaiting(sharedTierTask.getId()));
    }

    public void testHasRetainedRequestsCoversEveryGroupAndEveryExit() {
        assertFalse("nothing queued yet", service.hasRetainedRequests());
        SearchTask cancelled = task();
        WorkloadGroupQueue.QueuedRequest claimed = registerPending(service, task(), ActionListener.wrap(p -> {}, e -> {}));
        WorkloadGroupQueue.QueuedRequest refused = registerPending(service, task(), ActionListener.wrap(p -> {}, e -> {}));
        assertTrue("a PENDING_ACQUIRE request counts", service.hasRetainedRequests());
        assertTrue(service.tryEnqueue("g2", "g2:username:alice", cancelled, 5, ActionListener.wrap(p -> {}, e -> {})));
        assertTrue(service.tryEnqueue("g2", "g2:username:bob", task(), 5, ActionListener.wrap(p -> {}, e -> {})));

        assertTrue(service.claimPendingAcquire(claimed));
        assertEquals(WorkloadGroupQueue.WaitingTransition.BUCKET_FULL, service.transitionPendingAcquireToWaiting(refused, 0));
        assertTrue("the other group still has queued requests", service.hasRetainedRequests());
        cancelled.cancel("client disconnected");
        assertTrue(service.hasRetainedRequests());
        assertTrue(service.handoffNodePermit("g2", "g2:username:bob", () -> {}));

        assertEquals("both groups keep their queue objects", Set.of("g1", "g2"), service.queuedGroupIds());
        assertFalse("but no queued request", service.hasRetainedRequests());
    }

    // Runs a and b on two threads released together. The thread that reaches the barrier last usually runs first, so the
    // start order alternates with iter to exercise both orders.
    private static void race(int iter, Runnable a, Runnable b) throws InterruptedException {
        CyclicBarrier barrier = new CyclicBarrier(2);
        Thread threadA = new Thread(() -> awaitThenRun(barrier, a));
        Thread threadB = new Thread(() -> awaitThenRun(barrier, b));
        Thread startedFirst = iter % 2 == 0 ? threadA : threadB;
        startedFirst.start();
        (startedFirst == threadA ? threadB : threadA).start();
        threadA.join();
        threadB.join();
    }

    private static void awaitThenRun(CyclicBarrier barrier, Runnable runnable) {
        try {
            barrier.await();
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        runnable.run();
    }

    /**
     * A cancellation racing a node-permit hand-off for the same waiting request ends that wait exactly once. Whichever
     * removes the entry records its wait and counts it once in queue.completions.
     */
    public void testCancellationRacingAdmissionRecordsTheWaitExactlyOnce() throws Exception {
        // GENERIC runs inline and the precise clock advances 1ms on every read. An ended wait reads it exactly twice, when
        // the request starts waiting and when it leaves, so a wait recorded once sums to exactly 1ms.
        ThreadPool pool = Mockito.mock(ThreadPool.class);
        AtomicLong clock = new AtomicLong();
        when(pool.preciseRelativeTimeInNanos()).thenAnswer(invocation -> clock.addAndGet(millisToNanos(1)));
        for (int iter = 0; iter < 200; iter++) {
            WorkloadGroupsStateAccessor accessor = new WorkloadGroupsStateAccessor();
            accessor.addNewWorkloadGroup("g1");
            WorkloadGroupQueueService svc = serviceOnMockedPool(pool, accessor);
            SearchTask t = task();
            AtomicInteger completions = new AtomicInteger();
            assertTrue(
                svc.tryEnqueue(
                    "g1",
                    "g1:group",
                    t,
                    1,
                    ActionListener.wrap(p -> completions.incrementAndGet(), e -> completions.incrementAndGet())
                )
            );

            race(iter, () -> svc.handoffNodePermit("g1", "g1:group", () -> {}), () -> t.cancel("client gone"));

            WorkloadGroupState state = accessor.getWorkloadGroupState("g1");
            assertEquals("iter " + iter + ": exactly one completion", 1, completions.get());
            assertEquals("iter " + iter + ": the queue is empty", 0, svc.waitingDepth("g1"));
            assertEquals("iter " + iter + ": one wait ended", 1, state.getQueueCompletions());
            assertEquals("iter " + iter + ": its wait is recorded exactly once", 1, state.getQueueWaitTimeMillis());
        }
    }

    // A ticket's grant and the denial of the request's own probe can reach its PENDING_ACQUIRE entry in either order, and
    // each order admits the request exactly once. A grant first admits the pending entry, and the later denial finds it
    // gone. A denial first moves it to WAITING, and the grant then admits it.
    public void testTicketGrantAndProbeDenialAdmitTheRequestOnceInEitherOrder() throws Exception {
        for (boolean grantFirst : new boolean[] { true, false }) {
            WorkloadGroupQueueService svc = new WorkloadGroupQueueService(threadPool, stateAccessor);
            AtomicInteger admits = new AtomicInteger();
            AtomicInteger failures = new AtomicInteger();
            CountDownLatch completed = new CountDownLatch(1);
            WorkloadGroupQueue.QueuedRequest pending = svc.tryRegisterPendingAcquire("g1", "g1:group", task(), ActionListener.wrap(p -> {
                admits.incrementAndGet();
                completed.countDown();
            }, e -> {
                failures.incrementAndGet();
                completed.countDown();
            }));
            assertNotNull(pending);

            if (grantFirst) {
                assertTrue(svc.admitWithPermit("g1:group", () -> {}).isPresent());
                assertEquals(WorkloadGroupQueue.WaitingTransition.REQUEST_GONE, svc.transitionPendingAcquireToWaiting(pending, 1));
            } else {
                assertEquals(WorkloadGroupQueue.WaitingTransition.WAITING, svc.transitionPendingAcquireToWaiting(pending, 1));
                assertTrue(svc.admitWithPermit("g1:group", () -> {}).isPresent());
            }

            assertTrue(completed.await(10, TimeUnit.SECONDS));
            assertEquals("grant first: " + grantFirst, 1, admits.get());
            assertEquals("grant first: " + grantFirst, 0, failures.get());
            assertEquals("grant first: " + grantFirst, 0, svc.retainedDepth("g1"));
        }
    }
}
