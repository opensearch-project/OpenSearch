/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.wlm.SharedThrottleTestPermits.TestHolder;
import org.opensearch.wlm.SharedThrottleTestPermits.TestOwnerView;
import org.opensearch.wlm.SharedThrottleTracker.ExpiredPermit;
import org.opensearch.wlm.SharedThrottleTracker.HoldDecision;
import org.opensearch.wlm.SharedThrottleTracker.Limits;
import org.opensearch.wlm.SharedThrottleTracker.Permit;
import org.opensearch.wlm.SharedThrottleTracker.ReleaseResult;
import org.opensearch.wlm.SharedThrottleTracker.TicketAnswer;
import org.opensearch.wlm.SharedThrottleTracker.TicketOutcome;
import org.opensearch.wlm.SharedThrottleTracker.TicketState;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.opensearch.wlm.SharedThrottleTestPermits.request;
import static org.opensearch.wlm.SharedThrottleTestPermits.tryAcquire;
import static org.opensearch.wlm.SharedThrottleTracker.TICKET_TASK_ID;

public class SharedThrottleTrackerTests extends OpenSearchTestCase {

    private static final long TTL = TimeUnit.MINUTES.toNanos(5);
    private static final String COORD = "coordinator";

    // Limits for the ticket tests, in nanoseconds of the injected clock. A remote TestHolder's 60s requester timeout leaves
    // the full HOLD, since it far exceeds HOLD + MARGIN.
    private static final long HOLD = 1_000;
    private static final long MARGIN = 100;
    private static final long GRACE = 500;
    private static final long TOMBSTONE_TTL = 2_000;
    private static final long FIRST_CHECK = 600;
    private static final Limits LIMITS = new Limits(HOLD, MARGIN, GRACE, TOMBSTONE_TTL, FIRST_CHECK, 8, 1_000);

    private final AtomicLong clock = new AtomicLong();
    private final AtomicLong jitter = new AtomicLong();
    private final List<ExpiredPermit> checks = new ArrayList<>();
    private final List<TicketAnswer> answers = new ArrayList<>();
    private final TestOwnerView view = new TestOwnerView(1);
    private final SharedThrottleTracker tracker = tracker(LIMITS);

    public void testGrantsUpToLimitThenDenies() {
        SharedThrottleTracker tracker = new SharedThrottleTracker();
        assertTrue(tryAcquire(tracker, "b", 2, "l1", TTL, COORD));
        assertTrue(tryAcquire(tracker, "b", 2, "l2", TTL, COORD));
        assertFalse("third acquire must be denied at limit 2", tryAcquire(tracker, "b", 2, "l3", TTL, COORD));
        assertEquals(2, tracker.inFlight("b"));
    }

    public void testReleaseFreesASlot() {
        SharedThrottleTracker tracker = new SharedThrottleTracker();
        assertTrue(tryAcquire(tracker, "b", 1, "l1", TTL, COORD));
        assertFalse(tryAcquire(tracker, "b", 1, "l2", TTL, COORD));
        assertEquals(ReleaseResult.PERMIT, release(tracker, "b", "l1"));
        assertEquals(0, tracker.inFlight("b"));
        assertTrue("slot freed after release", tryAcquire(tracker, "b", 1, "l3", TTL, COORD));
    }

    public void testReleaseOfUnknownOrReleasedPermitIsNoOp() {
        AtomicLong clock = new AtomicLong(0);
        List<ExpiredPermit> checks = new ArrayList<>();
        SharedThrottleTracker tracker = new SharedThrottleTracker(clock::get, checks::addAll);
        assertTrue(tryAcquire(tracker, "b", 5, "live", 1_000, COORD)); // held throughout
        assertTrue(tryAcquire(tracker, "b", 5, "l1", 1_000, COORD));
        assertTrue(tryAcquire(tracker, "b", 5, "short", 100, COORD));

        assertEquals("an unknown permit frees nothing", ReleaseResult.TOMBSTONED, release(tracker, "b", "does-not-exist"));
        assertEquals("an unknown bucket frees nothing", ReleaseResult.TOMBSTONED, release(tracker, "unknown-bucket", "l1"));
        assertEquals(3, tracker.inFlight("b"));

        assertEquals("the first release removes a recorded permit", ReleaseResult.PERMIT, release(tracker, "b", "l1"));
        assertEquals("a double release is a no-op", ReleaseResult.TOMBSTONED, release(tracker, "b", "l1"));
        assertEquals(2, tracker.inFlight("b"));

        clock.set(100);
        tracker.sweepExpired(); // "short" expires; its task check reports the search finished
        checks.forEach(expired -> completeCheck(tracker, expired, false));
        assertEquals("the check frees the finished search's slot", 1, tracker.inFlight("b"));
        assertEquals("a late release of a reclaimed permit frees nothing", ReleaseResult.TOMBSTONED, release(tracker, "b", "short"));
        assertEquals("a stale release must never decrement another request's permit", 1, tracker.inFlight("b"));
    }

    public void testExpiredPermitIsReclaimedBySweep() {
        AtomicLong clock = new AtomicLong(0);
        List<ExpiredPermit> checks = new ArrayList<>();
        SharedThrottleTracker tracker = new SharedThrottleTracker(clock::get, checks::addAll);
        assertTrue(tryAcquire(tracker, "b", 1, "l1", 100, COORD));
        assertFalse(tryAcquire(tracker, "b", 1, "l2", 100, COORD)); // at limit
        clock.set(101); // permit l1 has now expired
        tracker.sweepExpired();
        assertEquals("an expired permit stays counted until its task check completes", 1, tracker.inFlight("b"));
        assertEquals(1, checks.size());
        completeCheck(tracker, checks.get(0), false);
        assertEquals(0, tracker.inFlight("b"));
        assertTrue("slot reclaimed after TTL sweep", tryAcquire(tracker, "b", 1, "l3", 100, COORD));
    }

    public void testSweepSkipsFreshPermits() {
        AtomicLong clock = new AtomicLong(0);
        List<ExpiredPermit> checks = new ArrayList<>();
        SharedThrottleTracker tracker = new SharedThrottleTracker(clock::get, checks::addAll);
        assertTrue(tryAcquire(tracker, "b", 1, "l1", 100, COORD));
        tracker.sweepExpired();
        assertEquals(0, tracker.pruneScanCount());
        assertTrue(checks.isEmpty());
        assertEquals(1, tracker.inFlight("b"));
        clock.set(100);
        tracker.sweepExpired();
        assertEquals(1, tracker.pruneScanCount());
        assertEquals(1, checks.size());
        completeCheck(tracker, checks.get(0), false);
        assertEquals(0, tracker.activeBuckets());
    }

    public void testSaturatedBucketWithExpiredPermitIsReclaimedOnAcquire() {
        // Full bucket with one expired permit: the acquire checks only that one, and its finished task frees the slot.
        AtomicLong clock = new AtomicLong(0);
        List<ExpiredPermit> checks = new ArrayList<>();
        SharedThrottleTracker tracker = new SharedThrottleTracker(clock::get, checks::addAll);
        assertTrue(tryAcquire(tracker, "b", 2, "l1", 100, COORD)); // expires at 100
        assertTrue(tryAcquire(tracker, "b", 2, "l2", 500, COORD)); // expires at 500
        assertFalse("bucket is full", tryAcquire(tracker, "b", 2, "l3", 100, COORD));
        clock.set(200); // l1 expired, l2 still live
        assertFalse("the expired permit stays counted while it is checked", tryAcquire(tracker, "b", 2, "l4", 500, COORD));
        assertEquals(1, checks.size());
        assertEquals("l1", checks.get(0).permitId);
        completeCheck(tracker, checks.get(0), false);
        assertTrue(tryAcquire(tracker, "b", 2, "l5", 500, COORD));
        assertEquals(2, tracker.inFlight("b"));
    }

    public void testConcurrentAcquireNeverExceedsLimit() throws Exception {
        final SharedThrottleTracker tracker = new SharedThrottleTracker();
        final int limit = 10;
        final int threads = 64;
        final CountDownLatch start = new CountDownLatch(1);
        final AtomicInteger granted = new AtomicInteger(0);
        Thread[] workers = new Thread[threads];
        for (int i = 0; i < threads; i++) {
            final int id = i;
            workers[i] = new Thread(() -> {
                try {
                    start.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                if (tryAcquire(tracker, "hot", limit, "permit-" + id, TTL, COORD)) {
                    granted.incrementAndGet();
                }
            });
            workers[i].start();
        }
        start.countDown();
        for (Thread w : workers) {
            w.join();
        }
        assertEquals("exactly limit grants under contention", limit, granted.get());
        assertEquals(limit, tracker.inFlight("hot"));
    }

    public void testBucketsAreIndependent() {
        SharedThrottleTracker tracker = new SharedThrottleTracker();
        assertTrue(tryAcquire(tracker, "a", 1, "la", TTL, COORD));
        assertTrue("different bucket has its own budget", tryAcquire(tracker, "b", 1, "lb", TTL, COORD));
        assertFalse(tryAcquire(tracker, "a", 1, "la2", TTL, COORD));
        assertEquals(2, tracker.activeBuckets());
    }

    public void testSaturatedBucketWithFreshPermitsSkipsPruneScan() {
        // While a full bucket's permits are all live, denied acquires must not scan.
        AtomicLong clock = new AtomicLong(0);
        SharedThrottleTracker tracker = new SharedThrottleTracker(clock::get);
        assertTrue(tryAcquire(tracker, "b", 2, "l1", 100, COORD)); // expires at 100
        assertTrue(tryAcquire(tracker, "b", 2, "l2", 100, COORD)); // expires at 100
        assertEquals("no scan needed to fill an empty bucket", 0, tracker.pruneScanCount());
        for (int i = 0; i < 50; i++) {
            assertFalse("full bucket denies while fresh", tryAcquire(tracker, "b", 2, "denied-" + i, 100, COORD));
        }
        assertEquals("no expiry scan runs while every permit is still live", 0, tracker.pruneScanCount());
    }

    public void testSaturatedBucketScansOncePermitsCanExpire() {
        // Once a permit could have expired, a full-bucket acquire scans once and queues checks; pending checks stop rescans.
        AtomicLong clock = new AtomicLong(0);
        List<ExpiredPermit> checks = new ArrayList<>();
        SharedThrottleTracker tracker = new SharedThrottleTracker(clock::get, checks::addAll);
        assertTrue(tryAcquire(tracker, "b", 2, "l1", 100, COORD)); // expires at 100
        assertTrue(tryAcquire(tracker, "b", 2, "l2", 100, COORD)); // expires at 100
        assertFalse(tryAcquire(tracker, "b", 2, "l3", 100, COORD)); // denied while fresh, no scan
        assertEquals(0, tracker.pruneScanCount());
        clock.set(100); // both permits now at/past expiry
        assertFalse("expired permits stay counted while checked", tryAcquire(tracker, "b", 2, "l4", 100, COORD));
        assertFalse(tryAcquire(tracker, "b", 2, "l5", 100, COORD));
        assertEquals("exactly one scan ran once expiry was possible", 1, tracker.pruneScanCount());
        assertEquals(2, checks.size());
        checks.forEach(expired -> completeCheck(tracker, expired, false));
        assertTrue("finished tasks free their slots", tryAcquire(tracker, "b", 2, "l6", 100, COORD));
        assertEquals(1, tracker.inFlight("b"));
    }

    public void testReleaseLeavesMinExpiryStaleButReclamationStillCorrect() {
        // release() leaves minExpiry stale-small: that may cost an extra scan but must never skip a real reclaim.
        AtomicLong clock = new AtomicLong(0);
        List<ExpiredPermit> checks = new ArrayList<>();
        SharedThrottleTracker tracker = new SharedThrottleTracker(clock::get, checks::addAll);
        assertTrue(tryAcquire(tracker, "b", 2, "early", 100, COORD)); // expires at 100 -> minExpiry = 100
        assertTrue(tryAcquire(tracker, "b", 2, "late", 1000, COORD)); // expires at 1000
        release(tracker, "b", "early"); // removes the earliest permit, and minExpiry stays a stale 100
        assertTrue(tryAcquire(tracker, "b", 2, "l3", 1000, COORD)); // refill to the limit; "late" (1000) + "l3" (1000) live
        assertFalse(tryAcquire(tracker, "b", 2, "l4", 1000, COORD)); // full again
        clock.set(500); // past the stale minExpiry (100) but before any real expiry (1000)
        assertFalse("nothing truly expired -> still denied", tryAcquire(tracker, "b", 2, "l5", 1000, COORD));
        assertEquals(2, tracker.inFlight("b"));
        assertEquals("the stale minimum costs one scan that finds nothing", 1, tracker.pruneScanCount());
        assertTrue(checks.isEmpty());
        clock.set(1000); // now the real permits expire
        assertFalse(tryAcquire(tracker, "b", 2, "l6", 1000, COORD));
        assertEquals("real expiry is found on the next acquire", 2, checks.size());
        checks.forEach(expired -> completeCheck(tracker, expired, false));
        assertTrue(tryAcquire(tracker, "b", 2, "l7", 1000, COORD));
        assertEquals(1, tracker.inFlight("b"));
    }

    public void testSweepRecomputesMinExpiryEnablingLaterSkip() {
        // The sweep recomputes minExpiry, so a full bucket skips scans again while survivors are fresh.
        AtomicLong clock = new AtomicLong(0);
        List<ExpiredPermit> checks = new ArrayList<>();
        SharedThrottleTracker tracker = new SharedThrottleTracker(clock::get, checks::addAll);
        assertTrue(tryAcquire(tracker, "b", 2, "l1", 100, COORD));  // expires at 100
        assertTrue(tryAcquire(tracker, "b", 2, "l2", 1_000, COORD)); // expires at 1000
        clock.set(100); // l1 expired
        tracker.sweepExpired(); // queues l1's check, recomputes minExpiry to l2's expiry (1000)
        assertEquals(1, tracker.pruneScanCount());
        completeCheck(tracker, checks.get(0), false); // l1's search finished
        assertTrue(tryAcquire(tracker, "b", 2, "l3", 1_000, COORD)); // back to full; survivors expire at 1000
        for (int i = 0; i < 20; i++) {
            assertFalse(tryAcquire(tracker, "b", 2, "denied-" + i, 1_000, COORD));
        }
        assertEquals("no further scans while survivors are fresh", 1, tracker.pruneScanCount());
    }

    public void testFreshTrackedPermitsDoNotTriggerChecks() {
        AtomicLong clock = new AtomicLong();
        List<ExpiredPermit> checks = new ArrayList<>();
        SharedThrottleTracker tracker = new SharedThrottleTracker(clock::get, checks::addAll);
        assertTrue(tryAcquire(tracker, "b", 1, "held", 100, COORD, 42));
        clock.set(99);
        tracker.sweepExpired();
        for (int i = 0; i < 50; i++) {
            assertFalse(tryAcquire(tracker, "b", 1, "denied-" + i, 100, COORD, 43));
        }
        assertTrue(checks.isEmpty());
        assertEquals(0, tracker.pruneScanCount());
        release(tracker, "b", "held");
        clock.set(100);
        tracker.sweepExpired();
        assertTrue("released short requests never need a task check", checks.isEmpty());
    }

    public void testExpiredTrackedPermitStaysCountedDuringAdmissionCheck() {
        AtomicLong clock = new AtomicLong();
        List<ExpiredPermit> checks = new ArrayList<>();
        SharedThrottleTracker tracker = new SharedThrottleTracker(clock::get, checks::addAll);
        assertTrue(tryAcquire(tracker, "b", 1, "held", 100, COORD, 42));
        clock.set(100);
        assertFalse(tryAcquire(tracker, "b", 1, "overflow", 100, COORD, 43));
        assertEquals(1, tracker.inFlight("b"));
        assertEquals(1, checks.size());
        assertEquals(COORD, checks.get(0).coordinatorId());
        assertEquals(42, checks.get(0).coordinatorTaskId());
        assertFalse("a search's permit is checked by its task id", checks.get(0).byPermitId());
        for (int i = 0; i < 50; i++) {
            assertFalse(tryAcquire(tracker, "b", 1, "denied-" + i, 100, COORD, 43));
            tracker.sweepExpired();
        }
        assertEquals("a pending check is never duplicated", 1, checks.size());
        assertEquals("pending checks keep the saturated path constant time", 1, tracker.pruneScanCount());

        completeCheck(tracker, checks.get(0), true);
        clock.set(199);
        tracker.sweepExpired();
        assertEquals("an active task gets its full original TTL", 1, checks.size());
        clock.set(200);
        tracker.sweepExpired();
        assertEquals(2, checks.size());
        assertEquals(1, tracker.inFlight("b"));
    }

    public void testSweepBatchesTrackedPermitsAndKeepsTheirCharges() {
        AtomicLong clock = new AtomicLong();
        List<List<ExpiredPermit>> batches = new ArrayList<>();
        SharedThrottleTracker tracker = new SharedThrottleTracker(clock::get, batches::add);
        assertTrue(tryAcquire(tracker, "a", 1, "first", 100, COORD, 42));
        assertTrue(tryAcquire(tracker, "b", 1, "second", 100, COORD, 43));
        clock.set(100);
        tracker.sweepExpired();
        assertEquals(1, batches.size());
        assertEquals(2, batches.get(0).size());
        assertEquals(1, tracker.inFlight("a"));
        assertEquals(1, tracker.inFlight("b"));
    }

    public void testCompletedTaskCheckFreesCapacity() {
        AtomicLong clock = new AtomicLong();
        List<ExpiredPermit> checks = new ArrayList<>();
        SharedThrottleTracker tracker = new SharedThrottleTracker(clock::get, checks::addAll);
        assertTrue(tryAcquire(tracker, "b", 1, "held", 100, COORD, 42));
        clock.set(100);
        tracker.sweepExpired();
        assertEquals(1, tracker.inFlight("b"));
        completeCheck(tracker, checks.get(0), false);
        assertEquals("a finished task's check frees the slot", 0, tracker.activeBuckets());
        assertTrue(tryAcquire(tracker, "b", 1, "replacement", 100, COORD, 43));
    }

    public void testFailedCheckGetsShortExtensionThenActiveCheckRestoresFullTtl() {
        AtomicLong clock = new AtomicLong();
        List<ExpiredPermit> checks = new ArrayList<>();
        SharedThrottleTracker tracker = new SharedThrottleTracker(clock::get, checks::addAll);
        assertTrue(tryAcquire(tracker, "b", 1, "held", 100, COORD, 42));
        clock.set(100);
        tracker.sweepExpired();
        ExpiredPermit first = checks.get(0);
        tracker.renewForRetry(first, 10);
        clock.set(109);
        for (int i = 0; i < 50; i++) {
            assertFalse(tryAcquire(tracker, "b", 1, "denied-" + i, 100, COORD, 43));
        }
        assertEquals(1, checks.size());
        assertEquals("the short extension prevents repeated scans", 1, tracker.pruneScanCount());
        clock.set(110);
        tracker.sweepExpired();
        assertEquals("failed checks retry at the short expiry", 2, checks.size());
        completeCheck(tracker, first, false);
        assertEquals("a late reply to the failed check cannot remove the current permit", 1, tracker.inFlight("b"));
        completeCheck(tracker, checks.get(1), true);
        clock.set(209);
        tracker.sweepExpired();
        assertEquals(2, checks.size());
        clock.set(210);
        tracker.sweepExpired();
        assertEquals("an active reply restores 100, not the failed check's 10", 3, checks.size());
    }

    public void testLateActiveReplyCannotResurrectReleasedPermit() {
        AtomicLong clock = new AtomicLong();
        List<ExpiredPermit> checks = new ArrayList<>();
        SharedThrottleTracker tracker = new SharedThrottleTracker(clock::get, checks::addAll);
        assertTrue(tryAcquire(tracker, "b", 1, "held", 100, COORD, 42));
        clock.set(100);
        tracker.sweepExpired();
        release(tracker, "b", "held");
        completeCheck(tracker, checks.get(0), true);
        tracker.renewForRetry(checks.get(0), 10);
        assertEquals(0, tracker.activeBuckets());
    }

    public void testLateReplyCannotChangeReusedPermitId() {
        AtomicLong clock = new AtomicLong();
        List<ExpiredPermit> checks = new ArrayList<>();
        SharedThrottleTracker tracker = new SharedThrottleTracker(clock::get, checks::addAll);
        assertTrue(tryAcquire(tracker, "b", 1, "held", 100, COORD, 42));
        clock.set(100);
        tracker.sweepExpired();
        release(tracker, "b", "held");
        assertTrue(tryAcquire(tracker, "b", 1, "held", 100, COORD, 43));
        completeCheck(tracker, checks.get(0), false);
        assertEquals("a fenced late reply frees nothing", 1, tracker.inFlight("b"));
        completeCheck(tracker, checks.get(0), true);
        assertEquals(1, tracker.inFlight("b"));
        clock.set(200);
        tracker.sweepExpired();
        assertEquals(2, checks.size());
        assertEquals(43, checks.get(1).coordinatorTaskId());
    }

    public void testCoordinatorPurgeFencesPendingChecks() {
        AtomicLong clock = new AtomicLong();
        List<ExpiredPermit> checks = new ArrayList<>();
        SharedThrottleTracker tracker = new SharedThrottleTracker(clock::get, checks::addAll);
        assertTrue(tryAcquire(tracker, "b", 1, "held", 100, COORD, 42));
        clock.set(100);
        tracker.sweepExpired();
        tracker.releaseAllFrom(Set.of(COORD), answers);
        assertEquals(0, tracker.inFlight("b"));
        completeCheck(tracker, checks.get(0), true);
        assertEquals(0, tracker.activeBuckets());
    }

    public void testHoldIsGrantedAtOnceOnlyWithoutAnAttachedTicketAndWithRoom() {
        view.liveLimit(2);
        assertEquals("room and no attached ticket", HoldDecision.GRANTED, hold(tracker, "b", 2, "first", "c1"));
        assertEquals(HoldDecision.GRANTED, hold(tracker, "b", 2, "second", "c1"));
        assertEquals("a full bucket holds the ticket", HoldDecision.HELD, hold(tracker, "b", 2, "third", "c1"));
        assertEquals(List.of(), takeAnswers());

        // A detached ticket does not block an immediate grant.
        assertEquals(List.of("third EXPIRED"), settleAt(tracker, "b", HOLD));
        release(tracker, "b", "first");
        assertEquals("only a detached ticket waits", HoldDecision.GRANTED, hold(tracker, "b", 2, "fourth", "c2"));
        assertEquals(List.of("third"), tracker.fifoOrder("b"));

        // An attached ticket blocks it, even with a slot free under the live limit, which goes to the attached ticket.
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 2, "fifth", "c2"));
        view.liveLimit(3);
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 3, "sixth", "c3"));
        assertEquals("the hold's compute pops the waiting ticket into the slot", List.of("fifth GRANTED"), takeAnswers());
        assertEquals(List.of("third", "sixth"), tracker.fifoOrder("b"));
        assertEquals(3, tracker.inFlight("b"));

        // The immediate grant stays under the live limit when the hold's own limit is higher.
        view.liveLimit("over", 1);
        assertEquals(HoldDecision.GRANTED, hold(tracker, "over", 3, "o1", "c1"));
        assertEquals("not past the live limit", HoldDecision.HELD, hold(tracker, "over", 3, "o2", "c1"));
        assertEquals(1, tracker.inFlight("over"));
        assertEquals(List.of(), takeAnswers());

        // A lower hold limit refuses the immediate grant, and the live limit then pops the ticket in the same compute.
        view.liveLimit("under", 3);
        assertEquals(HoldDecision.GRANTED, hold(tracker, "under", 1, "u1", "c1"));
        assertEquals(HoldDecision.HELD, hold(tracker, "under", 1, "u2", "c1"));
        assertEquals(List.of("u2 GRANTED"), takeAnswers());
        assertEquals(2, tracker.inFlight("under"));
    }

    public void testPopsRunWhileBelowTheLiveLimitAndStopAtIt() {
        view.liveLimit(2);
        assertTrue(probe(tracker, "b", 2, "p1"));
        assertTrue(probe(tracker, "b", 2, "p2"));
        for (String id : List.of("a", "b", "c", "d")) {
            assertEquals(HoldDecision.HELD, hold(tracker, "b", 2, id, "c-" + id));
        }

        // A raised limit is applied by the next compute, even a release that freed a single slot.
        view.liveLimit(4);
        release(tracker, "b", "p1");
        assertEquals(List.of("a GRANTED", "b GRANTED", "c GRANTED"), takeAnswers());
        assertEquals(4, tracker.inFlight("b"));
        assertEquals(List.of("d"), tracker.fifoOrder("b"));

        // A lowered one stops the pops until the bucket is below it.
        view.liveLimit(2);
        release(tracker, "b", "a");
        release(tracker, "b", "b");
        assertEquals(List.of(), takeAnswers());
        assertEquals(2, tracker.inFlight("b"));
        release(tracker, "b", "c");
        assertEquals(List.of("d GRANTED"), takeAnswers());
        assertEquals(2, tracker.inFlight("b"));
    }

    public void testDirectAcquireNeverJumpsAnAttachedTicket() {
        assertTrue(probe(tracker, "b", 1, "running"));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "head", "c1"));
        assertFalse("a probe under its own limit waits behind an attached ticket", probe(tracker, "b", 5, "newcomer"));
        assertEquals(List.of(), takeAnswers());

        view.liveLimit(2);
        assertFalse("its compute pops the head into the slot and denies itself", probe(tracker, "b", 5, "late"));
        assertEquals(List.of("head GRANTED"), takeAnswers());
        assertEquals(2, tracker.inFlight("b"));
        assertEquals(Set.of("running", "head"), tracker.bucketState("b").permits().keySet());
    }

    public void testDeadlineDetachesATicketAndAnswersExpiredOnce() {
        assertTrue(probe(tracker, "b", 1, "running"));
        clock.set(100);
        final TestHolder holder = TestHolder.remote("a");
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "a", "c1", holder, TTL));
        assertEquals(100 + HOLD, ticket(tracker, "b", "a").deadlineNanos());

        assertEquals(List.of(), settleAt(tracker, "b", 100 + HOLD - 1));
        clock.set(100 + HOLD);
        tracker.settle("b", view, answers);
        assertSame(holder, answers.get(0).holder());
        assertEquals(List.of("a EXPIRED"), takeAnswers());
        final TicketState detached = ticket(tracker, "b", "a");
        assertFalse(detached.attached());
        assertEquals("it keeps its place for the grace", 100 + HOLD + GRACE, detached.graceUntilNanos());
        assertEquals("EXPIRED is answered once", List.of(), settle(tracker, "b"));

        // A detached ticket neither pops nor blocks a probe.
        assertEquals(ReleaseResult.PERMIT, release(tracker, "b", "running"));
        assertEquals("a detached ticket is never popped", List.of(), takeAnswers());
        assertFalse("a probe with its id is refused", probe(tracker, "b", 1, "a"));
        assertTrue("another probe is granted", probe(tracker, "b", 1, "newcomer"));
        assertEquals("it keeps its place", List.of("a"), tracker.fifoOrder("b"));

        assertEquals(List.of(), settleAt(tracker, "b", 100 + HOLD + GRACE));
        assertEquals("the grace ended", List.of(), tracker.fifoOrder("b"));
    }

    public void testReattachWithinTheGraceKeepsThePlace() {
        assertTrue(probe(tracker, "b", 1, "running"));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "a", "c1"));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "d", "c4"));
        clock.set(500);
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "b", "c2"));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "c", "c3"));
        assertEquals(List.of("a EXPIRED", "d EXPIRED"), settleAt(tracker, "b", HOLD));

        clock.set(HOLD + GRACE - 1);
        assertEquals("another incarnation cannot take the place", HoldDecision.DENIED, hold(tracker, "b", 1, "a", "c2"));
        assertEquals(List.of("a", "d", "b", "c"), tracker.fifoOrder("b"));
        assertEquals("the same id from the same incarnation re-attaches", HoldDecision.HELD, hold(tracker, "b", 1, "a", "c1"));
        assertEquals(List.of("a", "d", "b", "c"), tracker.fifoOrder("b"));
        assertTrue(ticket(tracker, "b", "a").attached());
        assertEquals("with a new deadline", HOLD + GRACE - 1 + HOLD, ticket(tracker, "b", "a").deadlineNanos());

        // No settle ran since d's grace ended, so its hold finds the grace over and d joins the tail.
        clock.set(HOLD + GRACE);
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "d", "c4"));
        assertEquals(List.of("a", "b", "c", "d"), tracker.fifoOrder("b"));

        release(tracker, "b", "running");
        release(tracker, "b", "a");
        release(tracker, "b", "b");
        release(tracker, "b", "c");
        assertEquals(List.of("a GRANTED", "b GRANTED", "c GRANTED", "d GRANTED"), takeAnswers());
    }

    // A pop never grants a ticket whose task is cancelled or whose coordinator left the membership.
    public void testPopsRemoveTicketsWhoseTaskIsCancelled() {
        assertTrue(probe(tracker, "b", 1, "running"));
        final TestHolder cancelled = TestHolder.remote("a");
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "a", "c1", cancelled, TTL));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "b", "c2"));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "c", "c3"));
        cancelled.cancelled = true;
        view.member("c2", false);
        release(tracker, "b", "running");
        assertEquals("both are answered, never granted", List.of("a CANCELLED", "b CANCELLED", "c GRANTED"), takeAnswers());
        assertEquals(Set.of("c"), tracker.bucketState("b").permits().keySet());
    }

    public void testReleaseOfAHeldTicketCancelsIt() {
        assertTrue(probe(tracker, "b", 1, "running"));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "a", "c1"));
        assertEquals(ReleaseResult.TICKET, release(tracker, "b", "a"));
        assertEquals(List.of("a CANCELLED"), takeAnswers());
        assertEquals(List.of(), tracker.fifoOrder("b"));
        assertEquals("its tombstone refuses a re-send it overtook", HoldDecision.CANCELLED, hold(tracker, "b", 1, "a", "c1"));
        assertEquals(List.of(), tracker.fifoOrder("b"));

        // A detached ticket has no holder to answer.
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "d", "c1"));
        assertEquals(List.of("d EXPIRED"), settleAt(tracker, "b", HOLD));
        assertEquals(ReleaseResult.TICKET, release(tracker, "b", "d"));
        assertEquals(List.of(), takeAnswers());
        assertEquals("a re-attach after its release is refused", HoldDecision.CANCELLED, hold(tracker, "b", 1, "d", "c1"));
        assertEquals(1, tracker.inFlight("b"));
    }

    public void testTombstonesExpireAndAreBoundedPerBucket() {
        final SharedThrottleTracker tracker = tracker(new Limits(HOLD, MARGIN, GRACE, TOMBSTONE_TTL, FIRST_CHECK, 8, 3));
        view.liveLimit(5);
        for (int i = 1; i <= 4; i++) {
            clock.set(10 * i);
            assertEquals(ReleaseResult.TOMBSTONED, release(tracker, "b", "t" + i));
        }
        assertFalse("the oldest is evicted beyond the bound", tracker.isTombstoned("b", "t1"));
        assertEquals(List.of("t2", "t3", "t4"), List.copyOf(tracker.bucketState("b").tombstones().keySet()));
        assertTrue("an evicted id is no longer refused", probe(tracker, "b", 5, "t1"));
        final TestHolder longTimeout = new TestHolder("long", 3 * TOMBSTONE_TTL);
        assertEquals(HoldDecision.GRANTED, hold(tracker, "b", 5, "long", "c1", longTimeout, TTL));

        // A repeated RELEASE refreshes its tombstone, for the fixed TTL whatever requester timeout a hold carried.
        clock.set(45);
        release(tracker, "b", "t2");
        assertEquals(List.of("t3", "t4", "t2"), List.copyOf(tracker.bucketState("b").tombstones().keySet()));
        assertEquals(45 + TOMBSTONE_TTL, (long) tracker.bucketState("b").tombstones().get("t2"));

        clock.set(30 + TOMBSTONE_TTL - 1);
        assertEquals(HoldDecision.CANCELLED, hold(tracker, "b", 5, "t3", "c1"));
        clock.set(30 + TOMBSTONE_TTL);
        assertEquals("an expired tombstone refuses nothing", HoldDecision.GRANTED, hold(tracker, "b", 5, "t3", "c1"));
        assertEquals(List.of("t4", "t2"), List.copyOf(tracker.bucketState("b").tombstones().keySet()));
        clock.set(40 + TOMBSTONE_TTL);
        assertTrue(probe(tracker, "b", 5, "t4"));
        assertFalse("a tombstoned id is refused while the bucket has room", probe(tracker, "b", 5, "t2"));
    }

    // A bucket whose purge throws is logged and skipped, and the purge still reaches every other bucket.
    public void testReleaseAllFromSkipsABucketWhosePurgeFails() {
        assertTrue(probe(tracker, "first", 1, "p1", "gone"));
        assertTrue(probe(tracker, "second", 1, "p2", "gone"));
        // A departed set whose first lookup throws stands in for a purge that fails in whichever bucket it visits first.
        final AtomicBoolean failed = new AtomicBoolean();
        final Set<String> departed = new HashSet<>(Set.of("gone")) {
            @Override
            public boolean contains(Object coordinatorId) {
                if (failed.compareAndSet(false, true)) {
                    throw new IllegalStateException("simulated purge failure");
                }
                return super.contains(coordinatorId);
            }
        };
        tracker.releaseAllFrom(departed, answers);
        assertTrue(failed.get());
        // Each bucket held one permit, so exactly one is left, the failed bucket's.
        assertEquals("the purge reached the other bucket", 1, tracker.inFlight("first") + tracker.inFlight("second"));
    }

    public void testReleaseAllFromDropsTicketsAndTheNextSettlePopsOncePerFreedSlot() {
        view.liveLimit(3);
        view.liveLimit("c", 1);
        view.liveLimit("d", 1);
        assertTrue(probe(tracker, "b", 3, "gone-1", "gone"));
        assertTrue(probe(tracker, "b", 3, "live-1", "live"));
        assertTrue(probe(tracker, "b", 3, "other-1", "other-live"));
        assertTrue(probe(tracker, "c", 1, "gone-2", "gone"));
        assertTrue(probe(tracker, "d", 1, "other-gone", "also-gone"));
        assertFalse("precondition: b is full", probe(tracker, "b", 3, "x", "live"));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 3, "gone-detached", "gone"));
        clock.set(500);
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 3, "gone-ticket", "gone"));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 3, "l1", "live"));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 3, "l2", "live"));
        assertEquals(List.of("gone-detached EXPIRED"), settleAt(tracker, "b", HOLD));

        tracker.releaseAllFrom(Set.of(), answers);
        assertEquals("an empty purge changes nothing", 3, tracker.inFlight("b"));
        tracker.releaseAllFrom(Set.of("gone", "also-gone"), answers);
        assertEquals("an attached ticket of a departed coordinator is answered", List.of("gone-ticket CANCELLED"), takeAnswers());
        assertEquals("its detached one is dropped", List.of("l1", "l2"), tracker.fifoOrder("b"));
        assertEquals("b keeps the permits of coordinators still present", 2, tracker.inFlight("b"));
        assertEquals(0, tracker.inFlight("c"));
        assertEquals(0, tracker.inFlight("d"));
        assertEquals("emptied buckets are dropped", 1, tracker.activeBuckets());

        // The purge pops nothing. The settle after the ring swap gives each freed slot to the FIFO head.
        assertEquals(List.of("l1 GRANTED"), settle(tracker, "b"));
        assertEquals(3, tracker.inFlight("b"));
        assertEquals(List.of("l2"), tracker.fifoOrder("b"));
    }

    public void testBucketEntryLivesWhileItHoldsPermitsTicketsOrTombstones() {
        assertTrue(probe(tracker, "b", 1, "l1"));
        assertEquals(1, tracker.activeBuckets());
        assertEquals("permits alone need no settle", Set.of(), tracker.bucketsToSettle());
        release(tracker, "b", "l1");
        assertEquals("a removed permit leaves no tombstone, so the entry goes", 0, tracker.activeBuckets());

        // Tickets alone keep it, through a sweep too, whose expiry scan finds the released permit gone.
        assertTrue(probe(tracker, "b", 1, "l2", COORD, 42, 100));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "t", "c1"));
        view.owns("b", false);
        release(tracker, "b", "l2");
        clock.set(100);
        tracker.sweepExpired();
        assertEquals(List.of(), checks);
        assertEquals(0, tracker.inFlight("b"));
        assertEquals(1, tracker.activeBuckets());
        assertEquals(Set.of("b"), tracker.bucketsToSettle());
        assertEquals(List.of("t NOT_OWNER"), settle(tracker, "b"));
        assertEquals(0, tracker.activeBuckets());
        assertEquals(Set.of(), tracker.bucketsToSettle());

        // Tombstones alone keep it, through a sweep too.
        release(tracker, "b", "unknown");
        assertEquals(1, tracker.activeBuckets());
        assertEquals(Set.of("b"), tracker.bucketsToSettle());
        clock.set(100 + TOMBSTONE_TTL - 1);
        tracker.sweepExpired();
        tracker.settle("b", view, answers);
        assertEquals(1, tracker.activeBuckets());
        clock.set(100 + TOMBSTONE_TTL);
        tracker.settle("b", view, answers);
        assertEquals("the settle prunes expired tombstones even on a bucket it does not own", 0, tracker.activeBuckets());
        assertEquals(Set.of(), tracker.bucketsToSettle());
    }

    public void testHoldOnAFullBucketScansForExpiredPermits() {
        assertTrue(probe(tracker, "b", 1, "leaked", COORD, 42, 100));
        clock.set(100);
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "a", "c1"));
        assertEquals("the hold found the expired permit without the sweep", 1, checks.size());
        assertEquals("leaked", checks.get(0).permitId);
        completeCheck(tracker, checks.get(0), false);
        assertEquals(List.of("a GRANTED"), takeAnswers());

        // A re-attach on a full bucket scans too.
        checks.clear();
        final long base = clock.get();
        assertTrue(probe(tracker, "r", 1, "leaked", COORD, 42, HOLD + 50));
        assertEquals(HoldDecision.HELD, hold(tracker, "r", 1, "x", "c1"));
        assertEquals(List.of("x EXPIRED"), settleAt(tracker, "r", base + HOLD));
        assertEquals(List.of(), checks);
        clock.set(base + HOLD + 50);
        assertEquals(HoldDecision.HELD, hold(tracker, "r", 1, "x", "c1"));
        assertEquals(1, checks.size());
        assertEquals("r", checks.get(0).bucketKey);
    }

    public void testHoldsBeyondThePerCoordinatorCapAreDenied() {
        final SharedThrottleTracker tracker = tracker(new Limits(HOLD, MARGIN, GRACE, TOMBSTONE_TTL, FIRST_CHECK, 2, 1_000));
        assertTrue(probe(tracker, "b", 1, "running"));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "a", "c1"));
        clock.set(500);
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "b", "c1"));
        assertEquals("a third attached ticket of one incarnation", HoldDecision.DENIED, hold(tracker, "b", 1, "c", "c1"));
        assertEquals("another incarnation has its own cap", HoldDecision.HELD, hold(tracker, "b", 1, "d", "c2"));

        // A re-attach counts against the cap too, and a denied one drops its detached ticket.
        assertEquals(List.of("a EXPIRED"), settleAt(tracker, "b", HOLD));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "e", "c1"));
        assertEquals(HoldDecision.DENIED, hold(tracker, "b", 1, "a", "c1"));
        assertEquals(List.of("b", "d", "e"), tracker.fifoOrder("b"));
        assertEquals(Map.of("c1", 2, "c2", 1), tracker.bucketState("b").counters().attachedByCoordinator());
    }

    public void testAnAttachedDuplicatePermitIdIsDenied() {
        assertTrue(probe(tracker, "b", 1, "running"));
        final TestHolder original = TestHolder.remote("a");
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "a", "c1", original, TTL));
        assertEquals("a duplicate of an attached ticket", HoldDecision.DENIED, hold(tracker, "b", 1, "a", "c1"));
        assertEquals("from another incarnation too", HoldDecision.DENIED, hold(tracker, "b", 1, "a", "c2"));
        assertEquals("a hold with the id of a recorded permit", HoldDecision.DENIED, hold(tracker, "b", 1, "running", "c1"));
        assertEquals(List.of("a"), tracker.fifoOrder("b"));
        assertEquals(1, tracker.inFlight("b"));
        assertEquals(List.of(), takeAnswers());

        release(tracker, "b", "running");
        assertSame("the original ticket is the one granted", original, answers.get(0).holder());
        assertEquals(List.of("a GRANTED"), takeAnswers());
        // With no ticket attached and room under its limit, only the id check refuses a probe with a recorded id.
        assertFalse(probe(tracker, "b", 2, "a"));
        assertEquals(1, tracker.inFlight("b"));
    }

    public void testPoppedPermitIsCheckedByPermitIdWithATtlFromThePop() {
        final long ttl = 5_000;
        assertTrue(probe(tracker, "b", 1, "running"));
        final TestHolder head = TestHolder.remote("a");
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "a", "c1", head, ttl));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "next", "c2", TestHolder.local("next"), TTL));
        clock.set(200);
        assertEquals(ReleaseResult.PERMIT, release(tracker, "b", "running"));
        assertSame("the release's compute pops the FIFO head", head, answers.get(0).holder());
        assertEquals(List.of("a GRANTED"), takeAnswers());
        assertEquals(List.of("next"), tracker.fifoOrder("b"));
        final Permit popped = tracker.bucketState("b").permits().get("a");
        assertEquals("the first check comes sooner than the TTL", 200 + FIRST_CHECK, popped.expiresAt());
        assertEquals("the full TTL is kept for renewals", ttl, popped.ttlNanos());
        assertEquals(TICKET_TASK_ID, popped.coordinatorTaskId());

        clock.set(200 + FIRST_CHECK - 1);
        tracker.sweepExpired();
        assertEquals(List.of(), checks);
        clock.set(200 + FIRST_CHECK);
        tracker.sweepExpired();
        assertEquals(1, checks.size());
        assertTrue("checked by permit id", checks.get(0).byPermitId());
        assertEquals("c1", checks.get(0).coordinatorId());
        assertEquals(TICKET_TASK_ID, checks.get(0).coordinatorTaskId());
        completeCheck(tracker, checks.get(0), true);
        assertEquals("an admitted permit renews", 1, tracker.inFlight("b"));

        // An active check renews for the full TTL, and every renewal keeps the check by permit id.
        final long renewedAt = 200 + FIRST_CHECK;
        clock.set(renewedAt + ttl - 1);
        tracker.sweepExpired();
        assertEquals(1, checks.size());
        clock.set(renewedAt + ttl);
        tracker.sweepExpired();
        assertEquals(2, checks.size());
        assertTrue(checks.get(1).byPermitId());
        tracker.renewForRetry(checks.get(1), 10);
        clock.set(renewedAt + ttl + 10);
        tracker.sweepExpired();
        assertEquals(3, checks.size());
        assertTrue(checks.get(2).byPermitId());
        completeCheck(tracker, checks.get(2), false);
        assertEquals("a permit its coordinator does not know is freed", List.of("next GRANTED"), takeAnswers());
        assertEquals(Set.of("next"), tracker.bucketState("b").permits().keySet());
    }

    // A probe's permit is checked by its task id, whatever the id. Only a ticket's permit is checked by permit id, first
    // at the earlier of the first check and its TTL.
    public void testProbePermitIsCheckedByTaskIdAndATicketPermitNoLaterThanItsTtl() {
        view.liveLimit(3);
        clock.set(7);
        assertTrue(probe(tracker, "b", 3, "negative", "c1", TICKET_TASK_ID, TTL));
        assertTrue(probe(tracker, "b", 3, "search", "c1", 42, TTL));
        assertEquals(HoldDecision.GRANTED, hold(tracker, "b", 3, "short", "c1", TestHolder.remote("short"), FIRST_CHECK / 2));
        final Map<String, Permit> permits = tracker.bucketState("b").permits();
        assertFalse(permits.get("negative").byPermitId());
        assertEquals(7 + TTL, permits.get("negative").expiresAt());
        assertFalse(permits.get("search").byPermitId());
        assertEquals(7 + TTL, permits.get("search").expiresAt());
        assertTrue(permits.get("short").byPermitId());
        assertEquals(TICKET_TASK_ID, permits.get("short").coordinatorTaskId());
        assertEquals("a TTL shorter than the first check is kept", 7 + FIRST_CHECK / 2, permits.get("short").expiresAt());
    }

    public void testNonOwnerViewNeverPopsAndSettleAnswersNotOwner() {
        assertTrue(probe(tracker, "b", 1, "running"));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "a", "c1"));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "b", "c2"));
        view.owns("b", false);
        assertEquals(ReleaseResult.PERMIT, release(tracker, "b", "running"));
        assertEquals("a former owner pops nothing", List.of(), takeAnswers());
        assertEquals(0, tracker.inFlight("b"));
        assertEquals(List.of("a NOT_OWNER", "b NOT_OWNER"), settle(tracker, "b"));
        assertEquals(List.of(), tracker.fifoOrder("b"));

        assertEquals("a hold that lands after the swap", HoldDecision.NOT_OWNER, hold(tracker, "b", 1, "c", "c1"));
        assertEquals(0, tracker.activeBuckets());
        view.ringInitialized(false);
        assertEquals("a joining node answers by the probe rule", HoldDecision.GRANTED, hold(tracker, "b", 1, "d", "c1"));
        assertEquals(List.of(), tracker.fifoOrder("b"));
    }

    public void testUnholdableBucketHasItsTicketsAnsweredDenied() {
        assertTrue(probe(tracker, "b", 1, "running"));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "detached", "c1"));
        clock.set(500);
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "a", "c2"));
        assertEquals(List.of("detached EXPIRED"), settleAt(tracker, "b", HOLD));

        view.holdable("b", false);
        assertEquals("a hold with the id of an attached ticket", HoldDecision.DENIED, hold(tracker, "b", 1, "a", "c2"));
        assertEquals(List.of("a DENIED"), settle(tracker, "b"));
        assertEquals("detached tickets go too", List.of(), tracker.fifoOrder("b"));
        assertEquals("a hold on a full bucket is answered at once", HoldDecision.DENIED, hold(tracker, "b", 1, "c", "c1"));
        release(tracker, "b", "running");
        assertEquals("and by the probe rule once there is room", HoldDecision.GRANTED, hold(tracker, "b", 1, "d", "c1"));
        assertTrue(tracker.bucketState("b").permits().get("d").byPermitId());

        // An unset live limit makes the bucket unholdable, and the probe rule uses the hold's own limit.
        view.liveLimit("unset", WorkloadGroupThrottleSettings.UNSET_LIMIT);
        assertEquals(HoldDecision.GRANTED, hold(tracker, "unset", 2, "u1", "c1"));
        assertEquals(HoldDecision.GRANTED, hold(tracker, "unset", 2, "u2", "c1"));
        assertEquals(HoldDecision.DENIED, hold(tracker, "unset", 2, "u3", "c1"));
        assertEquals(List.of(), tracker.fifoOrder("unset"));

        // A coordinator that left the membership loses its detached ticket when it re-attaches, and its holds are answered
        // by the probe rule.
        assertTrue(probe(tracker, "m", 1, "m-running"));
        assertEquals(HoldDecision.HELD, hold(tracker, "m", 1, "m-a", "c3"));
        assertEquals(List.of("m-a EXPIRED"), settleAt(tracker, "m", 2 * HOLD));
        view.member("c3", false);
        assertEquals(HoldDecision.DENIED, hold(tracker, "m", 1, "m-a", "c3"));
        assertEquals(List.of(), tracker.fifoOrder("m"));
        release(tracker, "m", "m-running");
        assertEquals(HoldDecision.GRANTED, hold(tracker, "m", 1, "m-b", "c3"));
        assertEquals("never held", HoldDecision.DENIED, hold(tracker, "m", 1, "m-c", "c3"));
        assertEquals(List.of(), tracker.fifoOrder("m"));
    }

    // A settle drops the tickets of cancelled tasks and of non-members, also on a bucket that stays full, where no pop would
    // take them. It pops before it expires.
    public void testSettleRemovesTicketsWhoseRequesterIsGoneAndGrantsBeforeExpiring() {
        assertTrue(probe(tracker, "b", 1, "running"));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "d", "c4"));
        clock.set(500);
        final TestHolder cancelled = TestHolder.remote("a");
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "a", "c1", cancelled, TTL));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "b", "c2"));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "c", "c3"));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "e", "c5"));
        assertEquals(List.of("d EXPIRED"), settleAt(tracker, "b", HOLD));
        cancelled.cancelled = true;
        view.member("c2", false);
        view.member("c4", false);
        assertEquals("the bucket is still full", List.of("a CANCELLED", "b CANCELLED"), settle(tracker, "b"));
        assertEquals("the non-member's detached ticket is dropped within its grace", List.of("c", "e"), tracker.fifoOrder("b"));

        view.liveLimit(2);
        final List<String> answered = settleAt(tracker, "b", 500 + HOLD);
        assertEquals("the pop into the raised limit comes before the deadlines", List.of("c GRANTED", "e EXPIRED"), answered);
    }

    // The owner answers EXPIRED before its requester gives up.
    public void testHoldDeadlineEndsBeforeTheRequesterTimeoutLessTheJitter() {
        assertTrue(probe(tracker, "b", 1, "running"));
        clock.set(10);
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "long", "c1", new TestHolder("long", 100 * HOLD), TTL));
        assertEquals("a long requester timeout leaves the full deadline", 10 + HOLD, ticket(tracker, "b", "long").deadlineNanos());

        jitter.set(300);
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "jittered", "c2", new TestHolder("jittered", 100 * HOLD), TTL));
        assertEquals(10 + HOLD - 300, ticket(tracker, "b", "jittered").deadlineNanos());

        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "short", "c3", new TestHolder("short", 600), TTL));
        assertEquals("the margin before a short requester timeout", 10 + 600 - MARGIN - 300, ticket(tracker, "b", "short").deadlineNanos());

        jitter.set(10 * HOLD);
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "clamped", "c4", new TestHolder("clamped", 100 * HOLD), TTL));
        assertEquals("jitter never moves a deadline into the past", 10, ticket(tracker, "b", "clamped").deadlineNanos());

        jitter.set(0);
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "tiny", "c5", new TestHolder("tiny", MARGIN), TTL));
        assertEquals("no time is left within the margin", 10, ticket(tracker, "b", "tiny").deadlineNanos());

        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "local", "c6", TestHolder.local("local"), TTL));
        final List<String> expired = settleAt(tracker, "b", Long.MAX_VALUE / 2);
        assertEquals(List.of("long EXPIRED", "jittered EXPIRED", "short EXPIRED", "clamped EXPIRED", "tiny EXPIRED"), expired);
        assertTrue("a local ticket never expires", ticket(tracker, "b", "local").attached());
    }

    // A full bucket with an attached ticket scans its permits only once the earliest of them can have expired, in a settle
    // and in a hold alike, and a scan resets that bound.
    public void testScansOfAFullBucketWaitForItsEarliestExpiry() {
        assertTrue(probe(tracker, "b", 1, "p", COORD, 42, 100));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "t", "c1", TestHolder.local("t"), TTL));
        for (int i = 0; i < 3; i++) {
            tracker.settle("b", view, answers);
        }
        assertEquals("nothing can have expired yet", 0, tracker.pruneScanCount());
        clock.set(100);
        tracker.settle("b", view, answers);
        assertEquals(1, tracker.pruneScanCount());
        assertEquals(1, checks.size());
        assertEquals("p", checks.get(0).permitId);
        tracker.settle("b", view, answers);
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "u", "c2", TestHolder.local("u"), TTL));
        assertEquals("the pending check needs no other scan", 1, tracker.pruneScanCount());
        assertEquals(1, checks.size());
    }

    // A hold reads its jitter before its compute, so a jitter supplier that throws leaves no ticket half attached.
    public void testHoldWhoseJitterThrowsLeavesNoTicket() {
        final SharedThrottleTracker tracker = new SharedThrottleTracker(clock::get, checks::addAll, LIMITS, () -> {
            throw new IllegalStateException("simulated jitter failure");
        });
        assertTrue(probe(tracker, "b", 1, "running"));
        expectThrows(IllegalStateException.class, () -> hold(tracker, "b", 1, "a", "c1"));
        assertEquals(List.of(), tracker.fifoOrder("b"));
        assertEquals(0, tracker.attachedTickets("b"));
        assertEquals(ReleaseResult.PERMIT, release(tracker, "b", "running"));
        assertEquals(List.of(), takeAnswers());
    }

    // Stop drains every bucket's tickets.
    public void testDrainAllAnswersEveryAttachedTicketOnce() {
        assertTrue(probe(tracker, "b", 1, "running"));
        assertTrue(probe(tracker, "c", 1, "running"));
        assertEquals(HoldDecision.HELD, hold(tracker, "b", 1, "a", "c1"));
        assertEquals(HoldDecision.HELD, hold(tracker, "c", 1, "b", "c2", TestHolder.local("b"), TTL));
        release(tracker, "c", "gone");

        tracker.drainAll(TicketOutcome.NOT_OWNER, answers);
        assertEquals(List.of("a NOT_OWNER", "b NOT_OWNER"), takeAnswers().stream().sorted().toList());
        assertEquals(0, tracker.attachedTickets("b"));
        tracker.drainAll(TicketOutcome.NOT_OWNER, answers);
        assertEquals(List.of(), takeAnswers());
        assertEquals(List.of(), tracker.fifoOrder("b"));
        assertEquals("permits stay", 1, tracker.inFlight("b"));
        assertTrue("and tombstones", tracker.isTombstoned("c", "gone"));
    }

    public void testReleaseWithoutAnAttachedTicketNeverReadsTheLiveLimit() {
        view.liveLimit(2);
        assertTrue(probe(tracker, "b", 2, "p1"));
        assertTrue(probe(tracker, "b", 2, "p2"));
        view.ownsReads.set(0);
        view.liveLimitReads.set(0);
        release(tracker, "b", "p1");
        assertTrue(probe(tracker, "b", 2, "p3"));
        release(tracker, "b", "unknown");
        assertEquals("no ring lookup without an attached ticket", 0, view.ownsReads.get());
        assertEquals("no live limit read without an attached ticket", 0, view.liveLimitReads.get());

        assertEquals(HoldDecision.HELD, hold(tracker, "b", 2, "t", "c1"));
        view.ownsReads.set(0);
        view.liveLimitReads.set(0);
        release(tracker, "b", "p2");
        assertEquals(List.of("t GRANTED"), takeAnswers());
        assertEquals(1, view.ownsReads.get());
        assertEquals(1, view.liveLimitReads.get());
    }

    private SharedThrottleTracker tracker(Limits limits) {
        return new SharedThrottleTracker(clock::get, checks::addAll, limits, jitter::get);
    }

    // Settles the bucket at the given time and returns its answers, as takeAnswers does.
    private List<String> settleAt(SharedThrottleTracker tracker, String bucketKey, long now) {
        clock.set(now);
        return settle(tracker, bucketKey);
    }

    private List<String> settle(SharedThrottleTracker tracker, String bucketKey) {
        tracker.settle(bucketKey, view, answers);
        return takeAnswers();
    }

    private ReleaseResult release(SharedThrottleTracker tracker, String bucketKey, String permitId) {
        return tracker.release(bucketKey, permitId, view, answers);
    }

    private void completeCheck(SharedThrottleTracker tracker, ExpiredPermit expired, boolean active) {
        tracker.completeCheck(expired, active, view, answers);
    }

    // A probe through the test's view, whose compute pops tickets.
    private boolean probe(SharedThrottleTracker tracker, String bucketKey, int sharedLimit, String permitId) {
        return probe(tracker, bucketKey, sharedLimit, permitId, COORD);
    }

    private boolean probe(SharedThrottleTracker tracker, String bucketKey, int sharedLimit, String permitId, String coordinatorId) {
        return probe(tracker, bucketKey, sharedLimit, permitId, coordinatorId, 42, TTL);
    }

    private boolean probe(SharedThrottleTracker tracker, String key, int limit, String id, String coordinator, long taskId, long ttl) {
        return tracker.tryAcquire(request(key, limit, id, ttl, coordinator, taskId), view, answers);
    }

    private HoldDecision hold(SharedThrottleTracker tracker, String bucketKey, int sharedLimit, String permitId, String coordinatorId) {
        return hold(tracker, bucketKey, sharedLimit, permitId, coordinatorId, TestHolder.remote(permitId), TTL);
    }

    private HoldDecision hold(
        SharedThrottleTracker tracker,
        String bucketKey,
        int sharedLimit,
        String permitId,
        String coordinatorId,
        TestHolder holder,
        long ttlNanos
    ) {
        return tracker.hold(request(bucketKey, sharedLimit, permitId, ttlNanos, coordinatorId, TICKET_TASK_ID), holder, view, answers);
    }

    private static TicketState ticket(SharedThrottleTracker tracker, String bucketKey, String permitId) {
        return tracker.bucketState(bucketKey).fifo().stream().filter(t -> t.permitId().equals(permitId)).findFirst().orElseThrow();
    }

    // The answers so far as "permitId OUTCOME", in order, and clears them.
    private List<String> takeAnswers() {
        final List<String> taken = answers.stream().map(answer -> answer.permitId() + " " + answer.outcome()).toList();
        answers.clear();
        return taken;
    }
}
