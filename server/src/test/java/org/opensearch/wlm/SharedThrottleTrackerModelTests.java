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
import org.opensearch.wlm.SharedThrottleTracker.BucketState;
import org.opensearch.wlm.SharedThrottleTracker.ExpiredPermit;
import org.opensearch.wlm.SharedThrottleTracker.HoldDecision;
import org.opensearch.wlm.SharedThrottleTracker.Limits;
import org.opensearch.wlm.SharedThrottleTracker.Permit;
import org.opensearch.wlm.SharedThrottleTracker.ReleaseResult;
import org.opensearch.wlm.SharedThrottleTracker.TicketAnswer;
import org.opensearch.wlm.SharedThrottleTracker.TicketOutcome;
import org.opensearch.wlm.SharedThrottleTracker.TicketState;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import static org.opensearch.wlm.SharedThrottleTestPermits.request;
import static org.opensearch.wlm.SharedThrottleTracker.NO_REPLY_TIMEOUT;
import static org.opensearch.wlm.SharedThrottleTracker.TICKET_TASK_ID;

/**
 * Drives the owner tracker with seeded random operations and compares it with a plain reference model after every step.
 * The model re-derives every decision from the design with plain lists, so it shares the tracker's rules but not its
 * code. O3 and O7 are also checked after every step without the model.
 */
public class SharedThrottleTrackerModelTests extends OpenSearchTestCase {

    private static final long SECOND = TimeUnit.SECONDS.toNanos(1);
    // Small bounds, so tickets expire, re-attach and reach the cap, and tombstones are evicted, within one run.
    private static final long HOLD = 10 * SECOND;
    private static final long MARGIN = 3 * SECOND;
    private static final long GRACE = 5 * SECOND;
    private static final long TOMBSTONE_TTL = 20 * SECOND;
    private static final long FIRST_CHECK = 15 * SECOND;
    private static final int MAX_HELD = 2;
    private static final int MAX_TOMBSTONES = 4;
    private static final Limits LIMITS = new Limits(HOLD, MARGIN, GRACE, TOMBSTONE_TTL, FIRST_CHECK, MAX_HELD, MAX_TOMBSTONES);
    private static final long PERMIT_TTL = 40 * SECOND;
    private static final long RETRY_TTL = 5 * SECOND;
    private static final long MAX_JITTER = 3 * SECOND;
    // Remote requester timeouts. With the margin, the two shorter ones end a hold before the full deadline.
    private static final long[] REPLY_TIMEOUTS = { 4 * SECOND, 12 * SECOND, 30 * SECOND };
    private static final List<String> BUCKETS = List.of("b0", "b1");
    // "local" is the owner's own coordinator, whose tickets never expire and which never leaves the membership.
    private static final List<String> COORDINATORS = List.of("local", "c1", "c2", "c3");
    private static final int UNSET = WorkloadGroupThrottleSettings.UNSET_LIMIT;

    public void testSeededOperationsMatchTheReferenceModel() {
        final int runs = scaledRandomIntBetween(50, 300);
        for (int run = 0; run < runs; run++) {
            new Run(new Random(random().nextLong()), run).execute(randomIntBetween(200, 1000));
        }
    }

    // The threads run fixed scripts, so only the interleaving varies, and every assertion holds for any interleaving.
    public void testConcurrentOperationsKeepTheInvariants() throws Exception {
        final int limit = 3;
        final int threads = 8;
        final int operationsPerThread = 625;
        final long step = 50;
        final AtomicLong clock = new AtomicLong();
        final SharedThrottleTracker tracker = new SharedThrottleTracker(
            clock::get,
            expired -> {},
            new Limits(1_000, 100, 500, 2_000, 600, 8, 1_000),
            () -> 0L
        );
        final TestOwnerView view = new TestOwnerView(limit);
        final String[] buckets = { "x", "y" };
        final Map<TestHolder, AtomicInteger> answered = new ConcurrentHashMap<>();
        final Map<TestHolder, Integer> coordinatorOf = new ConcurrentHashMap<>();
        final Queue<String[]> granted = new ConcurrentLinkedQueue<>();
        final List<Queue<String[]>> expiredByCoordinator = Stream.<Queue<String[]>>generate(ConcurrentLinkedQueue::new).limit(4).toList();
        final AtomicInteger grants = new AtomicInteger();
        final AtomicInteger releasedPermits = new AtomicInteger();
        final AtomicBoolean overLimit = new AtomicBoolean();
        final AtomicInteger workersLeft = new AtomicInteger(threads);
        final CountDownLatch start = new CountDownLatch(1);

        final class Delivery {
            void recordGrant(String bucket, String permitId) {
                grants.incrementAndGet();
                granted.add(new String[] { bucket, permitId });
            }

            // Registers the holder before the tracker sees it, since the settler can answer it first. Returns it if held.
            TestHolder hold(String bucket, String permitId, int coordinator, List<TicketAnswer> answers) {
                final TestHolder holder = new TestHolder(permitId, 30_000);
                answered.put(holder, new AtomicInteger());
                coordinatorOf.put(holder, coordinator);
                final HoldDecision decision = tracker.hold(
                    request(bucket, limit, permitId, Long.MAX_VALUE / 4, "c" + coordinator, TICKET_TASK_ID),
                    holder,
                    view,
                    answers
                );
                if (decision == HoldDecision.HELD) {
                    return holder;
                }
                answered.get(holder).incrementAndGet();
                if (decision == HoldDecision.GRANTED) {
                    recordGrant(bucket, permitId);
                }
                return null;
            }

            void deliver(List<TicketAnswer> answers) {
                for (TicketAnswer answer : answers) {
                    final TestHolder holder = (TestHolder) answer.holder();
                    answered.get(holder).incrementAndGet();
                    if (answer.outcome() == TicketOutcome.GRANTED) {
                        recordGrant(answer.bucketKey(), answer.permitId());
                    } else if (answer.outcome() == TicketOutcome.EXPIRED) {
                        expiredByCoordinator.get(coordinatorOf.get(holder)).add(new String[] { answer.bucketKey(), answer.permitId() });
                    }
                }
                answers.clear();
                for (String bucket : buckets) {
                    if (tracker.inFlight(bucket) > limit) {
                        overLimit.set(true);
                    }
                }
            }
        }
        final Delivery delivery = new Delivery();
        record Held(String bucket, String permitId, TestHolder holder) {
        }

        final Thread[] workers = new Thread[threads];
        for (int t = 0; t < threads; t++) {
            final int thread = t;
            final int coordinatorIndex = thread % 4;
            final String coordinator = "c" + coordinatorIndex;
            workers[t] = new Thread(() -> {
                final List<TicketAnswer> answers = new ArrayList<>();
                final List<Held> ownHeld = new ArrayList<>();
                try {
                    start.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                try {
                    for (int op = 0; op < operationsPerThread; op++) {
                        final String bucket = buckets[(thread + op) % 2];
                        switch ((thread * 7 + op) % 6) {
                            case 0, 3 -> {
                                final String id = "h" + thread + "-" + op;
                                final TestHolder holder = delivery.hold(bucket, id, coordinatorIndex, answers);
                                if (holder != null) {
                                    ownHeld.add(new Held(bucket, id, holder));
                                }
                            }
                            case 1 -> {
                                final String id = "p" + thread + "-" + op;
                                if (tracker.tryAcquire(
                                    request(bucket, limit, id, Long.MAX_VALUE / 4, coordinator, 42 + thread),
                                    view,
                                    answers
                                )) {
                                    delivery.recordGrant(bucket, id);
                                }
                            }
                            case 4 -> {
                                if (ownHeld.isEmpty() == false) {
                                    final Held held = ownHeld.remove(ownHeld.size() - 1);
                                    if ((thread * 7 + op) / 6 % 2 == 0) {
                                        // Its task is cancelled, and a pop or this settle answers it.
                                        held.holder().cancelled = true;
                                        tracker.settle(held.bucket(), view, answers);
                                    } else if (tracker.release(held.bucket(), held.permitId(), view, answers) == ReleaseResult.PERMIT) {
                                        // Its coordinator releases the ticket's id, which cancels it, frees the permit a pop
                                        // recorded for it, or tombstones the id.
                                        releasedPermits.incrementAndGet();
                                    }
                                }
                            }
                            case 5 -> {
                                final String[] expired = expiredByCoordinator.get(coordinatorIndex).poll();
                                if (expired != null) {
                                    delivery.hold(expired[0], expired[1], coordinatorIndex, answers);
                                }
                            }
                            default -> {
                                final String[] permit = granted.poll();
                                if (permit != null && tracker.release(permit[0], permit[1], view, answers) == ReleaseResult.PERMIT) {
                                    releasedPermits.incrementAndGet();
                                }
                            }
                        }
                        delivery.deliver(answers);
                    }
                } finally {
                    workersLeft.decrementAndGet();
                }
            });
            workers[t].start();
        }
        final Thread settler = new Thread(() -> {
            final List<TicketAnswer> answers = new ArrayList<>();
            try {
                start.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            while (workersLeft.get() > 0) {
                clock.addAndGet(step);
                for (String bucket : buckets) {
                    tracker.settle(bucket, view, answers);
                    delivery.deliver(answers);
                }
                Thread.yield();
            }
        });
        settler.start();
        start.countDown();
        for (Thread worker : workers) {
            worker.join();
        }
        settler.join();

        final List<TicketAnswer> answers = new ArrayList<>();
        for (String bucket : buckets) {
            tracker.settle(bucket, view, answers);
            delivery.deliver(answers);
            assertTrue(
                "O2 in bucket " + bucket,
                tracker.attachedTickets(bucket) == 0 || tracker.inFlight(bucket) >= view.liveLimitNow(bucket)
            );
        }
        tracker.drainAll(TicketOutcome.NOT_OWNER, answers);
        delivery.deliver(answers);
        assertFalse("a bucket went over its limit", overLimit.get());
        answered.forEach((holder, count) -> assertEquals("holder " + holder + " answered once", 1, count.get()));
        assertEquals(
            "every grant is released or still recorded",
            grants.get(),
            releasedPermits.get() + tracker.inFlight("x") + tracker.inFlight("y")
        );
        for (String bucket : buckets) {
            assertEquals(List.of(), tracker.fifoOrder(bucket));
        }
    }

    // One seeded run against a fresh tracker, view and model.
    private static final class Run {
        final Random random;
        final int run;
        final AtomicLong clock;
        final TestOwnerView view;
        long nextJitter;
        // The request limit of the step's hold or probe, or UNSET for a step that sends neither.
        int stepLimit;
        final SharedThrottleTracker tracker;
        final Model model;
        final List<ExpiredPermit> emitted = new ArrayList<>();
        final List<PendingCheck> checks = new ArrayList<>();
        // The tracker's answers to the current operation.
        final List<TicketAnswer> answers = new ArrayList<>();
        final Map<TestHolder, Integer> answerCounts = new IdentityHashMap<>();
        final List<TestHolder> holders = new ArrayList<>();
        final List<String[]> ticketIds = new ArrayList<>();
        final List<String> log = new ArrayList<>();
        int nextId;

        Run(Random random, int run) {
            this.random = random;
            this.run = run;
            this.clock = new AtomicLong(random.nextInt(1_000) * SECOND);
            this.view = new TestOwnerView(between(1, 6));
            this.tracker = new SharedThrottleTracker(clock::get, emitted::addAll, LIMITS, () -> nextJitter);
            this.model = new Model(view, clock);
        }

        void execute(int operations) {
            try {
                for (int op = 0; op < operations; op++) {
                    step(op);
                }
                tracker.drainAll(TicketOutcome.NOT_OWNER, answers);
                model.drainAll(TicketOutcome.NOT_OWNER);
                log.add("stop");
                compare(false);
                for (TestHolder holder : holders) {
                    assertEquals("holder " + holder + " answered exactly once", 1, (int) answerCounts.getOrDefault(holder, 0));
                }
            } catch (AssertionError e) {
                final List<String> tail = log.subList(Math.max(0, log.size() - 80), log.size());
                throw new AssertionError("run " + run + " failed, last operations:\n" + String.join("\n", tail), e);
            }
        }

        void step(int op) {
            final int[] before = new int[BUCKETS.size()];
            for (int i = 0; i < before.length; i++) {
                before[i] = tracker.inFlight(BUCKETS.get(i));
            }
            stepLimit = UNSET;
            operate(op);
            // O3 without the model. An owned bucket gains permits only up to the larger of the step's request limit and the
            // live limit, since pops stop at the live limit and a grant at its request's limit.
            for (int i = 0; i < before.length; i++) {
                final String bucket = BUCKETS.get(i);
                final int after = tracker.inFlight(bucket);
                if (after > before[i] && view.ownsNow(bucket)) {
                    assertTrue("O3 in " + bucket, after <= Math.max(stepLimit, view.liveLimitNow(bucket)));
                }
            }
        }

        void operate(int op) {
            final int pick = random.nextInt(100);
            if (pick < 23) {
                holdNew(op);
            } else if (pick < 31) {
                reattach(op);
            } else if (pick < 41) {
                probe(op);
            } else if (pick < 56) {
                releaseOneOf(op, model.permitIds());
            } else if (pick < 60) {
                releaseOneOf(op, Stream.concat(model.tickets(true).stream(), model.tickets(false).stream()).toList());
            } else if (pick < 63) {
                releaseUnknown(op);
            } else if (pick < 72) {
                final long advance = (long) (random.nextDouble() * 30 * SECOND);
                clock.addAndGet(advance);
                log.add(op + " advance " + advance);
                for (String bucket : BUCKETS) {
                    settle(op, bucket);
                }
            } else if (pick < 75) {
                // Time also passes between settles, as it does between the owner's maintenance passes.
                final long advance = (long) (random.nextDouble() * 6 * SECOND);
                clock.addAndGet(advance);
                log.add(op + " advance " + advance + " without a settle");
            } else if (pick < 80) {
                cancel(op);
            } else if (pick < 82) {
                purge(op);
            } else if (pick < 86) {
                sweepAndComplete(op);
            } else if (pick < 90) {
                final String bucket = bucket();
                final int limit = random.nextInt(5) == 0 ? UNSET : between(1, 6);
                view.liveLimit(bucket, limit);
                model.viewChanged(bucket);
                log.add(op + " live " + bucket + " " + limit);
            } else if (pick < 92) {
                if (random.nextInt(4) == 0) {
                    view.ringInitialized(view.ringInitialized() == false);
                    log.add(op + " ringInitialized " + view.ringInitialized());
                } else {
                    final String bucket = bucket();
                    view.owns(bucket, view.ownsNow(bucket) == false);
                    model.viewChanged(bucket);
                    log.add(op + " owns " + bucket + " " + view.ownsNow(bucket));
                }
            } else if (pick < 94) {
                final String bucket = bucket();
                view.holdable(bucket, view.holdableFlag(bucket) == false);
                log.add(op + " holdable " + bucket + " " + view.holdableFlag(bucket));
            } else if (pick < 96) {
                final String coordinator = COORDINATORS.get(between(1, COORDINATORS.size() - 1));
                view.member(coordinator, view.isMember(coordinator) == false);
                log.add(op + " member " + coordinator + " " + view.isMember(coordinator));
            } else {
                settle(op, bucket());
            }
        }

        void holdNew(int op) {
            final String bucket = bucket();
            final String coordinator = COORDINATORS.get(random.nextInt(COORDINATORS.size()));
            hold(op, bucket, "t" + nextId++, coordinator);
        }

        void reattach(int op) {
            final int pick = random.nextInt(100);
            final List<String[]> detached = model.tickets(false);
            final List<String[]> attached = model.tickets(true);
            final String[] chosen;
            if (pick < 70 && detached.isEmpty() == false) {
                chosen = detached.get(random.nextInt(detached.size()));
            } else if (pick < 85 && attached.isEmpty() == false) {
                chosen = attached.get(random.nextInt(attached.size()));
            } else if (ticketIds.isEmpty() == false) {
                chosen = ticketIds.get(random.nextInt(ticketIds.size()));
            } else {
                holdNew(op);
                return;
            }
            final String coordinator = random.nextInt(10) == 0 ? COORDINATORS.get(random.nextInt(COORDINATORS.size())) : chosen[2];
            hold(op, chosen[0], chosen[1], coordinator);
        }

        void hold(int op, String bucket, String permitId, String coordinator) {
            final int limit = requestLimit(bucket);
            stepLimit = limit;
            final TestHolder holder = "local".equals(coordinator)
                ? TestHolder.local("h" + holders.size())
                : new TestHolder("h" + holders.size(), REPLY_TIMEOUTS[random.nextInt(REPLY_TIMEOUTS.length)]);
            holders.add(holder);
            ticketIds.add(new String[] { bucket, permitId, coordinator });
            nextJitter = (long) (random.nextDouble() * MAX_JITTER);
            final HoldDecision decision = tracker.hold(
                request(bucket, limit, permitId, PERMIT_TTL, coordinator, TICKET_TASK_ID),
                holder,
                view,
                answers
            );
            final HoldDecision expected = model.hold(bucket, limit, permitId, coordinator, PERMIT_TTL, holder, nextJitter);
            log.add(op + " hold " + bucket + " " + permitId + " " + coordinator + " limit " + limit + " " + holder + " -> " + decision);
            assertEquals("hold decision", expected, decision);
            if (decision == HoldDecision.HELD) {
                // O7 without the model.
                assertTrue("O7, held in a holdable bucket", view.holdable(bucket));
                assertTrue("O7, held for a member", view.isMember(coordinator));
            } else {
                answered(holder);
            }
            compare(true);
        }

        void probe(int op) {
            final String bucket = bucket();
            final String coordinator = COORDINATORS.get(random.nextInt(COORDINATORS.size()));
            final int limit = requestLimit(bucket);
            stepLimit = limit;
            final String permitId = random.nextInt(10) == 0 ? anyKnownId(bucket) : "p" + nextId++;
            final long taskId = between(1, 1_000);
            final boolean granted = tracker.tryAcquire(request(bucket, limit, permitId, PERMIT_TTL, coordinator, taskId), view, answers);
            log.add(op + " probe " + bucket + " " + permitId + " task " + taskId + " limit " + limit + " -> " + granted);
            assertEquals("probe", model.probe(bucket, limit, permitId, coordinator, taskId, PERMIT_TTL), granted);
            compare(true);
        }

        // Releases one of the {bucket, id} candidates, or an unknown id when there is none.
        void releaseOneOf(int op, List<String[]> candidates) {
            if (candidates.isEmpty()) {
                releaseUnknown(op);
                return;
            }
            final String[] chosen = candidates.get(random.nextInt(candidates.size()));
            release(op, chosen[0], chosen[1]);
        }

        void releaseUnknown(int op) {
            final String bucket = bucket();
            release(op, bucket, random.nextInt(3) == 0 ? anyKnownId(bucket) : "u" + nextId++);
        }

        void release(int op, String bucket, String permitId) {
            final ReleaseResult result = tracker.release(bucket, permitId, view, answers);
            log.add(op + " release " + bucket + " " + permitId + " -> " + result);
            assertEquals("release", model.release(bucket, permitId), result);
            compare(true);
        }

        void settle(int op, String bucket) {
            tracker.settle(bucket, view, answers);
            model.settle(bucket);
            log.add(op + " settle " + bucket + " at " + clock.get() + " -> " + render(answers));
            compare(true);
        }

        // Cancels an attached ticket's task. Nothing changes until a pop or a settle answers it.
        void cancel(int op) {
            final List<String[]> attached = model.tickets(true);
            if (attached.isEmpty()) {
                return;
            }
            final String[] chosen = attached.get(random.nextInt(attached.size()));
            final TestHolder holder = model.holderOf(chosen[0], chosen[1]);
            holder.cancelled = true;
            log.add(op + " cancel " + chosen[0] + " " + chosen[1] + " " + holder);
            compare(true);
        }

        void purge(int op) {
            final String coordinator = COORDINATORS.get(between(1, COORDINATORS.size() - 1));
            view.member(coordinator, false);
            tracker.releaseAllFrom(Set.of(coordinator), answers);
            model.releaseAllFrom(Set.of(coordinator));
            log.add(op + " purge " + coordinator + " -> " + render(answers));
            compare(false);
        }

        void sweepAndComplete(int op) {
            tracker.sweepExpired();
            model.sweep();
            log.add(op + " sweep at " + clock.get());
            compare(false);
            if (checks.isEmpty()) {
                return;
            }
            final PendingCheck check = checks.get(random.nextInt(checks.size()));
            final int outcome = random.nextInt(10);
            if (outcome < 8) {
                tracker.completeCheck(check.expired, outcome < 4, view, answers);
                model.completeCheck(check, outcome < 4);
            } else {
                tracker.renewForRetry(check.expired, RETRY_TTL);
                model.renewForRetry(check);
            }
            final String what = outcome < 4 ? " check active " : outcome < 8 ? " check inactive " : " retry ";
            log.add(op + what + check.expired.bucketKey + " " + check.expired.permitId);
            compare(true);
        }

        // Compares the operation's answers, in order unless it walks every bucket in an order the tracker does not define,
        // counts them, and compares the checks and the state.
        void compare(boolean ordered) {
            final List<String> expected = render(model.takeAnswers());
            final List<String> actual = render(answers);
            if (ordered == false) {
                expected.sort(null);
                actual.sort(null);
            }
            assertEquals("answers", expected, actual);
            answers.forEach(answer -> answered((TestHolder) answer.holder()));
            answers.clear();
            compareChecks();
            compareState();
        }

        void answered(TestHolder holder) {
            final int count = answerCounts.merge(holder, 1, Integer::sum);
            assertEquals("holder " + holder + " answered twice", 1, count);
        }

        // The permits the operation sent for a check, against those the model expected, with their check details.
        void compareChecks() {
            final Map<String, ModelPermit> expected = model.takeCollected();
            final Set<String> actual = new HashSet<>();
            for (ExpiredPermit expired : emitted) {
                final String key = expired.bucketKey + "/" + expired.permitId;
                actual.add(key);
                final ModelPermit permit = expected.get(key);
                assertNotNull("unexpected check of " + key, permit);
                assertEquals(permit.coordinatorId(), expired.coordinatorId());
                assertEquals(permit.taskId(), expired.coordinatorTaskId());
                assertEquals("checked by permit id " + key, permit.byPermitId(), expired.byPermitId());
                checks.add(new PendingCheck(expired, permit.version()));
            }
            emitted.clear();
            assertEquals("checks", expected.keySet(), actual);
        }

        void compareState() {
            final Set<String> toSettle = new HashSet<>();
            for (String bucket : BUCKETS) {
                final ModelBucket expected = model.buckets.get(bucket);
                final BucketState actual = tracker.bucketState(bucket);
                if (expected == null) {
                    assertNull("bucket " + bucket + " has no entry", actual);
                    assertEquals(0, tracker.inFlight(bucket));
                    continue;
                }
                assertNotNull("bucket " + bucket + " has an entry", actual);
                assertFalse(
                    "an entry is never empty",
                    actual.permits().isEmpty() && actual.fifo().isEmpty() && actual.tombstones().isEmpty()
                );
                // Every permit as the model records it, the FIFO with its attached flags, deadlines and graces (O4), the
                // attached counts and the tombstones.
                assertEquals("bucket " + bucket, expected.describe(), describe(actual));
                // O1
                assertEquals("in flight " + bucket, expected.permits.size(), tracker.inFlight(bucket));
                // O8
                actual.counters().attachedByCoordinator().values().forEach(count -> assertTrue("O8 in " + bucket, count <= MAX_HELD));

                // O6, each id at most one of permit, ticket or tombstone.
                final Set<String> ids = new HashSet<>(actual.permits().keySet());
                for (TicketState ticket : actual.fifo()) {
                    assertTrue("O6 ticket " + ticket.permitId(), ids.add(ticket.permitId()));
                }
                for (String id : actual.tombstones().keySet()) {
                    assertTrue("O6 tombstone " + id, ids.add(id));
                }

                final boolean listed = actual.fifo().isEmpty() == false || actual.tombstones().isEmpty() == false;
                assertEquals("listed " + bucket, listed, actual.counters().listed());
                if (listed) {
                    toSettle.add(bucket);
                }

                // O2, unless the view changed or a purge freed slots since the bucket's last pop loop.
                final int live = view.liveLimitNow(bucket);
                if (expected.o2Pending == false && view.ownsNow(bucket) && live >= 1) {
                    assertTrue("O2 in " + bucket, expected.attached() == 0 || expected.permits.size() >= live);
                }
            }
            assertEquals("buckets to settle", toSettle, tracker.bucketsToSettle());
            assertEquals("pending checks", model.pendingChecks(), tracker.pendingChecks());
        }

        int requestLimit(String bucket) {
            final int live = view.liveLimitNow(bucket);
            return live >= 1 ? between(live - 1, live + 1) : between(1, 6);
        }

        String bucket() {
            return BUCKETS.get(random.nextInt(BUCKETS.size()));
        }

        String anyKnownId(String bucket) {
            final List<String> ids = model.idsIn(bucket);
            return ids.isEmpty() ? "x" + nextId++ : ids.get(random.nextInt(ids.size()));
        }

        int between(int min, int max) {
            return min + random.nextInt(max - min + 1);
        }

        // The tracker's bucket as ModelBucket.describe renders the model's, with permits sorted by id.
        static String describe(BucketState bucket) {
            final List<String> lines = new ArrayList<>();
            new TreeMap<>(bucket.permits()).forEach((id, permit) -> lines.add(id + " " + permit));
            for (TicketState t : bucket.fifo()) {
                lines.add(describeTicket(t.permitId(), t.coordinatorId(), t.attached(), t.deadlineNanos(), t.graceUntilNanos()));
            }
            lines.add(describeCounters(bucket.counters().attached(), bucket.counters().attachedByCoordinator()));
            bucket.tombstones().forEach((id, expiry) -> lines.add("tombstone " + id + "@" + expiry));
            return String.join("\n", lines);
        }

        static List<String> render(List<TicketAnswer> answers) {
            final List<String> rendered = new ArrayList<>(answers.size());
            for (TicketAnswer answer : answers) {
                rendered.add(answer.bucketKey() + "/" + answer.permitId() + " " + answer.holder() + " " + answer.outcome());
            }
            return rendered;
        }
    }

    private record PendingCheck(ExpiredPermit expired, int version) {
    }

    private static String describeTicket(String permitId, String coordinatorId, boolean attached, long deadline, long graceUntil) {
        return "ticket " + permitId + "/" + coordinatorId + (attached ? " attached until " + deadline : " detached until " + graceUntil);
    }

    private static String describeCounters(int attached, Map<String, Integer> byCoordinator) {
        return "attached " + attached + " by coordinator " + new TreeMap<>(byCoordinator);
    }

    // Replaced whenever the tracker would build a new record. The version fences a check sent for an older one.
    private record ModelPermit(long expiresAt, long ttl, String coordinatorId, long taskId, boolean byPermitId, int version) {
        ModelPermit at(long expiresAt, int version) {
            return new ModelPermit(expiresAt, ttl, coordinatorId, taskId, byPermitId, version);
        }

        Permit asPermit() {
            return new Permit(expiresAt, ttl, coordinatorId, taskId, byPermitId);
        }
    }

    private static final class ModelTicket {
        final String permitId;
        final String coordinatorId;
        final long ttl;
        TestHolder holder;
        long deadline;
        long graceUntil;

        ModelTicket(String permitId, String coordinatorId, long ttl) {
            this.permitId = permitId;
            this.coordinatorId = coordinatorId;
            this.ttl = ttl;
        }
    }

    private record ModelTombstone(String permitId, long expiry) {
    }

    private static final class ModelBucket {
        final Map<String, ModelPermit> permits = new HashMap<>();
        final List<ModelTicket> fifo = new ArrayList<>();
        final List<ModelTombstone> tombstones = new ArrayList<>();
        // Whether the view changed, or a purge freed a slot, since the bucket's last pop loop.
        boolean o2Pending;

        boolean isEmpty() {
            return permits.isEmpty() && fifo.isEmpty() && tombstones.isEmpty();
        }

        int attached() {
            return (int) fifo.stream().filter(ticket -> ticket.holder != null).count();
        }

        int attachedBy(String coordinatorId) {
            return (int) fifo.stream().filter(ticket -> ticket.holder != null && ticket.coordinatorId.equals(coordinatorId)).count();
        }

        ModelTicket ticket(String permitId) {
            return fifo.stream().filter(ticket -> ticket.permitId.equals(permitId)).findFirst().orElse(null);
        }

        boolean tombstoned(String permitId) {
            return tombstones.stream().anyMatch(tombstone -> tombstone.permitId.equals(permitId));
        }

        // The bucket as Run.describe renders the tracker's.
        String describe() {
            final List<String> lines = new ArrayList<>();
            new TreeMap<>(permits).forEach((id, permit) -> lines.add(id + " " + permit.asPermit()));
            final Map<String, Integer> byCoordinator = new HashMap<>();
            for (ModelTicket ticket : fifo) {
                lines.add(describeTicket(ticket.permitId, ticket.coordinatorId, ticket.holder != null, ticket.deadline, ticket.graceUntil));
                if (ticket.holder != null) {
                    byCoordinator.merge(ticket.coordinatorId, 1, Integer::sum);
                }
            }
            lines.add(describeCounters(attached(), byCoordinator));
            tombstones.forEach(tombstone -> lines.add("tombstone " + tombstone.permitId + "@" + tombstone.expiry));
            return String.join("\n", lines);
        }
    }

    /** The reference model of the owner's buckets, written from the design. */
    private static final class Model {
        final TestOwnerView view;
        final AtomicLong clock;
        final Map<String, ModelBucket> buckets = new HashMap<>();
        final List<TicketAnswer> answers = new ArrayList<>();
        final Map<String, ModelPermit> collected = new HashMap<>();
        int nextVersion;

        Model(TestOwnerView view, AtomicLong clock) {
            this.view = view;
            this.clock = clock;
        }

        // As in the tracker's compute, the pop loop and the empty check run after every decision.
        HoldDecision hold(String key, int limit, String permitId, String coordinatorId, long ttl, TestHolder holder, long jitter) {
            final long now = clock.get();
            final ModelBucket bucket = buckets.computeIfAbsent(key, k -> new ModelBucket());
            prune(bucket, now);
            try {
                if (bucket.tombstoned(permitId)) {
                    return HoldDecision.CANCELLED;
                }
                if (bucket.permits.containsKey(permitId)) {
                    return HoldDecision.DENIED;
                }
                ModelTicket existing = bucket.ticket(permitId);
                if (existing != null && existing.holder == null && existing.graceUntil <= now) {
                    bucket.fifo.remove(existing);
                    existing = null;
                }
                if (view.holdable(key) == false || view.isMember(coordinatorId) == false) {
                    if (existing != null && existing.holder == null) {
                        bucket.fifo.remove(existing);
                        existing = null;
                    }
                    if (view.ringInitialized() && view.ownsNow(key) == false) {
                        return HoldDecision.NOT_OWNER;
                    }
                    if (bucket.permits.size() >= limit) {
                        collect(key, bucket, now);
                    }
                    if (bucket.attached() == 0 && bucket.permits.size() < limit) {
                        bucket.permits.put(permitId, permit(now, ttl, coordinatorId, TICKET_TASK_ID, true));
                        return HoldDecision.GRANTED;
                    }
                    return HoldDecision.DENIED;
                }
                final int live = view.liveLimitNow(key);
                if (existing != null) {
                    if (existing.holder != null || existing.coordinatorId.equals(coordinatorId) == false) {
                        return HoldDecision.DENIED;
                    }
                    if (bucket.attachedBy(coordinatorId) >= MAX_HELD) {
                        bucket.fifo.remove(existing);
                        return HoldDecision.DENIED;
                    }
                    if (bucket.permits.size() >= live) {
                        collect(key, bucket, now);
                    }
                    attach(existing, holder, jitter, now);
                    return HoldDecision.HELD;
                }
                if (bucket.attached() == 0 && bucket.permits.size() < Math.min(limit, live)) {
                    bucket.permits.put(permitId, permit(now, ttl, coordinatorId, TICKET_TASK_ID, true));
                    return HoldDecision.GRANTED;
                }
                if (bucket.attachedBy(coordinatorId) >= MAX_HELD) {
                    return HoldDecision.DENIED;
                }
                if (bucket.permits.size() >= live) {
                    collect(key, bucket, now);
                }
                final ModelTicket ticket = new ModelTicket(permitId, coordinatorId, ttl);
                bucket.fifo.add(ticket);
                attach(ticket, holder, jitter, now);
                return HoldDecision.HELD;
            } finally {
                pop(key, bucket, now);
                dropIfEmpty(key);
            }
        }

        private void attach(ModelTicket ticket, TestHolder holder, long jitter, long now) {
            ticket.holder = holder;
            ticket.graceUntil = 0;
            final long replyTimeout = holder.replyTimeoutNanos();
            if (replyTimeout == NO_REPLY_TIMEOUT) {
                ticket.deadline = Long.MAX_VALUE;
                return;
            }
            final long bound = replyTimeout > MARGIN ? Math.min(HOLD, replyTimeout - MARGIN) : 0;
            ticket.deadline = now + Math.max(0, bound - jitter);
        }

        boolean probe(String key, int limit, String permitId, String coordinatorId, long taskId, long ttl) {
            final long now = clock.get();
            final ModelBucket bucket = buckets.computeIfAbsent(key, k -> new ModelBucket());
            prune(bucket, now);
            boolean granted = false;
            final boolean known = bucket.permits.containsKey(permitId) || bucket.ticket(permitId) != null || bucket.tombstoned(permitId);
            if (known == false) {
                if (bucket.permits.size() >= limit) {
                    collect(key, bucket, now);
                }
                if (bucket.attached() == 0 && bucket.permits.size() < limit) {
                    bucket.permits.put(permitId, permit(now, ttl, coordinatorId, taskId, false));
                    granted = true;
                }
            }
            pop(key, bucket, now);
            dropIfEmpty(key);
            return granted;
        }

        ReleaseResult release(String key, String permitId) {
            final long now = clock.get();
            final ModelBucket bucket = buckets.computeIfAbsent(key, k -> new ModelBucket());
            prune(bucket, now);
            final ReleaseResult result;
            if (bucket.permits.remove(permitId) != null) {
                result = ReleaseResult.PERMIT;
            } else {
                final ModelTicket ticket = bucket.ticket(permitId);
                if (ticket != null) {
                    bucket.fifo.remove(ticket);
                    if (ticket.holder != null) {
                        answer(key, ticket, TicketOutcome.CANCELLED);
                    }
                }
                bucket.tombstones.removeIf(tombstone -> tombstone.permitId.equals(permitId));
                bucket.tombstones.add(new ModelTombstone(permitId, now + TOMBSTONE_TTL));
                while (bucket.tombstones.size() > MAX_TOMBSTONES) {
                    bucket.tombstones.remove(0);
                }
                result = ticket == null ? ReleaseResult.TOMBSTONED : ReleaseResult.TICKET;
            }
            pop(key, bucket, now);
            dropIfEmpty(key);
            return result;
        }

        void settle(String key) {
            final ModelBucket bucket = buckets.get(key);
            if (bucket == null) {
                return;
            }
            final long now = clock.get();
            prune(bucket, now);
            if (bucket.fifo.isEmpty() == false) {
                if (view.ownsNow(key) == false) {
                    drain(key, bucket, TicketOutcome.NOT_OWNER);
                } else if (view.holdable(key) == false) {
                    drain(key, bucket, TicketOutcome.DENIED);
                } else {
                    for (Iterator<ModelTicket> it = bucket.fifo.iterator(); it.hasNext();) {
                        final ModelTicket ticket = it.next();
                        final boolean member = view.isMember(ticket.coordinatorId);
                        if (ticket.holder == null) {
                            if (member == false || ticket.graceUntil <= now) {
                                it.remove();
                            }
                        } else if (member == false || ticket.holder.isCancelled()) {
                            it.remove();
                            answer(key, ticket, TicketOutcome.CANCELLED);
                        }
                    }
                    pop(key, bucket, now);
                    for (ModelTicket ticket : bucket.fifo) {
                        if (ticket.holder != null && ticket.deadline <= now) {
                            answer(key, ticket, TicketOutcome.EXPIRED);
                            ticket.graceUntil = now + GRACE;
                        }
                    }
                    if (bucket.attached() > 0) {
                        collect(key, bucket, now);
                    }
                }
            }
            bucket.o2Pending = false;
            dropIfEmpty(key);
        }

        void releaseAllFrom(Set<String> coordinatorIds) {
            for (String key : List.copyOf(buckets.keySet())) {
                final ModelBucket bucket = buckets.get(key);
                if (bucket.permits.values().removeIf(permit -> coordinatorIds.contains(permit.coordinatorId()))) {
                    bucket.o2Pending = true;
                }
                for (Iterator<ModelTicket> it = bucket.fifo.iterator(); it.hasNext();) {
                    final ModelTicket ticket = it.next();
                    if (coordinatorIds.contains(ticket.coordinatorId)) {
                        it.remove();
                        if (ticket.holder != null) {
                            answer(key, ticket, TicketOutcome.CANCELLED);
                        }
                    }
                }
                dropIfEmpty(key);
            }
        }

        void sweep() {
            final long now = clock.get();
            for (String key : List.copyOf(buckets.keySet())) {
                collect(key, buckets.get(key), now);
            }
        }

        void completeCheck(PendingCheck check, boolean active) {
            final ModelBucket bucket = buckets.get(check.expired.bucketKey);
            if (bucket == null) {
                return;
            }
            final long now = clock.get();
            final ModelPermit permit = bucket.permits.get(check.expired.permitId);
            final boolean current = permit != null && permit.version() == check.version;
            if (active) {
                if (current) {
                    renew(bucket, check.expired.permitId, permit.ttl(), now);
                }
                return;
            }
            if (current) {
                bucket.permits.remove(check.expired.permitId);
            }
            pop(check.expired.bucketKey, bucket, now);
            dropIfEmpty(check.expired.bucketKey);
        }

        void renewForRetry(PendingCheck check) {
            final ModelBucket bucket = buckets.get(check.expired.bucketKey);
            if (bucket == null) {
                return;
            }
            final ModelPermit permit = bucket.permits.get(check.expired.permitId);
            if (permit != null && permit.version() == check.version) {
                renew(bucket, check.expired.permitId, RETRY_TTL, clock.get());
            }
        }

        void drainAll(TicketOutcome outcome) {
            for (String key : List.copyOf(buckets.keySet())) {
                drain(key, buckets.get(key), outcome);
                dropIfEmpty(key);
            }
        }

        void viewChanged(String key) {
            final ModelBucket bucket = buckets.get(key);
            if (bucket != null) {
                bucket.o2Pending = true;
            }
        }

        // While the bucket is owned and below its live limit, the first attached ticket leaves the FIFO. A ticket of a
        // cancelled task or a non-member is answered CANCELLED, any other gets a permit and GRANTED.
        private void pop(String key, ModelBucket bucket, long now) {
            bucket.o2Pending = false;
            if (bucket.attached() == 0 || view.ownsNow(key) == false) {
                return;
            }
            final int live = view.liveLimitNow(key);
            for (Iterator<ModelTicket> it = bucket.fifo.iterator(); it.hasNext();) {
                if (bucket.attached() == 0 || bucket.permits.size() >= live) {
                    return;
                }
                final ModelTicket ticket = it.next();
                if (ticket.holder == null) {
                    continue;
                }
                it.remove();
                if (ticket.holder.isCancelled() || view.isMember(ticket.coordinatorId) == false) {
                    answer(key, ticket, TicketOutcome.CANCELLED);
                } else {
                    bucket.permits.put(ticket.permitId, permit(now, ticket.ttl, ticket.coordinatorId, TICKET_TASK_ID, true));
                    answer(key, ticket, TicketOutcome.GRANTED);
                }
            }
        }

        private void drain(String key, ModelBucket bucket, TicketOutcome outcome) {
            for (ModelTicket ticket : bucket.fifo) {
                if (ticket.holder != null) {
                    answer(key, ticket, outcome);
                }
            }
            bucket.fifo.clear();
        }

        // Every permit past its expiry that is not already pending becomes pending, and is sent for a check.
        private void collect(String key, ModelBucket bucket, long now) {
            for (Map.Entry<String, ModelPermit> entry : bucket.permits.entrySet()) {
                final ModelPermit permit = entry.getValue();
                if (permit.expiresAt() != Long.MAX_VALUE && permit.expiresAt() <= now) {
                    entry.setValue(permit.at(Long.MAX_VALUE, nextVersion++));
                    collected.put(key + "/" + entry.getKey(), entry.getValue());
                }
            }
        }

        private void renew(ModelBucket bucket, String permitId, long extension, long now) {
            bucket.permits.put(permitId, bucket.permits.get(permitId).at(now + extension, nextVersion++));
        }

        // The permits whose check is pending, as the tracker counts them.
        int pendingChecks() {
            return (int) buckets.values()
                .stream()
                .flatMap(b -> b.permits.values().stream())
                .filter(p -> p.expiresAt() == Long.MAX_VALUE)
                .count();
        }

        private void prune(ModelBucket bucket, long now) {
            bucket.tombstones.removeIf(tombstone -> tombstone.expiry <= now);
        }

        // A permit checked by permit id is first checked after the first-check delay, and renews for its full TTL.
        private ModelPermit permit(long now, long ttl, String coordinatorId, long taskId, boolean byPermitId) {
            final long firstExpiry = byPermitId ? Math.min(ttl, FIRST_CHECK) : ttl;
            return new ModelPermit(now + firstExpiry, ttl, coordinatorId, taskId, byPermitId, nextVersion++);
        }

        private void answer(String key, ModelTicket ticket, TicketOutcome outcome) {
            answers.add(new TicketAnswer(key, ticket.permitId, ticket.holder, outcome));
            ticket.holder = null;
        }

        private void dropIfEmpty(String key) {
            final ModelBucket bucket = buckets.get(key);
            if (bucket != null && bucket.isEmpty()) {
                buckets.remove(key);
            }
        }

        List<TicketAnswer> takeAnswers() {
            final List<TicketAnswer> taken = List.copyOf(answers);
            answers.clear();
            return taken;
        }

        Map<String, ModelPermit> takeCollected() {
            final Map<String, ModelPermit> taken = new HashMap<>(collected);
            collected.clear();
            return taken;
        }

        // {bucket, permit id, coordinator} of every ticket with the given attached flag.
        List<String[]> tickets(boolean attached) {
            final List<String[]> tickets = new ArrayList<>();
            for (String key : BUCKETS) {
                for (ModelTicket ticket : buckets.getOrDefault(key, new ModelBucket()).fifo) {
                    if ((ticket.holder != null) == attached) {
                        tickets.add(new String[] { key, ticket.permitId, ticket.coordinatorId });
                    }
                }
            }
            return tickets;
        }

        List<String[]> permitIds() {
            final List<String[]> permits = new ArrayList<>();
            for (String key : BUCKETS) {
                for (String permitId : new TreeMap<>(buckets.getOrDefault(key, new ModelBucket()).permits).keySet()) {
                    permits.add(new String[] { key, permitId });
                }
            }
            return permits;
        }

        List<String> idsIn(String key) {
            final ModelBucket bucket = buckets.getOrDefault(key, new ModelBucket());
            final List<String> ids = new ArrayList<>(new TreeMap<>(bucket.permits).keySet());
            bucket.fifo.forEach(ticket -> ids.add(ticket.permitId));
            bucket.tombstones.forEach(tombstone -> ids.add(tombstone.permitId));
            return ids;
        }

        TestHolder holderOf(String key, String permitId) {
            return buckets.get(key).ticket(permitId).holder;
        }
    }
}
