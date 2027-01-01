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
import org.opensearch.Version;
import org.opensearch.action.search.SearchTask;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.metadata.WorkloadGroup;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodeRole;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.CheckedFunction;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.OpenSearchExecutors;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.core.transport.TransportResponse;
import org.opensearch.tasks.Task;
import org.opensearch.tasks.TaskManager;
import org.opensearch.test.MockLogAppender;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.VersionUtils;
import org.opensearch.test.junit.annotations.TestLogging;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.NodeNotConnectedException;
import org.opensearch.transport.TransportRequest;
import org.opensearch.transport.TransportService;
import org.opensearch.wlm.MutableWorkloadGroupFragment.ResiliencyMode;
import org.opensearch.wlm.SharedThrottleTestPermits.TestHolder;
import org.opensearch.wlm.SharedThrottleTracker.TicketOutcome;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.AcquirePermitRequest;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.AcquirePermitResponse;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.TaskCheckRequest;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.TaskCheckResponse;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.Timings;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import static org.opensearch.wlm.SharedThrottleTestPermits.ADMITTED;
import static org.opensearch.wlm.SharedThrottleTestPermits.NOT_ADMITTED;
import static org.opensearch.wlm.SharedThrottleTestPermits.NO_SUCH_TASK;
import static org.opensearch.wlm.SharedThrottleTestPermits.clusterState;
import static org.opensearch.wlm.SharedThrottleTestPermits.groupBucketKey;
import static org.opensearch.wlm.SharedThrottleTestPermits.holdRequest;
import static org.opensearch.wlm.SharedThrottleTestPermits.race;
import static org.opensearch.wlm.SharedThrottleTestPermits.sharedLimitGroup;
import static org.opensearch.wlm.SharedThrottleTestPermits.tryAcquire;
import static org.opensearch.wlm.SharedThrottleTestPermits.wireQueue;
import static org.opensearch.wlm.SharedThrottleTestPermits.workloadGroup;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.ACQUIRE_TIMEOUT;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.HOLD_DEADLINE;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.HOLD_REPLY_TIMEOUT;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.MAINTENANCE_INTERVAL;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.RESEND_JITTER;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.RETRY_BACKOFF_BASE;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.RETRY_BACKOFF_CAP;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.SWEEP_INTERVAL;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.TICKET_FIRST_CHECK;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.TOMBSTONE_TTL;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.isDenial;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.ticketWindow;
import static org.hamcrest.Matchers.containsString;
import static org.mockito.Mockito.when;

public class WorkloadGroupSharedThrottleServiceTests extends OpenSearchTestCase {

    private ClusterService clusterService;
    private ThreadPool threadPool;
    private TransportService transportService;
    private DiscoveryNode localNode;
    private Metadata metadata;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        localNode = new DiscoveryNode(
            "local",
            "local",
            buildNewFakeTransportAddress(),
            Collections.emptyMap(),
            Set.of(DiscoveryNodeRole.DATA_ROLE),
            Version.CURRENT
        );
        clusterService = Mockito.mock(ClusterService.class);
        threadPool = Mockito.mock(ThreadPool.class);
        transportService = Mockito.mock(TransportService.class);

        ClusterState state = Mockito.mock(ClusterState.class);
        DiscoveryNodes singleDataNode = DiscoveryNodes.builder().add(localNode).localNodeId("local").build();
        when(state.nodes()).thenReturn(singleDataNode);
        metadata = Mockito.mock(Metadata.class);
        when(metadata.workloadGroups()).thenReturn(Map.of());
        when(state.metadata()).thenReturn(metadata);
        when(clusterService.state()).thenReturn(state);
        when(clusterService.localNode()).thenReturn(localNode);
        when(clusterService.getSettings()).thenReturn(Settings.EMPTY);
        // Tickets and their answers are delivered in an empty context the service captures, so the mock needs a real one.
        when(threadPool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        // GENERIC runs its tasks inline unless a test queues them (see queuedGeneric).
        when(threadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(OpenSearchExecutors.newDirectExecutorService());
    }

    // The owner reads a bucket's shared_limit from its own cluster state, never from a RELEASE, so a test that expects it to
    // hold or pop tickets models the group. Unmodeled, the limit reads as unset, and a hold is answered at once.
    private void stubGroupFor(String bucketKey, int sharedLimit) {
        final String groupId = WorkloadGroupService.groupIdOf(bucketKey);
        when(metadata.workloadGroups()).thenReturn(Map.of(groupId, sharedLimitGroup(groupId, sharedLimit, Settings.EMPTY)));
    }

    // A MONITOR group cannot wait at this owner, so it answers each ticket at once by the probe rule.
    private void stubMonitorGroupFor(String bucketKey, int sharedLimit) {
        final String groupId = WorkloadGroupService.groupIdOf(bucketKey);
        final Settings sharedOnly = Settings.builder().put("shared_limit", sharedLimit).build();
        when(metadata.workloadGroups()).thenReturn(
            Map.of(groupId, workloadGroup(groupId, ResiliencyMode.MONITOR, sharedOnly, Settings.EMPTY))
        );
    }

    // An ENFORCED group with only a node tier.
    private static WorkloadGroup nodeLimitGroup(String groupId) {
        return workloadGroup(groupId, ResiliencyMode.ENFORCED, Settings.builder().put("node_limit", 1).build(), Settings.EMPTY);
    }

    // A mocked task manager that knows no task, so an expired permit's check reports its search finished. Call before
    // building the service, which reads the task manager at construction.
    private TaskManager inlineTaskChecks() {
        TaskManager taskManager = Mockito.mock(TaskManager.class);
        when(transportService.getTaskManager()).thenReturn(taskManager);
        return taskManager;
    }

    private WorkloadGroupSharedThrottleService newService() {
        // Single data node => this node owns every bucket => acquire uses the local short-circuit (no real network).
        return wiredWithRing(new WorkloadGroupSharedThrottleService(clusterService, threadPool, transportService));
    }

    private WorkloadGroupSharedThrottleService newService(LongSupplier clock) {
        return wiredWithRing(new WorkloadGroupSharedThrottleService(clusterService, threadPool, transportService, ACQUIRE_TIMEOUT, clock));
    }

    private WorkloadGroupSharedThrottleService newService(Timings timings, LongSupplier clock, Random jitter) {
        return wiredWithRing(new WorkloadGroupSharedThrottleService(clusterService, threadPool, transportService, timings, clock, jitter));
    }

    // A service with the default timings, except that a ring change re-sends tickets at once instead of after a jitter.
    private WorkloadGroupSharedThrottleService newServiceWithoutResendJitter(LongSupplier clock) {
        return newService(
            timings(HOLD_REPLY_TIMEOUT, TOMBSTONE_TTL, RETRY_BACKOFF_BASE, TimeValue.ZERO),
            clock,
            new Random(random().nextLong())
        );
    }

    // The default timings, with the given hold reply timeout, tombstone TTL, retry backoff base and resend jitter.
    private static Timings timings(TimeValue holdReplyTimeout, TimeValue tombstoneTtl, TimeValue retryBackoffBase, TimeValue resendJitter) {
        final Timings defaults = Timings.DEFAULT;
        return new Timings(
            defaults.acquireTimeout(),
            defaults.holdDeadline(),
            holdReplyTimeout,
            defaults.reattachGrace(),
            tombstoneTtl,
            defaults.maintenanceInterval(),
            retryBackoffBase,
            defaults.retryBackoffCap(),
            resendJitter
        );
    }

    // Runs GENERIC tasks inline again, as setUp does, after queuedGeneric.
    private void inlineGeneric() {
        when(threadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(OpenSearchExecutors.newDirectExecutorService());
    }

    // Queues GENERIC tasks until runAll, so a test can see what was handed off and when it runs.
    private static final class QueuedExecutor {
        final ExecutorService executor = Mockito.mock(ExecutorService.class);
        final List<Runnable> queued = new CopyOnWriteArrayList<>();

        QueuedExecutor() {
            Mockito.doAnswer(invocation -> queued.add(invocation.getArgument(0))).when(executor).execute(Mockito.any(Runnable.class));
        }

        // Runs every queued task, including those the tasks queue, in order. Tasks that keep queueing more fail the test
        // rather than run until the mock's record of calls fills the heap.
        void runAll() {
            for (int ran = 0; queued.isEmpty() == false; ran++) {
                assertTrue("GENERIC tasks keep queueing more", ran < 1_000);
                queued.remove(0).run();
            }
        }
    }

    private QueuedExecutor queuedGeneric() {
        final QueuedExecutor generic = new QueuedExecutor();
        when(threadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(generic.executor);
        return generic;
    }

    // Wires a stand-in for this node's queues that has nothing queued, as Node wires the real ones before any cluster state
    // is applied. Then delivers the current nodes, since the ring is empty until a cluster-state change populates it.
    private WorkloadGroupSharedThrottleService wiredWithRing(WorkloadGroupSharedThrottleService service) {
        wireQueue(service, (bucketKey, permit) -> NOT_ADMITTED);
        deliverNodesChanged(service, clusterService.state().nodes());
        return service;
    }

    private void deliverNodesChanged(WorkloadGroupSharedThrottleService service, DiscoveryNodes nodes) {
        deliverNodesChanged(service, DiscoveryNodes.EMPTY_NODES, nodes);
    }

    private static Releasable awaitGrant(WorkloadGroupSharedThrottleService service, String bucket, int limit) {
        AtomicReference<Releasable> permit = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        service.acquireAsync(bucket, limit, SharedThrottleTestPermits.NO_SUCH_TASK, false, ActionListener.wrap(permit::set, failure::set));
        if (failure.get() != null) {
            throw failure.get() instanceof RuntimeException re ? re : new RuntimeException(failure.get());
        }
        return permit.get();
    }

    // Wires a stand-in for this node's queues that holds `parked` waiting requests of bucket, which the shared tier tickets.
    // Each ticket's grant admits one while any is left, and the returned list collects their permits, so a test completes a
    // request by closing its permit.
    private static List<Releasable> parkRequests(WorkloadGroupSharedThrottleService service, String bucket, int parked) {
        final AtomicInteger remaining = new AtomicInteger(parked);
        final List<Releasable> admitted = new ArrayList<>();
        final WorkloadGroupQueueService queue = wireQueue(service, (bucketKey, permit) -> {
            if (bucketKey.equals(bucket) == false || remaining.get() <= 0) {
                return NOT_ADMITTED;
            }
            remaining.decrementAndGet();
            admitted.add(permit);
            return ADMITTED;
        });
        waitingIn(queue, bucket, remaining);
        return admitted;
    }

    private static void waitingIn(WorkloadGroupQueueService queue, String bucket, AtomicInteger waiting) {
        when(queue.waitingCount(bucket)).thenAnswer(invocation -> Math.max(0, waiting.get()));
        when(queue.bucketKeysWithWaiting()).thenAnswer(invocation -> waiting.get() > 0 ? Set.of(bucket) : Set.of());
    }

    // Closes every admitted permit, including those that the closes themselves admit.
    private static void completeAll(List<Releasable> admitted) {
        for (int i = 0; i < admitted.size(); i++) {
            admitted.get(i).close();
        }
    }

    public void testLocalTicketJoinsTheFifoAndItsGrantAdmitsTheOldestRequest() {
        // This node's own ticket waits in the bucket's FIFO, and the holder's release pops it. Its grant is applied on
        // GENERIC, never inline, and admits the oldest retained request, whose task then answers the permit's check by
        // permit id. So the check renews a search that runs past its first check, and frees the slot once the task is gone.
        final String bucket = groupBucketKey("local-ticket");
        final long firstTask = 42;
        final AtomicLong nanos = new AtomicLong(0L);
        TaskManager taskManager = inlineTaskChecks();
        WorkloadGroupSharedThrottleService service = newService(nanos::get);
        stubGroupFor(bucket, 1);
        final List<Releasable> admitted = new ArrayList<>();
        final AtomicInteger waiting = new AtomicInteger(2);
        final WorkloadGroupQueueService queue = wireQueue(service, (bucketKey, permit) -> {
            if (waiting.get() == 0) {
                return NOT_ADMITTED;
            }
            waiting.decrementAndGet();
            admitted.add(permit);
            return OptionalLong.of(firstTask + admitted.size() - 1);
        });
        waitingIn(queue, bucket, waiting);
        Releasable holder = awaitGrant(service, bucket, 1);
        service.ensureTickets(bucket);
        assertEquals("one ticket waits behind the holder", 1, service.heldTickets(bucket));

        final QueuedExecutor generic = queuedGeneric();
        holder.close();
        assertEquals("the release popped the ticket into its slot", 1, service.tracker().inFlight(bucket));
        assertEquals("but its grant is not applied inline", 0, admitted.size());
        generic.runAll();
        assertEquals("the grant admits the oldest request", 1, admitted.size());
        assertEquals("and the refilled window holds the next ticket", 1, service.heldTickets(bucket));
        inlineGeneric();

        // Still running past its first check. The check asks by permit id, which the admission names, and renews the permit.
        when(taskManager.getTask(firstTask)).thenReturn(searchTask(firstTask));
        nanos.set(TICKET_FIRST_CHECK.nanos() + 1);
        service.tracker().sweepExpired();
        assertEquals("the running search keeps its slot, so nothing is granted", 1, admitted.size());
        Mockito.verify(taskManager).getTask(firstTask);
        Mockito.verifyNoMoreInteractions(taskManager);
        assertEquals(1, service.tracker().inFlight(bucket));
        assertEquals(0, service.tracker().pendingChecks());

        // It finishes without its release arriving. The next check, a full TTL later, frees the slot, which pops the next ticket.
        when(taskManager.getTask(firstTask)).thenReturn(null);
        nanos.set(TICKET_FIRST_CHECK.nanos() + PERMIT_TTL_NANOS + 2);
        service.tracker().sweepExpired();
        assertEquals("the freed slot goes to the second waiting request", 2, admitted.size());
        assertEquals(1, service.tracker().inFlight(bucket));
        admitted.get(0).close();
        assertEquals("the reclaimed search's late release only tombstones its id", 1, service.tracker().inFlight(bucket));
        admitted.get(1).close();
        assertEquals(0, service.tracker().inFlight(bucket));
        assertEquals("nothing waits, so no ticket is left", 0, service.outstandingTickets(bucket));
    }

    public void testLocalTicketAnswerRunsWithoutTheFreeingRequestsContext() {
        // The release that pops this node's own ticket runs in the context of the request that freed the slot. The ticket's
        // answer is handed to GENERIC in an empty context, so the admission it leads to never sees that request's headers,
        // not even its X-Opaque-Id.
        final String bucket = groupBucketKey("local-context");
        WorkloadGroupSharedThrottleService service = newService();
        stubGroupFor(bucket, 1);
        final ThreadContext threadContext = threadPool.getThreadContext();
        final List<String> seenByTheAdmission = new ArrayList<>();
        final List<String> opaqueIdsSeenByTheAdmission = new ArrayList<>();
        final List<Releasable> admitted = new ArrayList<>();
        final AtomicInteger waiting = new AtomicInteger(1);
        final WorkloadGroupQueueService queue = wireQueue(service, (bucketKey, permit) -> {
            seenByTheAdmission.add(String.valueOf(threadContext.getHeader("x-wlm-test-header")));
            opaqueIdsSeenByTheAdmission.add(String.valueOf(threadContext.getHeader(Task.X_OPAQUE_ID)));
            waiting.decrementAndGet();
            admitted.add(permit);
            return ADMITTED;
        });
        waitingIn(queue, bucket, waiting);
        final Releasable holder = awaitGrant(service, bucket, 1);
        service.ensureTickets(bucket);
        assertEquals(1, service.heldTickets(bucket));

        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader("x-wlm-test-header", "freeing-request");
            threadContext.putHeader(Task.X_OPAQUE_ID, "freeing-opaque-id");
            holder.close();
        }
        assertEquals("the grant admitted the waiting request", 1, admitted.size());
        assertEquals("without the freeing request's header", List.of("null"), seenByTheAdmission);
        assertEquals("or its X-Opaque-Id", List.of("null"), opaqueIdsSeenByTheAdmission);
        admitted.get(0).close();
        assertEquals(0, service.tracker().inFlight(bucket));
    }

    public void testTtlSweepPopsATicketForEveryPermitReclaimedInOneBucket() {
        // One sweep finds every expired permit in the bucket. Their batched task check frees each slot, and each freed slot
        // pops a ticket. With a shared_limit of 3 the window holds one ticket, and each grant refills it.
        final int sharedLimit = 3;
        final String bucket = groupBucketKey("multi-expiry");
        final AtomicLong nanos = new AtomicLong(0L);
        inlineTaskChecks();
        WorkloadGroupSharedThrottleService service = newService(nanos::get);
        stubGroupFor(bucket, sharedLimit);

        final List<Releasable> expiredHolders = new ArrayList<>();
        for (int i = 0; i < sharedLimit - 1; i++) {
            expiredHolders.add(awaitGrant(service, bucket, sharedLimit));
        }
        // The third is of a coordinator outside the applied membership, such as one the probe rule granted before this owner
        // saw it join. Its check frees it without asking anyone.
        assertTrue(tryAcquire(service.tracker(), bucket, sharedLimit, "gone-permit", PERMIT_TTL_NANOS, "gone"));
        final List<Releasable> admitted = parkRequests(service, bucket, 3);
        service.ensureTickets(bucket);
        assertEquals(1, service.heldTickets(bucket));

        nanos.set(PERMIT_TTL_NANOS + 1L);
        service.tracker().sweepExpired();

        assertFalse("the non-member's permit is gone", service.tracker().bucketState(bucket).permits().containsKey("gone-permit"));
        assertEquals("one sweep must admit a request into each of the three reclaimed slots", sharedLimit, admitted.size());
        assertEquals("the pops refill, but never exceed, the live limit", sharedLimit, service.tracker().inFlight(bucket));

        expiredHolders.forEach(Releasable::close); // already reclaimed, so these releases only tombstone their ids
        completeAll(admitted);
        assertEquals(0, service.tracker().inFlight(bucket));
    }

    public void testSharedLimitIncreasePopsTicketsUpToTheLiveLimitAtTheNextPass() {
        // A shared_limit increase adds slots that no release frees. The group change runs no hook. The next maintenance pass
        // settles the bucket against the applied limit, which pops the held ticket, and the grants that follow fill the
        // bucket up to the new live limit.
        final String groupId = "limit-increase";
        final String bucket = groupBucketKey(groupId);
        final int previousLimit = 2;
        final int currentLimit = 5;
        WorkloadGroupSharedThrottleService service = newService();
        stubGroupFor(bucket, previousLimit);
        final List<Releasable> admitted = parkRequests(service, bucket, 5);
        final List<Releasable> holders = List.of(awaitGrant(service, bucket, previousLimit), awaitGrant(service, bucket, previousLimit));
        service.ensureTickets(bucket);
        assertEquals("the full bucket holds the window's one ticket", 1, service.heldTickets(bucket));

        final DiscoveryNodes nodes = clusterService.state().nodes();
        final ClusterState previousState = clusterState(nodes, Map.of(groupId, sharedLimitGroup(groupId, previousLimit, Settings.EMPTY)));
        final ClusterState currentState = clusterState(nodes, Map.of(groupId, sharedLimitGroup(groupId, currentLimit, Settings.EMPTY)));
        when(clusterService.state()).thenReturn(currentState);
        final QueuedExecutor generic = queuedGeneric();

        // A metadata-only event, delivered after the ring was initialized, so the ring update returns early on it.
        final ClusterChangedEvent event = new ClusterChangedEvent("shared limit increased", currentState, previousState);
        assertFalse("precondition: a metadata-only event", event.nodesChanged());
        service.clusterChanged(event);
        assertEquals("the change hands nothing to GENERIC", 0, generic.queued.size());
        assertEquals("and pops nothing", 0, admitted.size());

        inlineGeneric();
        service.maintain();
        assertEquals("the pops and grants fill the bucket to the live limit", currentLimit, service.tracker().inFlight(bucket));
        assertEquals(currentLimit - previousLimit, admitted.size());
        assertEquals("the next ticket waits again", 1, service.heldTickets(bucket));

        holders.forEach(Releasable::close);
        completeAll(admitted);
        assertEquals(0, service.tracker().inFlight(bucket));
    }

    public void testGroupChangesThatEndWaitingAnswerTheirTicketsAtTheNextPass() {
        // A deleted group, a lost shared_limit, a switch to MONITOR and a by change each end waiting in a bucket. The change
        // runs no hook, and the next maintenance pass answers that bucket's held tickets denied. The coordinator then sends no
        // more for it, since its group has no shared tier there any more or its queue released the bucket's requests.
        final List<String> groupIds = List.of("deleted", "node-only", "monitor", "by-user");
        final List<String> buckets = groupIds.stream().map(SharedThrottleTestPermits::groupBucketKey).toList();
        final DiscoveryNodes nodes = clusterService.state().nodes();
        final Map<String, WorkloadGroup> previousGroups = new HashMap<>();
        groupIds.forEach(groupId -> previousGroups.put(groupId, sharedLimitGroup(groupId, 1, Settings.EMPTY)));
        final ClusterState previousState = clusterState(nodes, previousGroups);
        final ClusterState currentState = clusterState(
            nodes,
            Map.of(
                "node-only",
                nodeLimitGroup("node-only"),
                "monitor",
                workloadGroup("monitor", ResiliencyMode.MONITOR, Settings.builder().put("shared_limit", 1).build(), Settings.EMPTY),
                "by-user",
                workloadGroup(
                    "by-user",
                    ResiliencyMode.ENFORCED,
                    Settings.builder().put("shared_limit", 1).put("by", "username").build(),
                    Settings.EMPTY
                )
            )
        );
        when(clusterService.state()).thenReturn(previousState);
        WorkloadGroupSharedThrottleService service = newService();
        final WorkloadGroupQueueService queue = wireQueue(service, (bucketKey, permit) -> NOT_ADMITTED);
        when(queue.waitingCount(Mockito.anyString())).thenReturn(1);

        List<Releasable> holders = new ArrayList<>();
        for (String bucket : buckets) {
            holders.add(awaitGrant(service, bucket, 1));
            service.ensureTickets(bucket);
            assertEquals(1, service.heldTickets(bucket));
        }

        final QueuedExecutor generic = queuedGeneric();
        when(clusterService.state()).thenReturn(currentState);
        // The requests of the MONITOR and by-user buckets can no longer wait, so the queue releases them.
        when(queue.waitingCount(groupBucketKey("monitor"))).thenReturn(0);
        when(queue.waitingCount(groupBucketKey("by-user"))).thenReturn(0);
        final ClusterChangedEvent event = new ClusterChangedEvent("waiting ended", currentState, previousState);
        assertFalse("precondition: a metadata-only event", event.nodesChanged());
        service.clusterChanged(event);
        assertEquals("the change hands nothing to GENERIC", 0, generic.queued.size());
        for (String bucket : buckets) {
            assertEquals("and answers nothing", 1, service.heldTickets(bucket));
        }
        inlineGeneric();
        service.maintain();
        for (String bucket : buckets) {
            assertEquals("the ticket of " + bucket + " is answered", 0, service.heldTickets(bucket));
            assertEquals("and the coordinator sends no other", 0, service.outstandingTickets(bucket));
        }
        holders.forEach(Releasable::close);
        for (String bucket : buckets) {
            assertEquals(0, service.tracker().inFlight(bucket));
        }
    }

    public void testHoldForABucketThatCannotWaitIsAnsweredAtOnce() {
        // No group is applied, so the bucket's live shared_limit reads as unset.
        assertAnsweredByTheProbeRule(newService(), groupBucketKey("hold-unset"));

        // Before its first cluster state a node holds no ticket, since a later ownership fence could strand it.
        final String joining = groupBucketKey("joining");
        stubGroupFor(joining, 1);
        assertAnsweredByTheProbeRule(new WorkloadGroupSharedThrottleService(clusterService, threadPool, transportService), joining);

        // A coordinator that read the config before the shared tier was removed still sends its ticket with shared_limit 1,
        // and this owner already applied the removal.
        final String groupId = "tier-removed";
        final DiscoveryNodes nodes = clusterService.state().nodes();
        when(clusterService.state()).thenReturn(clusterState(nodes, Map.of(groupId, nodeLimitGroup(groupId))));
        assertAnsweredByTheProbeRule(newService(), groupBucketKey(groupId));
    }

    // A hold with room is granted at once, as not queued, and the next is denied at once, so nothing waits.
    private void assertAnsweredByTheProbeRule(WorkloadGroupSharedThrottleService service, String bucket) {
        final TestHolder withRoom = TestHolder.remote("with-room");
        service.handleHold(holdRequest(bucket, 1, "with-room", localNode), withRoom);
        assertEquals("with room the probe rule grants it at once", List.of(TicketOutcome.GRANTED), withRoom.outcomes);
        assertEquals(List.of(false), withRoom.queued);
        final TestHolder full = TestHolder.remote("full");
        service.handleHold(holdRequest(bucket, 1, "full", localNode), full);
        assertEquals("the full bucket denies it at once", List.of(TicketOutcome.DENIED), full.outcomes);
        assertEquals(0, service.heldTickets(bucket));
        assertEquals(1, service.tracker().inFlight(bucket));
    }

    // A ticket that a release pops waited in the FIFO, so its grant says queued, unlike one granted at once (see
    // assertAnsweredByTheProbeRule).
    public void testPoppedTicketIsGrantedAsQueued() {
        final String bucket = groupBucketKey("popped-queued");
        final WorkloadGroupSharedThrottleService service = newService();
        stubGroupFor(bucket, 1);
        assertTrue(service.handleAcquire(acquireRequest(bucket, "running")).granted);
        final TestHolder ticket = TestHolder.remote("ticket");
        service.handleHold(holdRequest(bucket, 1, "ticket", localNode), ticket);
        assertEquals("the full bucket holds the ticket", 1, service.heldTickets(bucket));
        service.handleRelease(new WorkloadGroupSharedThrottleService.ReleasePermitRequest(bucket, "running"));
        assertEquals("the release pops the ticket", List.of(TicketOutcome.GRANTED), ticket.outcomes);
        assertEquals(List.of(true), ticket.queued);
    }

    public void testTicketGrantWithNothingRetainedIsReleased() {
        // A node permit or a cancellation took the waiting request without telling the owner, so the ticket's grant finds
        // nothing to admit. It is released at once, and with nothing waiting no new ticket follows.
        final String bucket = groupBucketKey("empty-grant");
        WorkloadGroupSharedThrottleService service = newService();
        stubGroupFor(bucket, 1);
        final AtomicInteger waiting = new AtomicInteger(1);
        final AtomicInteger polls = new AtomicInteger();
        final WorkloadGroupQueueService queue = wireQueue(service, (bucketKey, permit) -> {
            polls.incrementAndGet();
            return NOT_ADMITTED;
        });
        waitingIn(queue, bucket, waiting);
        final Releasable holder = awaitGrant(service, bucket, 1);
        service.ensureTickets(bucket);
        assertEquals(1, service.heldTickets(bucket));

        waiting.set(0);
        holder.close();
        assertEquals("the grant polled the queue once", 1, polls.get());
        assertEquals("and its unused permit was released", 0, service.tracker().inFlight(bucket));
        assertEquals(0, service.outstandingTickets(bucket));
        assertNotNull("the free slot admits a probe", awaitGrant(service, bucket, 1));
        // The window is idle, so the maintenance pass prunes it.
        assertEquals(1, service.ticketWindowCount());
        service.maintain();
        assertEquals(0, service.ticketWindowCount());
    }

    public void testTicketWhoseAdmitThrowsReleasesItsPermit() {
        // Nothing after the queue's poll throws, so an admit that throws took no request. Its permit is released, and the
        // throw counts as a window failure, so the window backs off instead of sending its next ticket at once.
        final String bucket = groupBucketKey("local-admit-throws");
        // A clock that never moves, so the backoff cannot end between the two calls below.
        WorkloadGroupSharedThrottleService service = newService(() -> 0L);
        stubGroupFor(bucket, 3);
        final AtomicInteger admits = new AtomicInteger();
        final WorkloadGroupQueueService queue = wireQueue(service, (bucketKey, permit) -> {
            admits.incrementAndGet();
            throw new IllegalStateException("admit failed");
        });
        waitingIn(queue, bucket, new AtomicInteger(1));

        service.ensureTickets(bucket);

        assertEquals("the ticket was granted at once and its admit tried once", 1, admits.get());
        assertEquals("its permit is released", 0, service.tracker().inFlight(bucket));
        assertEquals("and the window backs off", 0, service.outstandingTickets(bucket));
        service.ensureTickets(bucket);
        assertEquals("still in backoff", 1, admits.get());
    }

    public void testRingPopulatesWhenNodeSetUnchangedVsPreviousState() {
        // Single-node regression: the first clusterChanged reports no node change, yet the ring must still populate.
        WorkloadGroupSharedThrottleService service = new WorkloadGroupSharedThrottleService(clusterService, threadPool, transportService);
        DiscoveryNodes nodes = DiscoveryNodes.builder().add(localNode).localNodeId("local").build();
        // The same node set as the previous state, so nodesChanged() is false.
        ClusterChangedEvent event = nodesChangedEvent(nodes, nodes);
        assertFalse("precondition: this event reports no node change", event.nodesChanged());

        service.clusterChanged(event);

        // shared_limit=1 must now actually enforce (grant then reject), not report the shared tier unavailable.
        assertNotNull(awaitGrant(service, "b", 1));
        expectThrows(OpenSearchRejectedExecutionException.class, () -> awaitGrant(service, "b", 1));
    }

    public void testSameIdRestartRebuildsRingWithFreshNode() {
        // A restart keeps the persistent id but gets a new ephemeral id: the ring must rebuild with the fresh node.
        WorkloadGroupSharedThrottleService service = new WorkloadGroupSharedThrottleService(clusterService, threadPool, transportService);

        DiscoveryNode first = new DiscoveryNode(
            "n1",
            "n1",
            buildNewFakeTransportAddress(),
            Collections.emptyMap(),
            Set.of(DiscoveryNodeRole.DATA_ROLE),
            Version.CURRENT
        );
        deliverNodesChanged(service, DiscoveryNodes.builder().add(first).localNodeId("n1").build());
        assertSame("ring should hold the first node instance", first, service.ring().ownerFor("b").orElseThrow());

        // Same persistent id "n1", but a brand-new DiscoveryNode instance (fresh ephemeral id + transport address).
        DiscoveryNode restarted = new DiscoveryNode(
            "n1",
            "n1",
            buildNewFakeTransportAddress(),
            Collections.emptyMap(),
            Set.of(DiscoveryNodeRole.DATA_ROLE),
            Version.CURRENT
        );
        assertNotEquals("restarted node must not equal the old instance", first, restarted);
        deliverNodesChanged(service, DiscoveryNodes.builder().add(restarted).localNodeId("n1").build());

        assertSame("ring must have rebuilt with the restarted node instance", restarted, service.ring().ownerFor("b").orElseThrow());
    }

    public void testOnlyNodeChangesRebuildRingAfterFirstEvent() {
        WorkloadGroupSharedThrottleService service = newService();
        ThrottleOwnerSelector initial = service.ring();
        assertEquals(Set.of(localNode), initial.eligibleNodeSet());

        DiscoveryNode other = new DiscoveryNode(
            "other",
            "other",
            buildNewFakeTransportAddress(),
            Collections.emptyMap(),
            Set.of(DiscoveryNodeRole.DATA_ROLE),
            Version.CURRENT
        );
        DiscoveryNodes withOther = DiscoveryNodes.builder().add(localNode).add(other).localNodeId("local").build();
        // Deliberately inconsistent with the ring (a real applier never produces this): an event reporting no node change
        // whose state nevertheless holds another eligible node, so a skipped scan is observable as an unchanged ring.
        ClusterState state = clusterState(withOther, Map.of());
        ClusterChangedEvent unchanged = new ClusterChangedEvent("test", state, state);
        assertFalse("precondition: this event reports no node change", unchanged.nodesChanged());
        service.clusterChanged(unchanged);
        assertSame("an event without node changes must not rescan or rebuild the ring", initial, service.ring());

        deliverNodesChanged(service, withOther);
        assertEquals("a node change must rebuild the ring", Set.of(localNode, other), service.ring().eligibleNodeSet());
    }

    public void testPopRacingAnOwnershipLossReleasesThePermitAndAnswersNotOwner() {
        final int sharedLimit = 1;
        final DiscoveryNode remote = dataNode("remote-race");
        final DiscoveryNodes bothNodes = DiscoveryNodes.builder().add(localNode).add(remote).localNodeId(localNode.getId()).build();
        final String bucket = bucketOwnedBy(serviceWithRing(bothNodes), remote);

        WorkloadGroupSharedThrottleService service = newService();
        stubGroupFor(bucket, sharedLimit);
        Releasable holder = awaitGrant(service, bucket, sharedLimit);

        // The pop asks its holder whether its task was cancelled inside the release's compute, right before it records the
        // permit. Moving the bucket on that read lands the move between the pop and the answer's delivery. The settle the
        // move schedules is queued, so it cannot drain the ticket first.
        final QueuedExecutor generic = queuedGeneric();
        final AtomicBoolean moved = new AtomicBoolean();
        final TestHolder ticket = new TestHolder("popped", TestHolder.REPLY_TIMEOUT_NANOS) {
            @Override
            public boolean isCancelled() {
                if (moved.compareAndSet(false, true)) {
                    deliverNodesChanged(service, bothNodes);
                }
                return false;
            }
        };
        service.handleHold(holdRequest(bucket, sharedLimit, "popped", localNode), ticket);
        assertEquals(1, service.heldTickets(bucket));
        holder.close();

        assertTrue("the move landed inside the pop", moved.get());
        assertEquals(remote, service.ring().ownerFor(bucket).orElseThrow());
        assertEquals("the moved bucket's grant is answered not_owner", List.of(TicketOutcome.NOT_OWNER), ticket.outcomes);
        assertEquals("and its permit released", 0, service.tracker().inFlight(bucket));
        generic.runAll();
        assertEquals("answered once", 1, ticket.outcomes.size());
    }

    public void testLocalOwnerGrantsThenDeniesAtLimit() {
        WorkloadGroupSharedThrottleService service = newService();
        Releasable p1 = awaitGrant(service, "b", 1);
        assertNotNull(p1);
        expectThrows(OpenSearchRejectedExecutionException.class, () -> awaitGrant(service, "b", 1));
        // release frees the shared slot
        p1.close();
        assertNotNull(awaitGrant(service, "b", 1));
    }

    public void testDoubleCloseReleasesOnce() {
        WorkloadGroupSharedThrottleService service = newService();
        Releasable p = awaitGrant(service, "b", 2);
        assertNotNull(awaitGrant(service, "b", 2)); // second slot
        p.close();
        p.close(); // must not double-release
        // one slot still held, so only one more grant is available
        assertNotNull(awaitGrant(service, "b", 2));
        expectThrows(OpenSearchRejectedExecutionException.class, () -> awaitGrant(service, "b", 2));
    }

    public void testHasEligibleOwnerOnlyWhileTheRingHasADataNode() {
        WorkloadGroupSharedThrottleService service = new WorkloadGroupSharedThrottleService(clusterService, threadPool, transportService);
        assertFalse("no cluster state applied yet", service.hasEligibleOwner());

        DiscoveryNodes withData = DiscoveryNodes.builder().add(dataNode("data")).localNodeId("data").build();
        deliverNodesChanged(service, DiscoveryNodes.EMPTY_NODES, withData);
        assertTrue(service.hasEligibleOwner());

        DiscoveryNodes withoutData = DiscoveryNodes.builder().add(coordinatingOnlyNode("coord")).localNodeId("coord").build();
        deliverNodesChanged(service, withData, withoutData);
        assertFalse("a cluster without data nodes has no owner", service.hasEligibleOwner());
    }

    public void testEmptyRingIsUnavailable() {
        // Cluster with no eligible data node (coordinating/manager-only) => empty ring => unavailable. WorkloadGroupService
        // checks hasEligibleOwner first and treats shared_limit as unset, so this covers a ring that empties after that check.
        DiscoveryNode managerOnly = new DiscoveryNode(
            "m",
            "m",
            buildNewFakeTransportAddress(),
            Collections.emptyMap(),
            Set.of(DiscoveryNodeRole.CLUSTER_MANAGER_ROLE),
            Version.CURRENT
        );
        ClusterState state = Mockito.mock(ClusterState.class);
        when(state.nodes()).thenReturn(DiscoveryNodes.builder().add(managerOnly).localNodeId("m").build());
        when(clusterService.state()).thenReturn(state);
        when(clusterService.localNode()).thenReturn(managerOnly);

        WorkloadGroupSharedThrottleService service = newService();
        AtomicReference<Exception> failure = new AtomicReference<>();
        service.acquireAsync(
            "b",
            1,
            SharedThrottleTestPermits.NO_SUCH_TASK,
            false,
            ActionListener.wrap(p -> fail("must not admit: " + p), failure::set)
        );
        assertNotNull("listener must be invoked inline", failure.get());
        assertTrue("empty ring must report the shared tier unavailable", WorkloadGroupSharedThrottleService.isUnavailable(failure.get()));
    }

    public void testDisconnectedOwnerIsUnavailableWithoutSendingRequest() {
        // Ring owner is a remote data node (not the local node), so this is NOT the local short-circuit path.
        DiscoveryNode remote = new DiscoveryNode(
            "remote",
            "remote",
            buildNewFakeTransportAddress(),
            Collections.emptyMap(),
            Set.of(DiscoveryNodeRole.DATA_ROLE),
            Version.CURRENT
        );
        ClusterState state = Mockito.mock(ClusterState.class);
        // Only the remote node is a data node, so every bucket hashes to it; local is a coordinating-only node.
        when(state.nodes()).thenReturn(DiscoveryNodes.builder().add(remote).localNodeId("local").build());
        when(clusterService.state()).thenReturn(state);
        when(clusterService.localNode()).thenReturn(localNode);
        // The owner is known-disconnected.
        when(transportService.nodeConnected(remote)).thenReturn(false);

        WorkloadGroupSharedThrottleService service = newService();
        AtomicReference<Exception> failure = new AtomicReference<>();
        service.acquireAsync(
            "b",
            1,
            SharedThrottleTestPermits.NO_SUCH_TASK,
            false,
            ActionListener.wrap(p -> fail("must not admit: " + p), failure::set)
        );

        // An inline result proves the nodeConnected() pre-check fired: the mock cannot intercept the final sendRequest,
        // so sending would throw rather than complete the listener.
        assertNotNull("listener must be invoked inline (no RTT to a dead node)", failure.get());
        assertTrue("disconnected owner -> shared tier unavailable", WorkloadGroupSharedThrottleService.isUnavailable(failure.get()));
    }

    public void testAcquirePermitRequestSerializationRoundTrip() throws Exception {
        for (boolean hold : new boolean[] { false, true }) {
            AcquirePermitRequest original = new AcquirePermitRequest(
                "grp1:username:alice",
                42,
                "permit-xyz",
                123_456_789L,
                "coordinator-ephemeral-id",
                randomLongBetween(0, Long.MAX_VALUE),
                hold,
                12_345L
            );
            AcquirePermitRequest copy = copyWriteable(original, writableRegistry(), AcquirePermitRequest::new);
            assertEquals(original.bucketKey, copy.bucketKey);
            assertEquals(original.sharedLimit, copy.sharedLimit);
            assertEquals(original.permitId, copy.permitId);
            assertEquals(
                "the owner applies its own TTL, whatever the sender held",
                WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS,
                copy.ttlNanos
            );
            assertEquals(original.coordinatorId, copy.coordinatorId);
            assertEquals(original.coordinatorTaskId, copy.coordinatorTaskId);
            assertEquals(hold, copy.hold);
            assertEquals(
                "only a hold carries its timeout",
                hold ? 12_345L : WorkloadGroupSharedThrottleService.DEFAULT_HOLD_TIMEOUT_MILLIS,
                copy.holdTimeoutMillis
            );
        }
    }

    public void testAcquirePermitResponseSerializationRoundTrip() throws Exception {
        for (AcquirePermitResponse original : List.of(
            AcquirePermitResponse.GRANTED,
            AcquirePermitResponse.GRANTED_FROM_QUEUE,
            AcquirePermitResponse.DENIED,
            AcquirePermitResponse.NOT_OWNER,
            AcquirePermitResponse.EXPIRED,
            AcquirePermitResponse.CANCELLED
        )) {
            AcquirePermitResponse copy = copyWriteable(original, writableRegistry(), AcquirePermitResponse::new);
            assertEquals(original.granted, copy.granted);
            assertEquals(original.notOwner, copy.notOwner);
            assertEquals(original.expired, copy.expired);
            assertEquals(original.cancelled, copy.cancelled);
            assertEquals(original.queued, copy.queued);
            assertEquals(original.outcome(), copy.outcome());
            assertTrue("this build's answers show it handles holds", copy.ownerHandlesHolds);
        }
    }

    public void testAcquireResponseCarriesAtMostOneOutcome() throws Exception {
        for (TicketOutcome outcome : TicketOutcome.values()) {
            for (boolean queued : new boolean[] { false, true }) {
                AcquirePermitResponse response = AcquirePermitResponse.of(outcome, queued);
                assertEquals(outcome, response.outcome());
                assertEquals("queued applies to a grant only", outcome == TicketOutcome.GRANTED && queued, response.queued);
            }
        }
        final List<String> outcomeKeys = List.of(
            AcquirePermitResponse.KEY_GRANTED,
            AcquirePermitResponse.KEY_NOT_OWNER,
            AcquirePermitResponse.KEY_EXPIRED,
            AcquirePermitResponse.KEY_CANCELLED
        );
        for (String first : outcomeKeys) {
            for (String second : outcomeKeys) {
                if (first.equals(second)) {
                    continue;
                }
                Map<String, Object> body = fullAcquireResponseBody();
                body.put(first, true);
                body.put(second, true);
                StreamInput in = bodyBytes(body, false);
                expectThrows(IllegalStateException.class, () -> new AcquirePermitResponse(in));
            }
        }
    }

    public void testFormerOwnerRefusesAcquireAndKeepsItsRecords() {
        DiscoveryNode newOwner = dataNode("other");
        DiscoveryNodes moved = DiscoveryNodes.builder().add(localNode).add(newOwner).localNodeId("local").build();
        String key = bucketOwnedBy(serviceWithRing(moved), newOwner);

        // Single data node: this node owns the bucket and grants a permit that is still in flight.
        WorkloadGroupSharedThrottleService service = newService();
        assertTrue(service.handleAcquire(acquireRequest(key, "held")).granted);

        // The bucket moves to another node; a coordinator still on the old ring keeps routing acquires here.
        deliverNodesChanged(service, moved);
        WorkloadGroupSharedThrottleService.AcquirePermitResponse response = service.handleAcquire(acquireRequest(key, "stale"));
        assertFalse("a former owner must not grant against its stale counter", response.granted);
        assertTrue("the refusal must say not_owner, not denied", response.notOwner);
        assertEquals("existing records drain by release or TTL, never cleared", 1, service.tracker().inFlight(key));
    }

    public void testJoiningNodeGrantsBeforeItsFirstClusterStateInsteadOfRefusing() {
        // Coordinators that applied this node's join route its buckets here before it applies its own first cluster state.
        WorkloadGroupSharedThrottleService joining = new WorkloadGroupSharedThrottleService(clusterService, threadPool, transportService);
        WorkloadGroupSharedThrottleService.AcquirePermitResponse early = joining.handleAcquire(acquireRequest("b", "early"));
        assertTrue("an empty, never-initialized ring must not refuse as not_owner", early.granted);
        assertEquals(1, joining.tracker().inFlight("b"));

        // Once its ring is built, ownership is enforced again, and the early record stays counted until it drains.
        DiscoveryNode other = dataNode("other");
        DiscoveryNodes nodes = DiscoveryNodes.builder().add(localNode).add(other).localNodeId("local").build();
        String notOwned = bucketOwnedBy(serviceWithRing(nodes), other);
        deliverNodesChanged(joining, nodes);
        assertTrue(joining.handleAcquire(acquireRequest(notOwned, "after")).notOwner);
        assertEquals(0, joining.tracker().inFlight(notOwned));
        assertEquals(1, joining.tracker().inFlight("b"));
    }

    public void testOwnershipLostAfterTrackerAcquireReturnsThePermit() {
        DiscoveryNode newOwner = dataNode("other");
        DiscoveryNodes moved = DiscoveryNodes.builder().add(localNode).add(newOwner).localNodeId("local").build();
        String key = bucketOwnedBy(serviceWithRing(moved), newOwner); // owned locally now, by newOwner after the move

        // The tracker reads its clock once per acquire, after the ownership check and before it grants, so a clock that
        // moves the bucket on that read lands the move between the grant and the post-acquire re-check.
        // Owner side (handleAcquire).
        RingMovingClock ownerClock = new RingMovingClock();
        WorkloadGroupSharedThrottleService owner = newService(ownerClock);
        ownerClock.onNextRead(() -> deliverNodesChanged(owner, moved));
        Mockito.clearInvocations(clusterService);
        WorkloadGroupSharedThrottleService.AcquirePermitResponse response = owner.handleAcquire(acquireRequest(key, "racy"));
        assertTrue("the bucket must move during the tracker acquire", ownerClock.fired());
        // Once for the ownership check and once for the post-acquire re-check; a refusal before the grant reads it once.
        Mockito.verify(clusterService, Mockito.times(2)).localNode();
        assertTrue(response.notOwner);
        assertEquals("the permit acquired before the swap must be returned", 0, owner.tracker().inFlight(key));

        // Coordinator-side local short-circuit (acquireAsync).
        RingMovingClock localClock = new RingMovingClock();
        WorkloadGroupSharedThrottleService local = newService(localClock);
        localClock.onNextRead(() -> deliverNodesChanged(local, moved));
        Mockito.clearInvocations(clusterService);
        AtomicReference<Exception> failure = new AtomicReference<>();
        local.acquireAsync(
            key,
            5,
            SharedThrottleTestPermits.NO_SUCH_TASK,
            false,
            ActionListener.wrap(p -> fail("must not admit: " + p), failure::set)
        );
        assertTrue("the bucket must move during the tracker acquire", localClock.fired());
        // Once to build the request and once for the post-acquire re-check.
        Mockito.verify(clusterService, Mockito.times(2)).localNode();
        assertTrue(
            "lost ownership mid-acquire must report the shared tier unavailable",
            WorkloadGroupSharedThrottleService.isUnavailable(failure.get())
        );
        assertEquals(0, local.tracker().inFlight(key));
    }

    // A clock that runs a one-shot action on its next read; always reads zero.
    private static final class RingMovingClock implements LongSupplier {
        private final AtomicReference<Runnable> next = new AtomicReference<>();
        private final AtomicBoolean fired = new AtomicBoolean();

        void onNextRead(Runnable action) {
            next.set(action);
        }

        boolean fired() {
            return fired.get();
        }

        @Override
        public long getAsLong() {
            Runnable action = next.getAndSet(null);
            if (action != null) {
                action.run();
                fired.set(true);
            }
            return 0L;
        }
    }

    private static WorkloadGroupSharedThrottleService.AcquirePermitRequest acquireRequest(String key, String permitId) {
        return acquireRequest(key, permitId, "coord");
    }

    private static WorkloadGroupSharedThrottleService.AcquirePermitRequest acquireRequest(
        String key,
        String permitId,
        String coordinatorId
    ) {
        return new WorkloadGroupSharedThrottleService.AcquirePermitRequest(
            key,
            5,
            permitId,
            WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS,
            coordinatorId,
            SharedThrottleTestPermits.NO_SUCH_TASK,
            false
        );
    }

    private static DiscoveryNode coordinatingOnlyNode(String id) {
        return new DiscoveryNode(id, id, buildNewFakeTransportAddress(), Collections.emptyMap(), Set.of(), Version.CURRENT);
    }

    private void deliverNodesChanged(WorkloadGroupSharedThrottleService service, DiscoveryNodes previousNodes, DiscoveryNodes nodes) {
        service.clusterChanged(nodesChangedEvent(previousNodes, nodes));
    }

    // A membership change that leaves the workload group metadata alone.
    private static ClusterChangedEvent nodesChangedEvent(DiscoveryNodes previousNodes, DiscoveryNodes nodes) {
        return new ClusterChangedEvent("test", clusterState(nodes, Map.of()), clusterState(previousNodes, Map.of()));
    }

    public void testCheckQueueOverflowExtendsPermitsInsteadOfStrandingThem() {
        AtomicLong now = new AtomicLong();
        // An executor that never runs the drain, so the queue fills up.
        when(threadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(Mockito.mock(ExecutorService.class));
        WorkloadGroupSharedThrottleService service = new WorkloadGroupSharedThrottleService(
            clusterService,
            threadPool,
            transportService,
            WorkloadGroupSharedThrottleService.ACQUIRE_TIMEOUT,
            now::get
        );
        deliverNodesChanged(service, clusterService.state().nodes());
        int permits = WorkloadGroupSharedThrottleService.MAX_QUEUED_CHECKS + 1;
        for (int i = 0; i < permits; i++) {
            assertTrue(
                tryAcquire(
                    service.tracker(),
                    "b",
                    permits,
                    "p" + i,
                    WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS,
                    localNode.getEphemeralId(),
                    i + 1
                )
            );
        }

        now.addAndGet(WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS + 1);
        service.tracker().sweepExpired();
        assertEquals(WorkloadGroupSharedThrottleService.MAX_QUEUED_CHECKS, service.queuedChecks().size());
        assertEquals("the overflowing permit stays counted", permits, service.tracker().inFlight("b"));

        // The overflowing permit was extended rather than left pending: once the extension passes, a scan collects it again.
        service.queuedChecks().clear();
        now.addAndGet(WorkloadGroupSharedThrottleService.FAILED_CHECK_TTL.nanos() + 1);
        service.tracker().sweepExpired();
        assertEquals(1, service.queuedChecks().size());
    }

    public void testRemovedCoordinatorPermitsArePurged() {
        // Coordinating-only peers: the ring stays on the single local data node, so this node owns every bucket.
        DiscoveryNode leaving = coordinatingOnlyNode("leaving");
        DiscoveryNode staying = coordinatingOnlyNode("staying");
        DiscoveryNodes before = DiscoveryNodes.builder().add(localNode).add(leaving).add(staying).localNodeId("local").build();
        WorkloadGroupSharedThrottleService service = newService();
        deliverNodesChanged(service, clusterService.state().nodes(), before);

        assertTrue(service.handleAcquire(acquireRequest("b", "from-leaving-1", leaving.getEphemeralId())).granted);
        assertTrue(service.handleAcquire(acquireRequest("c", "from-leaving-2", leaving.getEphemeralId())).granted);
        assertTrue(service.handleAcquire(acquireRequest("b", "from-staying", staying.getEphemeralId())).granted);
        assertTrue(service.handleAcquire(acquireRequest("b", "from-other", "other-coordinator")).granted);
        assertNotNull(awaitGrant(service, "b", 5)); // local coordinator

        deliverNodesChanged(service, before, DiscoveryNodes.builder().add(localNode).add(staying).localNodeId("local").build());
        assertEquals("only the departed coordinator's permits are purged", 3, service.tracker().inFlight("b"));
        assertEquals("its permits in every bucket are purged", 0, service.tracker().inFlight("c"));
    }

    public void testSameIdRestartPurgesTheOldIncarnationsPermits() {
        DiscoveryNode firstIncarnation = coordinatingOnlyNode("restarting");
        DiscoveryNode secondIncarnation = coordinatingOnlyNode("restarting"); // same persistent id, new ephemeral id
        assertNotEquals(firstIncarnation.getEphemeralId(), secondIncarnation.getEphemeralId());
        DiscoveryNodes before = DiscoveryNodes.builder().add(localNode).add(firstIncarnation).localNodeId("local").build();
        DiscoveryNodes after = DiscoveryNodes.builder().add(localNode).add(secondIncarnation).localNodeId("local").build();
        WorkloadGroupSharedThrottleService service = newService();
        deliverNodesChanged(service, clusterService.state().nodes(), before);

        assertTrue(service.handleAcquire(acquireRequest("b", "old", firstIncarnation.getEphemeralId())).granted);
        // The new incarnation can reach the owner before the owner applies the restart: its permit must survive the purge.
        assertTrue(
            tryAcquire(
                service.tracker(),
                "b",
                5,
                "new",
                WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS,
                secondIncarnation.getEphemeralId()
            )
        );

        // The old incarnation holds a ticket, though this owner is not connected to it, since the answer goes back on its own
        // channel. The new one's hold, sent before the owner applied the restart, is answered at once, as it is no member yet.
        when(transportService.nodeConnected(firstIncarnation)).thenReturn(false);
        final String ticketed = groupBucketKey("restart");
        stubGroupFor(ticketed, 1);
        assertTrue(tryAcquire(service.tracker(), ticketed, 1, "full", PERMIT_TTL_NANOS, "other"));
        final TestHolder fromOld = TestHolder.remote("fromOld");
        service.handleHold(holdRequest(ticketed, 1, "old-ticket", firstIncarnation), fromOld);
        final TestHolder fromNewEarly = TestHolder.remote("fromNewEarly");
        service.handleHold(holdRequest(ticketed, 1, "new-early", secondIncarnation), fromNewEarly);
        assertEquals(List.of(TicketOutcome.DENIED), fromNewEarly.outcomes);
        assertEquals(1, service.heldTickets(ticketed));

        ClusterChangedEvent restart = nodesChangedEvent(before, after);
        assertTrue("precondition: the restart must register as a node change", restart.nodesChanged());
        service.clusterChanged(restart);
        assertEquals("only the old incarnation's permit is purged", 1, service.tracker().inFlight("b"));
        assertEquals("and its held ticket is answered cancelled", List.of(TicketOutcome.CANCELLED), fromOld.outcomes);
        assertEquals(0, service.heldTickets(ticketed));
        final TestHolder fromNew = TestHolder.remote("fromNew");
        service.handleHold(holdRequest(ticketed, 1, "new-ticket", secondIncarnation), fromNew);
        assertEquals("the new incarnation's ticket is held once the restart is applied", List.of(), fromNew.outcomes);
        assertEquals(1, service.heldTickets(ticketed));
        service.tracker().releaseAllFrom(Set.of(secondIncarnation.getEphemeralId()), new ArrayList<>());
        assertEquals("the survivor belongs to the new incarnation", 0, service.tracker().inFlight("b"));
    }

    public void testCoordinatorPurgeDropsItsTicketsAndPopsOncePerFreedSlot() {
        // The purge on the cluster applier thread drops a departed coordinator's permit and ticket. Its held ticket is
        // answered cancelled, and the freed slot is popped by the settle that follows, both on GENERIC.
        final String groupId = "purge";
        final String bucket = groupBucketKey(groupId);
        DiscoveryNode leaving = coordinatingOnlyNode("leaving");
        DiscoveryNodes before = DiscoveryNodes.builder().add(localNode).add(leaving).localNodeId("local").build();
        DiscoveryNodes after = DiscoveryNodes.builder().add(localNode).localNodeId("local").build();
        ClusterState state = clusterState(before, Map.of(groupId, sharedLimitGroup(groupId, 1, Settings.EMPTY)));
        when(clusterService.state()).thenReturn(state);
        WorkloadGroupSharedThrottleService service = newService();
        deliverNodesChanged(service, clusterService.state().nodes(), before);
        final List<Releasable> admitted = parkRequests(service, bucket, 1);

        assertTrue(service.handleAcquire(acquireRequest(bucket, "held-by-leaving", leaving.getEphemeralId())).granted);
        final TestHolder leavingTicket = TestHolder.remote("leavingTicket");
        service.handleHold(holdRequest(bucket, 1, "leaving-ticket", leaving), leavingTicket);
        service.ensureTickets(bucket);
        assertEquals("the leaving coordinator's ticket is first, this node's second", 2, service.heldTickets(bucket));

        final QueuedExecutor generic = queuedGeneric();
        deliverNodesChanged(service, before, after);
        assertEquals("the purge freed the permit", 0, service.tracker().inFlight(bucket));
        assertEquals("but answers nothing on the applier thread", List.of(), leavingTicket.outcomes);
        assertEquals(0, admitted.size());
        generic.runAll();
        assertEquals("the departed coordinator's ticket is cancelled", List.of(TicketOutcome.CANCELLED), leavingTicket.outcomes);
        assertEquals("the freed slot pops this node's ticket", 1, admitted.size());
        assertEquals(1, service.tracker().inFlight(bucket));
        assertEquals(0, service.heldTickets(bucket));
    }

    public void testTaskCheckUsesExistingTaskManagerAndCountsCancelledTasks() {
        TaskManager taskManager = Mockito.mock(TaskManager.class);
        when(transportService.getTaskManager()).thenReturn(taskManager);
        SearchTask task = new SearchTask(42, "transport", "indices:data/read/search", () -> "search", TaskId.EMPTY_TASK_ID, Map.of());
        task.cancel("still stopping");
        when(taskManager.getTask(42)).thenReturn(task);
        when(taskManager.getTask(41)).thenReturn(searchTask(41));
        WorkloadGroupSharedThrottleService service = newService();
        TaskCheckRequest request = new TaskCheckRequest(localNode.getEphemeralId(), new long[] { 41, 42, 43 });
        assertArrayEquals(new boolean[] { true, true, false }, service.checkTasks(request).active);
        Mockito.verify(taskManager).getTask(41);
        Mockito.verify(taskManager).getTask(42);
        Mockito.verify(taskManager).getTask(43);
        Mockito.verifyNoMoreInteractions(taskManager);

        // A WAITING request holds no shared permit, so a permit recorded for its task is a grant whose reply was lost.
        // Reported active, it would be renewed for as long as the request waits.
        WorkloadGroupQueueService queue = wireQueue(service, (bucketKey, permit) -> NOT_ADMITTED);
        when(queue.isWaiting(41L)).thenReturn(true);
        assertArrayEquals(new boolean[] { false, true, false }, service.checkTasks(request).active);
    }

    // A RELEASE that overtook its own held acquire tombstoned the id, so the acquire is refused cancelled, though the bucket
    // has room, and the refusal is logged.
    @TestLogging(value = "org.opensearch.wlm.WorkloadGroupSharedThrottleService:DEBUG", reason = "checks the tombstone refusal log")
    public void testHoldWithAReleasedIdIsAnsweredCancelledAndLogged() throws Exception {
        final String bucket = groupBucketKey("tombstoned");
        final WorkloadGroupSharedThrottleService service = newService();
        stubGroupFor(bucket, 1);
        service.handleRelease(new WorkloadGroupSharedThrottleService.ReleasePermitRequest(bucket, "overtaken"));
        final TestHolder overtaken = TestHolder.remote("overtaken");
        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(WorkloadGroupSharedThrottleService.class))) {
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation(
                    "tombstone refusal",
                    WorkloadGroupSharedThrottleService.class.getCanonicalName(),
                    Level.DEBUG,
                    "Refused a held shared-throttle acquire for bucket [" + bucket + "] and permit [overtaken]*"
                )
            );
            service.handleHold(holdRequest(bucket, 1, "overtaken", localNode), overtaken);
            appender.assertAllExpectationsMatched();
        }
        assertEquals(List.of(TicketOutcome.CANCELLED), overtaken.outcomes);
        assertEquals("and records nothing", 0, service.tracker().inFlight(bucket));
    }

    public void testTaskCheckRejectsAnotherCoordinatorIncarnation() {
        TaskManager taskManager = Mockito.mock(TaskManager.class);
        when(transportService.getTaskManager()).thenReturn(taskManager);
        WorkloadGroupSharedThrottleService service = newService();
        expectThrows(IllegalStateException.class, () -> service.checkTasks(new TaskCheckRequest("old-incarnation", new long[] { 42 })));
        Mockito.verifyNoInteractions(taskManager);
    }

    public void testTaskCheckRequestSerializationRoundTrip() throws Exception {
        long[] ids = new long[WorkloadGroupSharedThrottleService.MAX_TASKS_PER_CHECK];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = randomLongBetween(0, Long.MAX_VALUE);
        }
        TaskCheckRequest original = new TaskCheckRequest("coordinator", ids);
        TaskCheckRequest copy = copyWriteable(original, writableRegistry(), TaskCheckRequest::new);
        assertEquals(original.coordinatorId, copy.coordinatorId);
        assertArrayEquals(original.taskIds, copy.taskIds);
    }

    public void testTaskCheckResponseSerializationRoundTrip() throws Exception {
        boolean[] active = new boolean[WorkloadGroupSharedThrottleService.MAX_TASKS_PER_CHECK];
        for (int i = 0; i < active.length; i++) {
            active[i] = randomBoolean();
        }
        TaskCheckResponse original = new TaskCheckResponse(active);
        TaskCheckResponse copy = copyWriteable(original, writableRegistry(), TaskCheckResponse::new);
        assertArrayEquals(original.active, copy.active);
    }

    public void testTaskCheckRequestIgnoresFieldsAddedByANewerPeer() throws Exception {
        Map<String, Object> body = new HashMap<>();
        body.put(TaskCheckRequest.KEY_COORDINATOR, "coordinator");
        body.put(TaskCheckRequest.KEY_TASK_IDS, List.of(7L, 8L));
        body.put("future_include_cancelled", true);
        body.put("future_list", List.of("a", "b"));
        StreamInput in = bodyBytes(body, true);
        TaskCheckRequest parsed = new TaskCheckRequest(in);
        assertEquals("coordinator", parsed.coordinatorId);
        assertArrayEquals(new long[] { 7L, 8L }, parsed.taskIds);
        assertEquals("unknown keys must be consumed, not left as trailing bytes", 0, in.available());
    }

    public void testTaskCheckResponseIgnoresFieldsAddedByANewerPeer() throws Exception {
        Map<String, Object> body = new HashMap<>();
        body.put(TaskCheckResponse.KEY_ACTIVE, List.of(false, true));
        body.put("future_cancelled", List.of(false, false));
        StreamInput in = bodyBytes(body, false);
        assertArrayEquals(new boolean[] { false, true }, new TaskCheckResponse(in).active);
        assertEquals(0, in.available());
    }

    public void testTaskCheckMessagesAreStrict() throws Exception {
        Map<String, Object> full = new HashMap<>();
        full.put(TaskCheckRequest.KEY_COORDINATOR, "coordinator");
        full.put(TaskCheckRequest.KEY_TASK_IDS, List.of(7L));
        for (String omitted : full.keySet()) {
            Map<String, Object> partial = new HashMap<>(full);
            partial.remove(omitted);
            IllegalStateException e = expectThrows(IllegalStateException.class, () -> new TaskCheckRequest(bodyBytes(partial, true)));
            assertTrue(e.getMessage(), e.getMessage().contains(omitted));
        }
        expectThrows(IllegalStateException.class, () -> new TaskCheckResponse(bodyBytes(new HashMap<>(), false)));
    }

    public void testTaskCheckMessagesRejectElementsOfTheWrongType() throws Exception {
        Map<String, Object> request = new HashMap<>();
        request.put(TaskCheckRequest.KEY_COORDINATOR, "coordinator");
        request.put(TaskCheckRequest.KEY_TASK_IDS, List.of(7L, "eight"));
        expectThrows(IllegalStateException.class, () -> new TaskCheckRequest(bodyBytes(request, true)));
        Map<String, Object> response = new HashMap<>();
        response.put(TaskCheckResponse.KEY_ACTIVE, List.of(true, 1));
        expectThrows(IllegalStateException.class, () -> new TaskCheckResponse(bodyBytes(response, false)));
    }

    public void testTaskCheckRejectsOversizedPayloads() throws Exception {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            new TaskCheckRequest("coordinator", new long[WorkloadGroupSharedThrottleService.MAX_TASKS_PER_CHECK + 1]).writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                expectThrows(IOException.class, () -> new TaskCheckRequest(in));
            }
        }
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            new TaskCheckResponse(new boolean[WorkloadGroupSharedThrottleService.MAX_TASKS_PER_CHECK + 1]).writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                expectThrows(IOException.class, () -> new TaskCheckResponse(in));
            }
        }
    }

    public void testReleasePermitResponseIgnoresFieldsAddedByANewerPeer() throws Exception {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            WorkloadGroupSharedThrottleService.ReleasePermitResponse.INSTANCE.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                new WorkloadGroupSharedThrottleService.ReleasePermitResponse(in);
                assertEquals(0, in.available());
            }
        }
        Map<String, Object> body = new HashMap<>();
        body.put("future_was_known", true);
        StreamInput in = bodyBytes(body, false);
        new WorkloadGroupSharedThrottleService.ReleasePermitResponse(in);
        assertEquals("unknown keys must be consumed, not left as trailing bytes", 0, in.available());
    }

    private static DiscoveryNode dataNode(String id) {
        return dataNode(id, Version.CURRENT);
    }

    private static DiscoveryNode dataNode(String id, Version version) {
        return new DiscoveryNode(
            id,
            id,
            buildNewFakeTransportAddress(),
            Collections.emptyMap(),
            Set.of(DiscoveryNodeRole.DATA_ROLE),
            version
        );
    }

    private WorkloadGroupSharedThrottleService serviceWithRing(DiscoveryNodes nodes) {
        WorkloadGroupSharedThrottleService service = new WorkloadGroupSharedThrottleService(clusterService, threadPool, transportService);
        deliverNodesChanged(service, nodes);
        return service;
    }

    // A whole-group bucket key, so a ticket can wait in it once its group is stubbed (see stubGroupFor).
    private static String bucketOwnedBy(WorkloadGroupSharedThrottleService service, DiscoveryNode owner) {
        for (int i = 0; i < 10000; i++) {
            String candidate = groupBucketKey("bucket-" + i);
            if (service.ring().ownerFor(candidate).filter(owner::equals).isPresent()) {
                return candidate;
            }
        }
        throw new AssertionError("no bucket owned by " + owner);
    }

    public void testReleasePermitRequestSerializationRoundTrip() throws Exception {
        WorkloadGroupSharedThrottleService.ReleasePermitRequest original = new WorkloadGroupSharedThrottleService.ReleasePermitRequest(
            "grp1:group",
            "permit-abc"
        );
        WorkloadGroupSharedThrottleService.ReleasePermitRequest copy = copyWriteable(
            original,
            writableRegistry(),
            WorkloadGroupSharedThrottleService.ReleasePermitRequest::new
        );
        assertEquals(original.bucketKey, copy.bucketKey);
        assertEquals(original.permitId, copy.permitId);

        // A release only names the permit. An unused ticket grant is returned by the same RELEASE, with no flag.
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            original.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                TaskId.readFromStream(in); // TransportRequest preamble
                assertEquals(
                    Set.of(
                        WorkloadGroupSharedThrottleService.ReleasePermitRequest.KEY_BUCKET,
                        WorkloadGroupSharedThrottleService.ReleasePermitRequest.KEY_PERMIT_ID
                    ),
                    in.readMap(StreamInput::readString, StreamInput::readGenericValue).keySet()
                );
            }
        }
    }

    // Serde tolerance: bodies are written by hand to stand in for another build's writer.

    private static StreamInput bodyBytes(Map<String, Object> body, boolean withTaskPreamble) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        if (withTaskPreamble) {
            TaskId.EMPTY_TASK_ID.writeTo(out); // TransportRequest preamble that super(in) consumes; responses have none
        }
        out.writeMap(body, StreamOutput::writeString, StreamOutput::writeGenericValue);
        return out.bytes().streamInput();
    }

    // The body keys a request writes.
    private static Set<String> writtenRequestKeys(TransportRequest request) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            request.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                TaskId.readFromStream(in); // TransportRequest preamble
                return in.readMap(StreamInput::readString, StreamInput::readGenericValue).keySet();
            }
        }
    }

    // Every key a current writer sends for a hold, so tolerance and strictness tests start from a complete body.
    private static Map<String, Object> fullAcquireRequestBody() {
        Map<String, Object> body = new HashMap<>();
        body.put(AcquirePermitRequest.KEY_BUCKET, "grp1:group");
        body.put(AcquirePermitRequest.KEY_SHARED_LIMIT, 5);
        body.put(AcquirePermitRequest.KEY_PERMIT_ID, "permit-abc");
        body.put(AcquirePermitRequest.KEY_COORDINATOR, "eph-coordinator");
        body.put(AcquirePermitRequest.KEY_COORDINATOR_TASK_ID, 7L);
        body.put(AcquirePermitRequest.KEY_HOLD, true);
        body.put(AcquirePermitRequest.KEY_HOLD_TIMEOUT, 45_000L);
        return body;
    }

    private static Map<String, Object> fullAcquireResponseBody() {
        Map<String, Object> body = new HashMap<>();
        body.put(AcquirePermitResponse.KEY_GRANTED, false);
        body.put(AcquirePermitResponse.KEY_NOT_OWNER, false);
        body.put(AcquirePermitResponse.KEY_EXPIRED, false);
        body.put(AcquirePermitResponse.KEY_CANCELLED, false);
        body.put(AcquirePermitResponse.KEY_QUEUED, true);
        return body;
    }

    private static Map<String, Object> fullReleaseRequestBody() {
        Map<String, Object> body = new HashMap<>();
        body.put(WorkloadGroupSharedThrottleService.ReleasePermitRequest.KEY_BUCKET, "grp1:group");
        body.put(WorkloadGroupSharedThrottleService.ReleasePermitRequest.KEY_PERMIT_ID, "permit-abc");
        return body;
    }

    // Adds fields a newer peer might send, of every type readGenericValue knows.
    private static Map<String, Object> withFutureFields(Map<String, Object> body) {
        Map<String, Object> extended = new HashMap<>(body);
        extended.put("future_flag", true);
        extended.put("future_reason", "at_limit");
        extended.put("future_retry_after_millis", 250L);
        extended.put("future_list", List.of("a", "b"));
        extended.put("future_null", null);
        return extended;
    }

    // Every key of a complete body is required: dropping any one fails decoding, naming it, rather than being guessed.
    private static void assertEveryKeyRequired(
        Map<String, Object> full,
        boolean request,
        CheckedFunction<StreamInput, ?, IOException> reader
    ) throws IOException {
        for (String omitted : full.keySet()) {
            Map<String, Object> partial = new HashMap<>(full);
            partial.remove(omitted);
            StreamInput in = bodyBytes(partial, request);
            IllegalStateException e = expectThrows(IllegalStateException.class, () -> reader.apply(in));
            assertTrue(e.getMessage(), e.getMessage().contains(omitted));
        }
    }

    public void testAcquirePermitRequestIgnoresFieldsAddedByANewerPeer() throws Exception {
        Map<String, Object> body = withFutureFields(fullAcquireRequestBody());
        body.put("ttl_nanos", 1_000L); // not part of the format: the owner applies its own TTL
        body.put("requesting_node_id", "node-coordinator"); // not part of the format either: an older dev build sent it
        StreamInput in = bodyBytes(body, true);
        WorkloadGroupSharedThrottleService.AcquirePermitRequest parsed = new WorkloadGroupSharedThrottleService.AcquirePermitRequest(in);
        assertEquals("grp1:group", parsed.bucketKey);
        assertEquals(5, parsed.sharedLimit);
        assertEquals("permit-abc", parsed.permitId);
        assertEquals(WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS, parsed.ttlNanos);
        assertEquals("eph-coordinator", parsed.coordinatorId);
        assertEquals(7L, parsed.coordinatorTaskId);
        assertTrue(parsed.hold);
        assertEquals(45_000L, parsed.holdTimeoutMillis);
        assertEquals("unknown keys must be consumed, not left as trailing bytes", 0, in.available());
    }

    public void testAcquirePermitRequestIsStrict() throws Exception {
        // Every field that shipped with throttling (3.10) is required, so a missing one fails decoding (reported unavailable).
        Map<String, Object> baseline = fullAcquireRequestBody();
        baseline.remove(AcquirePermitRequest.KEY_HOLD);
        baseline.remove(AcquirePermitRequest.KEY_HOLD_TIMEOUT);
        assertEveryKeyRequired(baseline, true, AcquirePermitRequest::new);
    }

    // hold and hold_timeout_ms postdate 3.10, so an acquire from a 3.10 coordinator, which lacks them, reads as a probe. A
    // present value must have the field's type, and a timeout out of range is clamped, at most to half the tombstone TTL,
    // so a tombstone outlives every requester timeout the owner applies.
    public void testAcquirePermitRequestWithoutHoldReadsAsFalse() throws Exception {
        Map<String, Object> body = fullAcquireRequestBody();
        body.remove(AcquirePermitRequest.KEY_HOLD);
        body.remove(AcquirePermitRequest.KEY_HOLD_TIMEOUT);
        StreamInput in = bodyBytes(body, true);
        AcquirePermitRequest parsed = new AcquirePermitRequest(in);
        assertFalse(parsed.hold);
        assertEquals(WorkloadGroupSharedThrottleService.DEFAULT_HOLD_TIMEOUT_MILLIS, parsed.holdTimeoutMillis);
        assertEquals("grp1:group", parsed.bucketKey);
        assertEquals(0, in.available());

        Map<String, Object> holdWithoutTimeout = fullAcquireRequestBody();
        holdWithoutTimeout.remove(AcquirePermitRequest.KEY_HOLD_TIMEOUT);
        AcquirePermitRequest defaulted = new AcquirePermitRequest(bodyBytes(holdWithoutTimeout, true));
        assertTrue(defaulted.hold);
        assertEquals(WorkloadGroupSharedThrottleService.DEFAULT_HOLD_TIMEOUT_MILLIS, defaulted.holdTimeoutMillis);

        assertEquals(TOMBSTONE_TTL.millis() / 2, WorkloadGroupSharedThrottleService.MAX_HOLD_TIMEOUT_MILLIS);
        assertTrue("this build's own timeout is never clamped", HOLD_REPLY_TIMEOUT.millis() <= TOMBSTONE_TTL.millis() / 2);
        Map<String, Object> huge = fullAcquireRequestBody();
        huge.put(AcquirePermitRequest.KEY_HOLD_TIMEOUT, TOMBSTONE_TTL.millis());
        assertEquals(TOMBSTONE_TTL.millis() / 2, new AcquirePermitRequest(bodyBytes(huge, true)).holdTimeoutMillis);
        huge.put(AcquirePermitRequest.KEY_HOLD_TIMEOUT, Long.MAX_VALUE);
        assertEquals(TOMBSTONE_TTL.millis() / 2, new AcquirePermitRequest(bodyBytes(huge, true)).holdTimeoutMillis);
        huge.put(AcquirePermitRequest.KEY_HOLD_TIMEOUT, -5);
        assertEquals(0L, new AcquirePermitRequest(bodyBytes(huge, true)).holdTimeoutMillis);

        Map<String, Object> wrongHold = fullAcquireRequestBody();
        wrongHold.put(AcquirePermitRequest.KEY_HOLD, "true");
        StreamInput wrongHoldType = bodyBytes(wrongHold, true);
        expectThrows(IllegalStateException.class, () -> new AcquirePermitRequest(wrongHoldType));
        Map<String, Object> wrongTimeout = fullAcquireRequestBody();
        wrongTimeout.put(AcquirePermitRequest.KEY_HOLD_TIMEOUT, "30s");
        StreamInput wrongTimeoutType = bodyBytes(wrongTimeout, true);
        expectThrows(IllegalStateException.class, () -> new AcquirePermitRequest(wrongTimeoutType));
    }

    public void testAcquirePermitRequestAcceptsAWidenedNumericType() throws Exception {
        // A peer that widens shared_limit to a long must still interoperate.
        Map<String, Object> body = fullAcquireRequestBody();
        body.put(WorkloadGroupSharedThrottleService.AcquirePermitRequest.KEY_SHARED_LIMIT, 5L);
        WorkloadGroupSharedThrottleService.AcquirePermitRequest parsed = new WorkloadGroupSharedThrottleService.AcquirePermitRequest(
            bodyBytes(body, true)
        );
        assertEquals(5, parsed.sharedLimit);
    }

    public void testAcquirePermitResponseIgnoresFieldsAddedByANewerPeer() throws Exception {
        StreamInput in = bodyBytes(withFutureFields(fullAcquireResponseBody()), false); // TransportResponse has no TaskId preamble
        AcquirePermitResponse parsed = new AcquirePermitResponse(in);
        assertFalse(parsed.granted);
        assertFalse(parsed.notOwner);
        assertFalse(parsed.expired);
        assertFalse(parsed.cancelled);
        assertTrue(parsed.queued);
        assertTrue(parsed.ownerHandlesHolds);
        assertEquals(0, in.available());
    }

    public void testAcquirePermitResponseIsStrict() throws Exception {
        Map<String, Object> baseline = fullAcquireResponseBody();
        baseline.remove(AcquirePermitResponse.KEY_EXPIRED);
        baseline.remove(AcquirePermitResponse.KEY_CANCELLED);
        baseline.remove(AcquirePermitResponse.KEY_QUEUED);
        assertEveryKeyRequired(baseline, false, AcquirePermitResponse::new);
    }

    // expired, cancelled and queued postdate 3.10, so a reply from a 3.10 owner, which lacks them, reads as granted or
    // denied, and shows that owner does not handle holds. A present value must be a Boolean.
    public void testAcquirePermitResponseWithoutExpiredOrCancelledReadsAsFalse() throws Exception {
        Map<String, Object> body = fullAcquireResponseBody();
        body.remove(AcquirePermitResponse.KEY_EXPIRED);
        body.remove(AcquirePermitResponse.KEY_CANCELLED);
        body.remove(AcquirePermitResponse.KEY_QUEUED);
        body.put(AcquirePermitResponse.KEY_GRANTED, true);
        StreamInput in = bodyBytes(body, false);
        AcquirePermitResponse parsed = new AcquirePermitResponse(in);
        assertTrue(parsed.granted);
        assertFalse(parsed.expired);
        assertFalse(parsed.cancelled);
        assertTrue("an absent queued reads as true", parsed.queued);
        assertFalse("an answer without expired comes from an owner that ignores hold", parsed.ownerHandlesHolds);
        assertEquals(0, in.available());

        for (String key : List.of(
            AcquirePermitResponse.KEY_EXPIRED,
            AcquirePermitResponse.KEY_CANCELLED,
            AcquirePermitResponse.KEY_QUEUED
        )) {
            Map<String, Object> wrong = fullAcquireResponseBody();
            wrong.put(key, 1);
            StreamInput wrongType = bodyBytes(wrong, false);
            expectThrows(IllegalStateException.class, () -> new AcquirePermitResponse(wrongType));
        }
    }

    public void testReleasePermitRequestIgnoresFieldsAddedByANewerPeer() throws Exception {
        Map<String, Object> body = withFutureFields(fullReleaseRequestBody());
        body.put("shared_limit", 5);
        // Not part of the format. A release names only its permit, whoever sends it.
        body.put("requesting_node_id", "node-1");
        body.put("unused_grant", true);
        StreamInput in = bodyBytes(body, true);
        WorkloadGroupSharedThrottleService.ReleasePermitRequest parsed = new WorkloadGroupSharedThrottleService.ReleasePermitRequest(in);
        assertEquals("grp1:group", parsed.bucketKey);
        assertEquals("permit-abc", parsed.permitId);
        assertEquals(0, in.available());
    }

    public void testReleasePermitRequestIsStrictLikeTheOthers() throws Exception {
        assertEveryKeyRequired(fullReleaseRequestBody(), true, WorkloadGroupSharedThrottleService.ReleasePermitRequest::new);
    }

    public void testActionNamesAndBodyKeysAreFixed() throws IOException {
        assertEquals("internal:wlm/throttle/shared/acquire", WorkloadGroupSharedThrottleService.ACQUIRE_ACTION_NAME);
        assertEquals("internal:wlm/throttle/shared/release", WorkloadGroupSharedThrottleService.RELEASE_ACTION_NAME);
        assertEquals("internal:wlm/throttle/shared/check_tasks", WorkloadGroupSharedThrottleService.CHECK_TASKS_ACTION_NAME);

        assertEquals(
            Set.of("bucket_key", "shared_limit", "permit_id", "coordinator_node_id", "coordinator_task_id", "hold"),
            writtenRequestKeys(acquireRequest("grp1:group", "permit-1"))
        );
        assertEquals(
            Set.of("bucket_key", "shared_limit", "permit_id", "coordinator_node_id", "coordinator_task_id", "hold", "hold_timeout_ms"),
            writtenRequestKeys(holdRequest("grp1:group", 1, "permit-1", localNode))
        );
        // Every answer, a probe's included, writes expired, whose absence marks an owner that ignores hold.
        assertEquals(Set.of("granted", "not_owner", "expired", "cancelled", "queued"), writtenResponseKeys(AcquirePermitResponse.DENIED));
        assertEquals(
            Set.of("bucket_key", "permit_id"),
            writtenRequestKeys(new WorkloadGroupSharedThrottleService.ReleasePermitRequest("grp1:group", "permit-1"))
        );
        assertEquals(Set.of(), writtenResponseKeys(WorkloadGroupSharedThrottleService.ReleasePermitResponse.INSTANCE));
        assertEquals(
            Set.of("coordinator_node_id", "task_ids"),
            writtenRequestKeys(new TaskCheckRequest("eph-coordinator", new long[] { 7 }))
        );
        assertEquals(
            Set.of("coordinator_node_id", "task_ids", "permit_ids"),
            writtenRequestKeys(new TaskCheckRequest("eph-coordinator", new long[] { 7, -1 }, new String[] { "", "permit-1" }))
        );
        assertEquals(Set.of("active"), writtenResponseKeys(new TaskCheckResponse(new boolean[] { true })));
    }

    // The body keys a response writes.
    private static Set<String> writtenResponseKeys(TransportResponse response) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            response.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                return in.readMap(StreamInput::readString, StreamInput::readGenericValue).keySet();
            }
        }
    }

    public void testTaskCheckByPermitIdAnswersFromTheTicketAdmissions() {
        // A ticket's permit is checked by permit id. It is active while the search its grant admitted is registered, or
        // while that admission is still being applied. An unknown id is inactive, and a finished search's entry is dropped.
        final String bucket = groupBucketKey("permit-id-check");
        final long taskId = 42;
        TaskManager taskManager = inlineTaskChecks();
        WorkloadGroupSharedThrottleService service = newService();
        stubGroupFor(bucket, 1);
        final AtomicReference<String> checkedWhileAssigning = new AtomicReference<>();
        final List<Releasable> admitted = new ArrayList<>();
        final AtomicInteger waiting = new AtomicInteger(1);
        final WorkloadGroupQueueService queue = wireQueue(service, (bucketKey, permit) -> {
            waiting.decrementAndGet();
            admitted.add(permit);
            // The owner's check can arrive before the admission reports its task id.
            final String permitId = ticketPermitId(service, bucket);
            final TaskCheckRequest check = new TaskCheckRequest(
                localNode.getEphemeralId(),
                new long[] { SharedThrottleTracker.TICKET_TASK_ID },
                new String[] { permitId }
            );
            if (service.checkTasks(check).active[0]) {
                checkedWhileAssigning.set(permitId);
            }
            return OptionalLong.of(taskId);
        });
        waitingIn(queue, bucket, waiting);
        service.ensureTickets(bucket);
        assertEquals(1, admitted.size());
        final String permitId = ticketPermitId(service, bucket);
        assertEquals("an admission still being applied is active", permitId, checkedWhileAssigning.get());

        final TaskCheckRequest request = new TaskCheckRequest(
            localNode.getEphemeralId(),
            new long[] { SharedThrottleTracker.TICKET_TASK_ID, SharedThrottleTracker.TICKET_TASK_ID, taskId },
            new String[] { permitId, "unknown-permit", "" }
        );
        when(taskManager.getTask(taskId)).thenReturn(searchTask(taskId));
        assertArrayEquals(
            "the admitted search is active by permit id, an unknown id is not, and an entry without one asks by task id",
            new boolean[] { true, false, true },
            service.checkTasks(request).active
        );
        when(taskManager.getTask(taskId)).thenReturn(null);
        assertArrayEquals(new boolean[] { false, false, false }, service.checkTasks(request).active);
        // The finished search's entry was dropped, so a later check needs no task lookup to say inactive.
        Mockito.clearInvocations(taskManager);
        assertFalse(service.checkTasks(request).active[0]);
        Mockito.verify(taskManager).getTask(taskId);
        Mockito.verifyNoMoreInteractions(taskManager);
        admitted.get(0).close();
        assertEquals(0, service.tracker().inFlight(bucket));

        // A search that ends normally closes its permit, which drops its entry, so its search's registration is never read.
        waiting.set(1);
        service.ensureTickets(bucket);
        assertEquals(2, admitted.size());
        final String closedPermitId = ticketPermitId(service, bucket);
        admitted.get(1).close();
        when(taskManager.getTask(taskId)).thenReturn(searchTask(taskId));
        Mockito.clearInvocations(taskManager);
        final TaskCheckRequest afterClose = new TaskCheckRequest(
            localNode.getEphemeralId(),
            new long[] { SharedThrottleTracker.TICKET_TASK_ID },
            new String[] { closedPermitId }
        );
        assertFalse("a closed admission is inactive", service.checkTasks(afterClose).active[0]);
        Mockito.verifyNoMoreInteractions(taskManager);
    }

    // The permit id of the bucket's only permit, a ticket's.
    private static String ticketPermitId(WorkloadGroupSharedThrottleService service, String bucket) {
        final Map<String, SharedThrottleTracker.Permit> permits = service.tracker().bucketState(bucket).permits();
        assertEquals(1, permits.size());
        final Map.Entry<String, SharedThrottleTracker.Permit> permit = permits.entrySet().iterator().next();
        assertTrue("a ticket's permit is checked by permit id", permit.getValue().byPermitId());
        return permit.getKey();
    }

    public void testTaskCheckRequestPermitIdsAreOptionalAlignedAndTyped() throws Exception {
        TaskCheckRequest withPermitIds = new TaskCheckRequest("coordinator", new long[] { 7, -1 }, new String[] { "", "permit-1" });
        TaskCheckRequest copy = copyWriteable(withPermitIds, writableRegistry(), TaskCheckRequest::new);
        assertArrayEquals(new long[] { 7, -1 }, copy.taskIds);
        assertArrayEquals(new String[] { "", "permit-1" }, copy.permitIds);
        assertNull(
            "a request without permit ids checks every entry by task id",
            copyWriteable(new TaskCheckRequest("coordinator", new long[] { 7 }), writableRegistry(), TaskCheckRequest::new).permitIds
        );

        Map<String, Object> misaligned = new HashMap<>();
        misaligned.put(TaskCheckRequest.KEY_COORDINATOR, "coordinator");
        misaligned.put(TaskCheckRequest.KEY_TASK_IDS, List.of(7L, 8L));
        misaligned.put(TaskCheckRequest.KEY_PERMIT_IDS, List.of("permit-1"));
        expectThrows(IllegalStateException.class, () -> new TaskCheckRequest(bodyBytes(misaligned, true)));
        Map<String, Object> wrongType = new HashMap<>(misaligned);
        wrongType.put(TaskCheckRequest.KEY_PERMIT_IDS, List.of("permit-1", 8L));
        expectThrows(IllegalStateException.class, () -> new TaskCheckRequest(bodyBytes(wrongType, true)));
        Map<String, Object> notAList = new HashMap<>(misaligned);
        notAList.put(TaskCheckRequest.KEY_PERMIT_IDS, "permit-1");
        expectThrows(IllegalStateException.class, () -> new TaskCheckRequest(bodyBytes(notAList, true)));
    }

    public void testTimingsKeepTheOwnerDeadlineBeforeTheRequesterTimeout() {
        final Timings defaults = Timings.DEFAULT;
        assertTrue(defaults.holdReplyTimeout().nanos() >= 2 * defaults.holdDeadline().nanos());
        assertTrue(defaults.tombstoneTtl().nanos() >= 2 * defaults.holdReplyTimeout().nanos());
        final SharedThrottleTracker.Limits limits = defaults.trackerLimits();
        assertEquals(TimeValue.timeValueSeconds(3).nanos(), limits.holdDeadlineMarginNanos());
        assertEquals(TimeValue.timeValueSeconds(2).nanos(), defaults.holdJitterBoundNanos());
        assertTrue(
            "the deadline, its jitter and the margin end before the requester's timeout",
            defaults.holdDeadline().nanos() + limits.holdDeadlineMarginNanos() < defaults.holdReplyTimeout().nanos()
        );

        // A hold deadline above half the hold reply timeout.
        assertTimingsRejected(
            "at least twice the hold deadline",
            () -> Timings.of(ACQUIRE_TIMEOUT, TimeValue.timeValueSeconds(31), MAINTENANCE_INTERVAL)
        );
        // A hold reply timeout past the ticket first check, with a tombstone TTL that would cover it.
        assertTimingsRejected(
            "must not exceed the ticket first check",
            () -> timings(TimeValue.timeValueSeconds(61), TimeValue.timeValueSeconds(122), RETRY_BACKOFF_BASE, RESEND_JITTER)
        );
        assertTimingsRejected(
            "at least twice the hold reply timeout",
            () -> timings(HOLD_REPLY_TIMEOUT, TimeValue.timeValueSeconds(119), RETRY_BACKOFF_BASE, RESEND_JITTER)
        );
        assertTimingsRejected("must be positive", () -> Timings.of(ACQUIRE_TIMEOUT, HOLD_DEADLINE, TimeValue.ZERO));
        assertTimingsRejected(
            "must not be below its base",
            () -> timings(HOLD_REPLY_TIMEOUT, TOMBSTONE_TTL, TimeValue.timeValueSeconds(6), RESEND_JITTER)
        );
    }

    private static void assertTimingsRejected(String rule, ThrowingRunnable timings) {
        assertThat(expectThrows(IllegalArgumentException.class, timings).getMessage(), containsString(rule));
    }

    public void testOwnerRingWithAPreQueueingNodeRefusesHolds() {
        // While its own ring has a node that predates queueing, an owner holds no ticket. Holds are answered at once, and
        // tickets held before that node joined are answered denied by the settle.
        final DiscoveryNode olderNode = dataNode(
            "older",
            VersionUtils.getPreviousVersion(WorkloadGroupQueueSettings.MIN_SUPPORTED_VERSION)
        );
        final DiscoveryNodes single = clusterService.state().nodes();
        final DiscoveryNodes withOlder = DiscoveryNodes.builder().add(localNode).add(olderNode).localNodeId(localNode.getId()).build();
        final String bucket = bucketOwnedBy(serviceWithRing(withOlder), localNode);
        WorkloadGroupSharedThrottleService service = newService();
        stubGroupFor(bucket, 1);
        Releasable holder = awaitGrant(service, bucket, 1);
        final TestHolder heldBefore = TestHolder.remote("heldBefore");
        service.handleHold(holdRequest(bucket, 1, "before", localNode), heldBefore);
        assertEquals(1, service.heldTickets(bucket));

        deliverNodesChanged(service, single, withOlder);
        assertFalse(service.ownersSupportQueueing());
        assertEquals("the settle answers the held ticket", List.of(TicketOutcome.DENIED), heldBefore.outcomes);
        final TestHolder after = TestHolder.remote("after");
        service.handleHold(holdRequest(bucket, 1, "after", localNode), after);
        assertEquals("and a later hold is answered at once", List.of(TicketOutcome.DENIED), after.outcomes);
        assertEquals(0, service.heldTickets(bucket));
        holder.close();
    }

    public void testSettleThatThrowsIsLoggedAsAWarning() throws Exception {
        // A settle throws only on a bug, here a holder whose isCancelled throws, and it would repeat every pass for the
        // bucket, so it is logged as a warning.
        final String bucket = groupBucketKey("settle-throws");
        final WorkloadGroupSharedThrottleService service = newService();
        stubGroupFor(bucket, 1);
        assertNotNull(awaitGrant(service, bucket, 1));
        final TestHolder throwing = new TestHolder("throws", TestHolder.REPLY_TIMEOUT_NANOS) {
            @Override
            public boolean isCancelled() {
                throw new IllegalStateException("simulated holder bug");
            }
        };
        service.handleHold(holdRequest(bucket, 1, "throws", localNode), throwing);
        assertEquals(1, service.heldTickets(bucket));
        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(WorkloadGroupSharedThrottleService.class))) {
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation(
                    "settle failure",
                    WorkloadGroupSharedThrottleService.class.getCanonicalName(),
                    Level.WARN,
                    "Failed to settle shared-throttle tickets for bucket [" + bucket + "]"
                )
            );
            service.maintain();
            appender.assertAllExpectationsMatched();
        }
        assertEquals("the failed settle leaves the ticket held", 1, service.heldTickets(bucket));
    }

    public void testMaintenanceStepThatThrowsIsLoggedAsAWarning() throws Exception {
        // A maintenance step throws only on a bug, here a queue whose waiting buckets cannot be listed, and it would repeat
        // every pass, so it is logged as a warning.
        final WorkloadGroupSharedThrottleService service = newService();
        final WorkloadGroupQueueService queue = wireQueue(service, (bucketKey, permit) -> NOT_ADMITTED);
        when(queue.bucketKeysWithWaiting()).thenThrow(new IllegalStateException("simulated queue bug"));
        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(WorkloadGroupSharedThrottleService.class))) {
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation(
                    "listing failure",
                    WorkloadGroupSharedThrottleService.class.getCanonicalName(),
                    Level.WARN,
                    "Failed to list the buckets with waiting shared-throttle requests"
                )
            );
            service.maintain();
            appender.assertAllExpectationsMatched();
        }
    }

    public void testHoldDeadlineAndRingChangeResendAreJittered() {
        // A remote ticket's deadline is shortened by a random 0 to 2 s of the 25 s, and a ring change's re-send waits a random
        // 0 to 100 ms, each drawn from the service's jitter.
        final long seed = randomLong();
        final AtomicLong nanos = new AtomicLong(TimeValue.timeValueSeconds(7).nanos());
        final String bucket = groupBucketKey("jittered");
        stubGroupFor(bucket, 1);
        final WorkloadGroupSharedThrottleService owner = newService(Timings.DEFAULT, nanos::get, new Random(seed));
        assertNotNull(awaitGrant(owner, bucket, 1));
        owner.handleHold(holdRequest(bucket, 1, "remote", localNode), TestHolder.remote("remote"));
        final long deadlineJitter = (long) (new Random(seed).nextDouble() * TimeValue.timeValueSeconds(2).nanos());
        assertEquals(
            nanos.get() + WorkloadGroupSharedThrottleService.HOLD_DEADLINE.nanos() - deadlineJitter,
            owner.tracker().bucketState(bucket).fifo().get(0).deadlineNanos()
        );

        // A data node joins and takes a bucket whose ticket window this coordinator keeps, here after its local ticket
        // admitted the bucket's waiting request.
        final DiscoveryNode other = dataNode("other");
        final DiscoveryNodes single = clusterService.state().nodes();
        final DiscoveryNodes withOther = DiscoveryNodes.builder().add(localNode).add(other).localNodeId(localNode.getId()).build();
        final String moving = bucketOwnedBy(serviceWithRing(withOther), other);
        stubGroupFor(moving, 1);
        final long resendSeed = randomLong();
        final WorkloadGroupSharedThrottleService coordinator = newService(Timings.DEFAULT, nanos::get, new Random(resendSeed));
        final List<Releasable> admitted = parkRequests(coordinator, moving, 1);
        coordinator.ensureTickets(moving);
        assertEquals("the local ticket was granted at once", 1, admitted.size());
        assertEquals(1, coordinator.ticketWindowCount());
        deliverNodesChanged(coordinator, single, withOther);
        final long resendDelay = (long) (new Random(resendSeed).nextDouble() * WorkloadGroupSharedThrottleService.RESEND_JITTER.nanos());
        Mockito.verify(threadPool)
            .schedule(Mockito.any(), Mockito.eq(TimeValue.timeValueNanos(resendDelay)), Mockito.eq(ThreadPool.Names.GENERIC));
    }

    public void testSlotFreedBetweenADeniedProbeAndItsTicketGrantsTheTicketAtOnce() {
        // The holder's permit has expired, so the denied probe collects it and checks its task once the bucket lock is
        // released, which frees the slot before the request's ticket arrives. The ticket then takes that slot at once.
        final String bucket = groupBucketKey("deny-ticket-race");
        final AtomicLong nanos = new AtomicLong(0L);
        inlineTaskChecks();
        WorkloadGroupSharedThrottleService service = newService(nanos::get);
        stubGroupFor(bucket, 1);
        final List<Releasable> admitted = parkRequests(service, bucket, 1);
        assertNotNull(awaitGrant(service, bucket, 1));
        nanos.set(PERMIT_TTL_NANOS + 1);

        AtomicReference<Exception> denial = new AtomicReference<>();
        service.acquireAsync(bucket, 1, NO_SUCH_TASK, false, ActionListener.wrap(p -> fail("must be denied"), denial::set));
        assertTrue("the probe at the limit is denied", isDenial(denial.get()));
        assertEquals("the expired holder's slot was freed inside the denial window", 0, service.tracker().pendingChecks());
        assertEquals(0, service.tracker().inFlight(bucket));

        service.ensureTickets(bucket);
        assertEquals("the ticket is granted at once into the freed slot", 1, admitted.size());
        assertEquals("only the ticket's permit holds the slot", 1, service.tracker().inFlight(bucket));
    }

    public void testTopUpTicketsWaitingRequestsWithTheLocalOwner() {
        final String bucket = groupBucketKey("g1");
        WorkloadGroupSharedThrottleService service = newService();
        final List<Releasable> admitted = parkRequests(service, bucket, 1);

        // No shared tier in this node's view, so nothing is ticketed.
        service.maintain();
        assertEquals(0, service.outstandingTickets(bucket));

        stubGroupFor(bucket, 1);
        Releasable holder = awaitGrant(service, bucket, 1);
        service.maintain();
        assertEquals("the top-up tickets the waiting request", 1, service.heldTickets(bucket));
        service.maintain();
        assertEquals("and never duplicates an outstanding ticket", 1, service.outstandingTickets(bucket));
        assertEquals(1, service.heldTickets(bucket));
        holder.close();
        assertEquals(1, admitted.size());
        completeAll(admitted);
        assertEquals(0, service.tracker().inFlight(bucket));
    }

    public void testTopUpNeverTicketsWhileAnOwnerPredatesQueueing() {
        // An owner before WorkloadGroupQueueSettings.MIN_SUPPORTED_VERSION ignores hold, so no ticket is sent while one is in
        // the ring.
        final DiscoveryNode olderOwner = dataNode(
            "older-owner",
            VersionUtils.getPreviousVersion(WorkloadGroupQueueSettings.MIN_SUPPORTED_VERSION)
        );
        WorkloadGroupSharedThrottleService service = serviceWithRing(
            DiscoveryNodes.builder().add(localNode).add(olderOwner).localNodeId(localNode.getId()).build()
        );
        final String bucket = bucketOwnedBy(service, olderOwner);
        stubGroupFor(bucket, 1);
        parkRequests(service, bucket, 1);

        // The mock cannot intercept the final sendRequest, so a send would throw here. Returning before the connection
        // check proves no ticket was attempted.
        service.ensureTickets(bucket);

        Mockito.verify(transportService, Mockito.never()).nodeConnected(olderOwner);
        assertEquals(0, service.outstandingTickets(bucket));
    }

    public void testOwnerReturningGetsTicketsForWaitingRequests() {
        // While no node can own the bucket nothing is ticketed. When an owner returns, the ring change tickets every waiting
        // bucket whose owner changed, here to this node, whose free slot then admits the request.
        final String bucket = groupBucketKey("g1");
        stubGroupFor(bucket, 1);
        WorkloadGroupSharedThrottleService service = newServiceWithoutResendJitter(System::nanoTime);
        final List<Releasable> admitted = parkRequests(service, bucket, 1);
        final DiscoveryNodes withOwner = clusterService.state().nodes();
        deliverNodesChanged(service, withOwner, DiscoveryNodes.EMPTY_NODES);
        assertFalse("every owner left", service.hasEligibleOwner());
        service.maintain();
        assertTrue("so nothing was admitted", admitted.isEmpty());
        assertEquals("or ticketed", 0, service.outstandingTickets(bucket));

        deliverNodesChanged(service, DiscoveryNodes.EMPTY_NODES, withOwner);

        assertEquals("the new owner's grant admits the waiting request", 1, admitted.size());
        assertEquals(1, service.tracker().inFlight(bucket));
        admitted.get(0).close();
        assertEquals(0, service.tracker().inFlight(bucket));
        assertEquals("nothing waits, so no ticket is left", 0, service.outstandingTickets(bucket));
    }

    public void testStartSchedulesTheMaintenancePassAndStopAnswersHeldTickets() {
        // The maintenance pass is its own task, so it runs on its own interval, whatever the WLM service loop does. Integration
        // tests set the interval through this unregistered key and a test plugin, since a node rejects the key otherwise.
        // Stopping cancels the pass and the sweep, answers every held ticket not_owner, and later holds are answered at once.
        final String bucket = groupBucketKey("stopping");
        final TimeValue interval = TimeValue.timeValueSeconds(2);
        when(clusterService.getSettings()).thenReturn(
            Settings.builder().put(WorkloadGroupSharedThrottleService.MAINTENANCE_INTERVAL_SETTING.getKey(), interval).build()
        );
        WorkloadGroupSharedThrottleService service = newService();
        // The pass's top-up reads the queue.
        wireQueue(service, (bucketKey, permit) -> NOT_ADMITTED);
        Scheduler.Cancellable sweep = Mockito.mock(Scheduler.Cancellable.class);
        Scheduler.Cancellable maintenance = Mockito.mock(Scheduler.Cancellable.class);
        when(threadPool.scheduleWithFixedDelay(Mockito.any(), Mockito.eq(SWEEP_INTERVAL), Mockito.eq(ThreadPool.Names.GENERIC))).thenReturn(
            sweep
        );
        when(threadPool.scheduleWithFixedDelay(Mockito.any(), Mockito.eq(interval), Mockito.eq(ThreadPool.Names.GENERIC))).thenReturn(
            maintenance
        );

        service.start();
        ArgumentCaptor<Runnable> maintenanceTask = ArgumentCaptor.forClass(Runnable.class);
        Mockito.verify(threadPool)
            .scheduleWithFixedDelay(maintenanceTask.capture(), Mockito.eq(interval), Mockito.eq(ThreadPool.Names.GENERIC));
        // The scheduled task is the pass, whose settle answers a held ticket whose task was cancelled.
        stubGroupFor(bucket, 1);
        Releasable holder = awaitGrant(service, bucket, 1);
        final TestHolder cancelled = TestHolder.remote("cancelled");
        service.handleHold(holdRequest(bucket, 1, "cancelled", localNode), cancelled);
        cancelled.cancelled = true;
        maintenanceTask.getValue().run();
        assertEquals(List.of(TicketOutcome.CANCELLED), cancelled.outcomes);

        final TestHolder held = TestHolder.remote("held");
        service.handleHold(holdRequest(bucket, 1, "held", localNode), held);
        assertEquals(1, service.heldTickets(bucket));

        service.stop();
        Mockito.verify(sweep).cancel();
        Mockito.verify(maintenance).cancel();
        assertEquals("a held ticket is answered when its owner stops", List.of(TicketOutcome.NOT_OWNER), held.outcomes);
        assertEquals(0, service.heldTickets(bucket));
        final TestHolder late = TestHolder.remote("late");
        service.handleHold(holdRequest(bucket, 1, "late", localNode), late);
        assertEquals("a stopped owner answers a hold at once", List.of(TicketOutcome.DENIED), late.outcomes);
        holder.close();
    }

    public void testTicketWindowIsMinOfKAndWaitingRequests() throws Exception {
        // k is a quarter of the coordinator's shared_limit, at least 1 and at most 4.
        final Map<Integer, Integer> windows = Map.of(1, 1, 7, 1, 8, 2, 15, 3, 16, 4, 1_000, 4);
        windows.forEach((limit, k) -> assertEquals("k for a shared_limit of " + limit, (int) k, ticketWindow(limit)));

        // With the owner's bucket full, every ticket waits there, and the window holds min(k, waiting) of them.
        for (int sharedLimit : new int[] { 8, 16 }) {
            for (int waiting : new int[] { 1, ticketWindow(sharedLimit), ticketWindow(sharedLimit) + 3 }) {
                final String bucket = groupBucketKey("window-" + sharedLimit + "-" + waiting);
                final WorkloadGroupSharedThrottleService service = newService();
                stubGroupFor(bucket, sharedLimit);
                for (int i = 0; i < sharedLimit; i++) {
                    assertNotNull(awaitGrant(service, bucket, sharedLimit));
                }
                waitingIn(wireQueue(service, (bucketKey, permit) -> NOT_ADMITTED), bucket, new AtomicInteger(waiting));
                service.ensureTickets(bucket);
                service.ensureTickets(bucket);
                final int expected = Math.min(ticketWindow(sharedLimit), waiting);
                assertEquals(waiting + " waiting under a limit of " + sharedLimit, expected, service.outstandingTickets(bucket));
                assertEquals(expected, service.heldTickets(bucket));
            }
        }

        // A request whose own probe is still in flight is pending, not waiting, so it gets no ticket.
        final String pendingBucket = groupBucketKey("pending");
        final WorkloadGroupSharedThrottleService pendingService = newService();
        stubGroupFor(pendingBucket, 16);
        for (int i = 0; i < 16; i++) {
            assertNotNull(awaitGrant(pendingService, pendingBucket, 16));
        }
        final WorkloadGroupsStateAccessor stateAccessor = new WorkloadGroupsStateAccessor();
        stateAccessor.addNewWorkloadGroup("pending");
        final WorkloadGroupQueueService queue = new WorkloadGroupQueueService(threadPool, stateAccessor);
        pendingService.setQueueService(queue, (groupId, bucketKey) -> {});
        for (int i = 0; i < 3; i++) {
            assertNotNull(
                queue.tryRegisterPendingAcquire("pending", pendingBucket, searchTask(i + 1), ActionListener.wrap(p -> {}, e -> {}))
            );
        }
        assertTrue(queue.tryEnqueue("pending", pendingBucket, searchTask(4), 5, ActionListener.wrap(p -> {}, e -> {})));
        pendingService.ensureTickets(pendingBucket);
        assertEquals("one ticket for the one waiting request", 1, pendingService.outstandingTickets(pendingBucket));

        // Two threads refill one window at once. Its monitor serializes them, so together they send what the window lacks.
        final String raced = groupBucketKey("raced");
        final WorkloadGroupSharedThrottleService racing = newService();
        stubGroupFor(raced, 16);
        for (int i = 0; i < 16; i++) {
            assertNotNull(awaitGrant(racing, raced, 16));
        }
        waitingIn(wireQueue(racing, (bucketKey, permit) -> NOT_ADMITTED), raced, new AtomicInteger(3));
        race(0, () -> racing.ensureTickets(raced), () -> racing.ensureTickets(raced));
        assertEquals(3, racing.outstandingTickets(raced));
        assertEquals(3, racing.heldTickets(raced));
    }

    private static SearchTask searchTask(long id) {
        return new SearchTask(id, "transport", "indices:data/read/search", () -> "search", TaskId.EMPTY_TASK_ID, Map.of());
    }

    public void testRefusedTicketBacksOffUntilItsBackoffEnds() {
        // A refused ticket backs its window off for min(cap, base x 2^(failures - 1)), scaled by 0.5 to 1.0 from the jitter.
        // No ticket is sent before the backoff ends, and one is at its end, however many refusals come in a row, so the
        // doubling never overflows into a backoff of zero. A ring change that keeps the bucket's owner does not end it.
        final long seed = randomLong();
        final AtomicLong nanos = new AtomicLong();
        final DiscoveryNode other = dataNode("other");
        final DiscoveryNodes single = clusterService.state().nodes();
        final DiscoveryNodes withOther = DiscoveryNodes.builder().add(localNode).add(other).localNodeId(localNode.getId()).build();
        final String bucket = bucketOwnedBy(serviceWithRing(withOther), localNode);
        stubMonitorGroupFor(bucket, 1);
        final WorkloadGroupSharedThrottleService service = newService(Timings.DEFAULT, nanos::get, new Random(seed));
        final Random expectedJitter = new Random(seed);
        waitingIn(wireQueue(service, (bucketKey, permit) -> NOT_ADMITTED), bucket, new AtomicInteger(1));
        assertNotNull(awaitGrant(service, bucket, 1));
        final QueuedExecutor generic = queuedGeneric();

        long refusedAt = 0;
        for (int failures = 1; failures <= 40; failures++) {
            service.ensureTickets(bucket);
            assertEquals("a ticket is sent", 1, service.outstandingTickets(bucket));
            generic.runAll(); // its denial
            assertEquals(0, service.outstandingTickets(bucket));
            // 1 s, 2 s and 4 s, then the 5 s cap.
            final long unscaled = failures > 3 ? RETRY_BACKOFF_CAP.nanos() : RETRY_BACKOFF_BASE.nanos() << (failures - 1);
            final long backoff = (long) (unscaled * (0.5 + 0.5 * expectedJitter.nextDouble()));
            nanos.set(refusedAt + backoff - 1);
            // The pass keeps a window in backoff, though it has no ticket outstanding.
            service.maintain();
            service.ensureTickets(bucket);
            assertEquals("none until the backoff after " + failures + " refusals ends", 0, service.outstandingTickets(bucket));
            refusedAt += backoff;
            nanos.set(refusedAt);
        }

        service.ensureTickets(bucket);
        generic.runAll();
        final long backoff = (long) (RETRY_BACKOFF_CAP.nanos() * (0.5 + 0.5 * expectedJitter.nextDouble()));
        deliverNodesChanged(service, single, withOther);
        generic.runAll(); // the ring change's pass
        assertEquals("the bucket stays with this node", localNode, service.ring().ownerFor(bucket).orElseThrow());
        nanos.set(refusedAt + backoff - 1);
        service.ensureTickets(bucket);
        assertEquals("a ring change that keeps the bucket's owner leaves the backoff", 0, service.outstandingTickets(bucket));
        nanos.set(refusedAt + backoff);
        service.ensureTickets(bucket);
        assertEquals("one ticket once it ends", 1, service.outstandingTickets(bucket));
    }

    public void testRingChangeThatMovesTheBucketEndsItsBackoff() {
        // A refused ticket backs its window off. A ring change that moves the bucket to another owner re-homes the window,
        // which ends the backoff, so the new owner gets a ticket at once.
        final AtomicLong nanos = new AtomicLong();
        final DiscoveryNode other = dataNode("other");
        final DiscoveryNodes single = clusterService.state().nodes();
        final DiscoveryNodes withOther = DiscoveryNodes.builder().add(localNode).add(other).localNodeId(localNode.getId()).build();
        final String bucket = bucketOwnedBy(serviceWithRing(withOther), other);
        stubMonitorGroupFor(bucket, 1);
        final WorkloadGroupSharedThrottleService service = newServiceWithoutResendJitter(nanos::get);
        waitingIn(wireQueue(service, (bucketKey, permit) -> NOT_ADMITTED), bucket, new AtomicInteger(1));
        assertNotNull(awaitGrant(service, bucket, 1));
        final QueuedExecutor generic = queuedGeneric();
        service.ensureTickets(bucket);
        generic.runAll(); // its denial
        service.ensureTickets(bucket);
        assertEquals("the window backs off", 0, service.outstandingTickets(bucket));

        when(transportService.nodeConnected(other)).thenReturn(true);
        // The send is final on the mock and asks for a connection, which fails the ticket at once.
        when(transportService.getConnection(other)).thenThrow(new NodeNotConnectedException(other, "not in this test"));
        deliverNodesChanged(service, single, withOther);
        generic.runAll(); // the ring change's pass
        Mockito.verify(transportService).getConnection(other);
    }

    public void testOneEventThatRefusesEveryTicketOfAWindowBacksItOffOnce() {
        // One event refuses all four tickets of a window, here a MONITOR group that cannot wait at this owner, whose full
        // bucket denies each at once. The four refusals count as one failure, so the window waits the first backoff.
        final AtomicLong nanos = new AtomicLong();
        final String bucket = groupBucketKey("one-event");
        stubMonitorGroupFor(bucket, 16);
        final WorkloadGroupSharedThrottleService service = newService(Timings.DEFAULT, nanos::get, new Random(randomLong()));
        waitingIn(wireQueue(service, (bucketKey, permit) -> NOT_ADMITTED), bucket, new AtomicInteger(4));
        for (int i = 0; i < 16; i++) {
            assertNotNull(awaitGrant(service, bucket, 16));
        }
        final QueuedExecutor generic = queuedGeneric();
        service.ensureTickets(bucket);
        assertEquals("k is 4 for a shared_limit of 16", 4, service.outstandingTickets(bucket));
        generic.runAll(); // their four denials
        assertEquals(0, service.outstandingTickets(bucket));

        nanos.set(RETRY_BACKOFF_BASE.nanos());
        service.ensureTickets(bucket);
        assertEquals("the first backoff, at most the base, has ended", 4, service.outstandingTickets(bucket));
    }

    public void testGrantOfABackedOffWindowsTicketEndsTheBackoff() {
        // Two local tickets wait in the full bucket. A release of the first one's id cancels it, which backs the window off
        // with the other still outstanding. A freed slot then pops that one, and its grant, which admits a request, shows
        // that the owner serves the window. So it ends the backoff on a clock that never moves, and the refill sends two.
        final String bucket = groupBucketKey("grant-ends-backoff");
        final WorkloadGroupSharedThrottleService service = newService(() -> 0L);
        stubGroupFor(bucket, 8);
        final QueuedExecutor generic = queuedGeneric();
        final List<Releasable> fillers = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            fillers.add(awaitGrant(service, bucket, 8));
        }
        final List<Releasable> admitted = parkRequests(service, bucket, 3);
        service.ensureTickets(bucket);
        assertEquals("k is 2 for a shared_limit of 8", 2, service.heldTickets(bucket));

        final String first = service.tracker().fifoOrder(bucket).get(0);
        service.handleRelease(new WorkloadGroupSharedThrottleService.ReleasePermitRequest(bucket, first));
        generic.runAll(); // the cancelled answer
        assertEquals("the window backs off with one ticket left", 1, service.outstandingTickets(bucket));
        fillers.get(0).close();
        generic.runAll(); // the grant and its refill
        assertEquals("the grant admitted a request", 1, admitted.size());
        assertEquals("and ended the backoff, so the refill sent two tickets", 2, service.outstandingTickets(bucket));
        assertEquals(2, service.heldTickets(bucket));
    }

    public void testRefillThatReadTheRingBeforeASwapTicketsTheNewOwner() {
        // A refill reads the ring, and before it takes the window's monitor this coordinator applies a join that moves the
        // bucket, whose ring-change pass runs first. The refill reads the ring again under the monitor, so its ticket goes to
        // the new owner rather than to the former one, which that pass already moved the window away from.
        final DiscoveryNode coordinator = coordinatingOnlyNode("coordinator");
        final DiscoveryNode formerOwner = dataNode("former-owner");
        final DiscoveryNode newOwner = dataNode("new-owner");
        final DiscoveryNodes before = DiscoveryNodes.builder().add(coordinator).add(formerOwner).localNodeId(coordinator.getId()).build();
        final DiscoveryNodes after = DiscoveryNodes.builder(before).add(newOwner).build();
        final String bucket = bucketOwnedBy(serviceWithRing(after), newOwner);
        when(clusterService.localNode()).thenReturn(coordinator);
        stubGroupFor(bucket, 1);
        when(transportService.nodeConnected(Mockito.any())).thenReturn(true);
        // The send is final on the mock and asks for a connection, which fails the ticket at once.
        when(transportService.getConnection(Mockito.any())).thenThrow(new NodeNotConnectedException(formerOwner, "not in this test"));
        final WorkloadGroupSharedThrottleService service = new WorkloadGroupSharedThrottleService(
            clusterService,
            threadPool,
            transportService,
            Timings.DEFAULT,
            System::nanoTime,
            new Random(randomLong())
        );
        final WorkloadGroupQueueService queue = wireQueue(service, (bucketKey, permit) -> NOT_ADMITTED);
        deliverNodesChanged(service, before);
        assertEquals(formerOwner, service.ring().ownerFor(bucket).orElseThrow());
        when(queue.bucketKeysWithWaiting()).thenReturn(Set.of(bucket));
        final AtomicBoolean joined = new AtomicBoolean();
        // The refill reads the waiting count after it read the ring and before it takes the monitor.
        when(queue.waitingCount(bucket)).thenAnswer(invocation -> {
            if (joined.compareAndSet(false, true)) {
                deliverNodesChanged(service, before, after);
            }
            return 1;
        });

        service.ensureTickets(bucket);
        assertTrue(joined.get());
        assertEquals(newOwner, service.ring().ownerFor(bucket).orElseThrow());
        // The pass's own tickets wait out the resend jitter, so only the refill sent one.
        Mockito.verify(threadPool).schedule(Mockito.any(), Mockito.any(), Mockito.eq(ThreadPool.Names.GENERIC));
        Mockito.verify(transportService, Mockito.never()).getConnection(formerOwner);
        Mockito.verify(transportService).getConnection(newOwner);
    }

    public void testImmediateHoldGrantRacingAnOwnershipLossIsAnsweredNotOwner() {
        // The bucket moves away while the hold's compute decides to grant it at once. The fence after the compute sees the
        // move, releases the permit and answers not_owner, so no coordinator admits a search the new owner never counts.
        final DiscoveryNode remote = dataNode("remote-immediate");
        final DiscoveryNodes bothNodes = DiscoveryNodes.builder().add(localNode).add(remote).localNodeId(localNode.getId()).build();
        final String bucket = bucketOwnedBy(serviceWithRing(bothNodes), remote);
        final String groupId = WorkloadGroupService.groupIdOf(bucket);
        final WorkloadGroupSharedThrottleService service = newService();
        final QueuedExecutor generic = queuedGeneric();
        // The hold reads the group once for holdable and again for the live limit, inside its compute, where the move lands.
        final AtomicInteger groupReads = new AtomicInteger();
        when(metadata.workloadGroups()).thenAnswer(invocation -> {
            if (groupReads.incrementAndGet() == 2) {
                deliverNodesChanged(service, bothNodes);
            }
            return Map.of(groupId, sharedLimitGroup(groupId, 1, Settings.EMPTY));
        });
        final TestHolder holder = TestHolder.remote("holder");
        service.handleHold(holdRequest(bucket, 1, "immediate", localNode), holder);

        assertTrue("the move landed inside the hold", groupReads.get() >= 2);
        assertEquals(remote, service.ring().ownerFor(bucket).orElseThrow());
        assertEquals(List.of(TicketOutcome.NOT_OWNER), holder.outcomes);
        assertEquals("and the granted permit was released", 0, service.tracker().inFlight(bucket));
        generic.runAll();
        assertEquals("answered once", 1, holder.outcomes.size());
    }

    public void testRehomeOfARingThatANewerOneSupersededLeavesTheTicket() {
        // A data node joins, which moves the bucket away, and leaves again, which moves it back, before the first ring
        // change's pass runs. That pass finds a newer ring and leaves the bucket to it, so the waiting request's ticket keeps
        // its place instead of being released and sent again at the tail.
        final DiscoveryNode joining = dataNode("joining");
        final DiscoveryNodes single = clusterService.state().nodes();
        final DiscoveryNodes withJoining = DiscoveryNodes.builder().add(localNode).add(joining).localNodeId(localNode.getId()).build();
        final String bucket = bucketOwnedBy(serviceWithRing(withJoining), joining);
        final WorkloadGroupSharedThrottleService service = newServiceWithoutResendJitter(System::nanoTime);
        stubGroupFor(bucket, 1);
        parkRequests(service, bucket, 1);
        assertNotNull(awaitGrant(service, bucket, 1));
        service.ensureTickets(bucket);
        final List<String> fifo = service.tracker().fifoOrder(bucket);
        assertEquals(1, fifo.size());

        final QueuedExecutor generic = queuedGeneric();
        deliverNodesChanged(service, single, withJoining);
        deliverNodesChanged(service, withJoining, single);
        generic.runAll();
        assertEquals("the ticket keeps its place", fifo, service.tracker().fifoOrder(bucket));
        assertFalse("and was never released", service.tracker().isTombstoned(bucket, fifo.get(0)));
        assertEquals(1, service.outstandingTickets(bucket));
    }

    public void testOneCheckOfAProbePermitAndATicketPermitResolvesBoth() {
        // One sweep finds a probe's permit past its TTL and a ticket's permit past its first check, both of this coordinator,
        // so one check asks about both, the probe's by task id and the ticket's by permit id. Neither search runs, so both
        // slots free.
        final String bucket = groupBucketKey("mixed-check");
        final AtomicLong nanos = new AtomicLong();
        inlineTaskChecks();
        final WorkloadGroupSharedThrottleService service = newService(nanos::get);
        stubGroupFor(bucket, 2);
        assertNotNull(awaitGrant(service, bucket, 2));
        final List<Releasable> admitted = parkRequests(service, bucket, 1);
        service.ensureTickets(bucket);
        assertEquals("the ticket was granted at once", 1, admitted.size());
        assertEquals(2, service.tracker().inFlight(bucket));

        nanos.set(PERMIT_TTL_NANOS);
        service.tracker().sweepExpired();
        assertEquals("both permits were checked and freed", 0, service.tracker().inFlight(bucket));
        assertEquals(0, service.tracker().pendingChecks());
    }

    public void testRingSwapsWhenThePurgeOfDepartedNodesFails() {
        // The purge runs on the cluster applier thread before the ring swap. If it throws, the swap and the settle after it
        // still run, so the ring follows the membership and a ticket held for a bucket this node lost is answered.
        final DiscoveryNode other = dataNode("other");
        final DiscoveryNodes withOther = DiscoveryNodes.builder().add(localNode).add(other).localNodeId(localNode.getId()).build();
        final String bucket = bucketOwnedBy(serviceWithRing(withOther), other);
        final WorkloadGroupSharedThrottleService service = newService();
        stubGroupFor(bucket, 1);
        final Releasable holder = awaitGrant(service, bucket, 1);
        final TestHolder held = TestHolder.remote("held");
        service.handleHold(holdRequest(bucket, 1, "held", localNode), held);
        assertEquals(1, service.heldTickets(bucket));

        // A membership change whose departed nodes cannot be read, so the purge throws.
        final DiscoveryNodes.Delta delta = Mockito.mock(DiscoveryNodes.Delta.class);
        when(delta.removed()).thenReturn(true);
        when(delta.removedNodes()).thenThrow(new IllegalStateException("simulated purge failure"));
        final ClusterChangedEvent event = Mockito.mock(ClusterChangedEvent.class);
        when(event.nodesChanged()).thenReturn(true);
        when(event.nodesDelta()).thenReturn(delta);
        when(event.state()).thenReturn(clusterState(withOther, Map.of()));
        when(event.changedCustomMetadataSet()).thenReturn(Set.of());
        service.clusterChanged(event);

        assertEquals("the ring follows the membership", Set.of(localNode, other), service.ring().eligibleNodeSet());
        assertEquals("the settle answered the ticket of the bucket this node lost", List.of(TicketOutcome.NOT_OWNER), held.outcomes);
        final TestHolder late = TestHolder.remote("late");
        service.handleHold(holdRequest(bucket, 1, "late", localNode), late);
        assertEquals("a hold after the swap is refused not_owner", List.of(TicketOutcome.NOT_OWNER), late.outcomes);
        holder.close();
    }

}
