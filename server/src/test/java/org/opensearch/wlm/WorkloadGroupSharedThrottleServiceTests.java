/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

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
import org.opensearch.common.util.concurrent.OpenSearchExecutors;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.core.transport.TransportResponse;
import org.opensearch.tasks.TaskManager;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.VersionUtils;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportRequest;
import org.opensearch.transport.TransportService;
import org.opensearch.wlm.MutableWorkloadGroupFragment.ResiliencyMode;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.AcquirePermitRequest;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.AcquirePermitResponse;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.GrantPermitRequest;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.GrantPermitResponse;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.RegisterWaiterRequest;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.RegisterWaiterResponse;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.ReleasePermitRequest;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.ReleasePermitResponse;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.TaskCheckRequest;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.TaskCheckResponse;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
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
import static org.opensearch.wlm.SharedThrottleTestPermits.sharedLimitGroup;
import static org.opensearch.wlm.SharedThrottleTestPermits.tryAcquire;
import static org.opensearch.wlm.SharedThrottleTestPermits.wireQueue;
import static org.opensearch.wlm.SharedThrottleTestPermits.workloadGroup;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.ACQUIRE_ACTION_NAME;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.ACQUIRE_TIMEOUT;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.CHECK_TASKS_ACTION_NAME;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.FAILED_CHECK_TTL;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.GRANT_ACTION_NAME;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.MAX_QUEUED_CHECKS;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.MAX_TASKS_PER_CHECK;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.REGISTER_WAITER_ACTION_NAME;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.RELEASE_ACTION_NAME;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.RESERVATION_TASK_ID;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.SWEEP_INTERVAL;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.WAITER_RECONCILE_INTERVAL;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.isDenial;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.isUnavailable;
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
        // Owner-push resolves a bucket's live shared_limit from cluster-state metadata. Default to no workload groups, and
        // tests that need a real limit re-stub workloadGroups().
        metadata = Mockito.mock(Metadata.class);
        when(metadata.workloadGroups()).thenReturn(Map.of());
        when(state.metadata()).thenReturn(metadata);
        when(clusterService.state()).thenReturn(state);
        when(clusterService.localNode()).thenReturn(localNode);
        when(clusterService.getSettings()).thenReturn(Settings.EMPTY);
    }

    // The owner resolves a bucket's shared_limit from its own cluster state (it never travels on the RELEASE RPC), so any
    // test that expects owner-push to be driven has to model the group. Without this the limit reads as unset and
    // offerSharedSlots declines to grant.
    private void stubGroupFor(String bucketKey, int sharedLimit) {
        final String groupId = WorkloadGroupService.groupIdOf(bucketKey);
        when(metadata.workloadGroups()).thenReturn(Map.of(groupId, sharedLimitGroup(groupId, sharedLimit, Settings.EMPTY)));
    }

    // An ENFORCED group with only a node tier.
    private static WorkloadGroup nodeLimitGroup(String groupId) {
        return workloadGroup(groupId, ResiliencyMode.ENFORCED, Settings.builder().put("node_limit", 1).build(), Settings.EMPTY);
    }

    // Issues a queueing acquire that the local owner denies and registers. Had the owner failed to register this node, the
    // acquire would report the shared tier unavailable instead.
    private static void denyAndRegister(WorkloadGroupSharedThrottleService service, String bucket, int sharedLimit) {
        AtomicReference<Exception> denial = new AtomicReference<>();
        service.acquireAsync(bucket, sharedLimit, NO_SUCH_TASK, false, true, ActionListener.wrap(p -> fail("must be denied"), denial::set));
        assertTrue("acquire at limit must be denied", isDenial(denial.get()));
    }

    // Runs task checks inline against a mocked task manager that knows no task, so an expired permit's check reports its
    // search finished. Call before building the service, which reads the task manager at construction.
    private TaskManager inlineTaskChecks() {
        TaskManager taskManager = Mockito.mock(TaskManager.class);
        when(transportService.getTaskManager()).thenReturn(taskManager);
        when(threadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(OpenSearchExecutors.newDirectExecutorService());
        return taskManager;
    }

    private WorkloadGroupSharedThrottleService newService() {
        // Single data node, so this node owns every bucket and an acquire takes the local short-circuit (no real network).
        return wiredWithRing(new WorkloadGroupSharedThrottleService(clusterService, threadPool, transportService));
    }

    private WorkloadGroupSharedThrottleService newService(LongSupplier clock) {
        return wiredWithRing(new WorkloadGroupSharedThrottleService(clusterService, threadPool, transportService, ACQUIRE_TIMEOUT, clock));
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
        service.acquireAsync(bucket, limit, NO_SUCH_TASK, false, ActionListener.wrap(permit::set, failure::set));
        if (failure.get() != null) {
            throw failure.get() instanceof RuntimeException re ? re : new RuntimeException(failure.get());
        }
        return permit.get();
    }

    public void testLocalGrantReKeysItsReservationSoARunningSearchStaysCounted() {
        // A grant's reservation names the RESERVATION_TASK_ID placeholder only until the grant admits a retained
        // request, and a local grant then re-keys it to that request's task. A search that runs past PERMIT_TTL is
        // therefore renewed by its expiry check and keeps its slot, and the slot frees, for the next retained request,
        // only once its task is gone.
        final String bucket = groupBucketKey("reservation-ttl");
        final long firstTask = 42;
        final AtomicLong nanos = new AtomicLong(0L);
        TaskManager taskManager = inlineTaskChecks();
        WorkloadGroupSharedThrottleService service = newService(nanos::get);
        stubGroupFor(bucket, 1);
        final List<Releasable> admitted = new ArrayList<>();
        wireQueue(service, (bucketKey, permit) -> {
            if (admitted.size() == 2) {
                return NOT_ADMITTED; // two queued requests
            }
            admitted.add(permit);
            return OptionalLong.of(firstTask + admitted.size() - 1);
        });
        Releasable holder = awaitGrant(service, bucket, 1);
        denyAndRegister(service, bucket, 1);
        holder.close();
        assertEquals(1, admitted.size());
        assertEquals(1, service.tracker().inFlight(bucket));

        // Still running past its TTL. The check asks about the admitted task, not the placeholder, and renews the permit.
        when(taskManager.getTask(firstTask)).thenReturn(
            new SearchTask(firstTask, "transport", "indices:data/read/search", () -> "search", TaskId.EMPTY_TASK_ID, Map.of())
        );
        nanos.set(PERMIT_TTL_NANOS + 1);
        service.tracker().sweepExpired();
        assertEquals("the running search keeps its slot, so nothing is re-granted", 1, admitted.size());
        Mockito.verify(taskManager).getTask(firstTask);
        Mockito.verify(taskManager, Mockito.never()).getTask(RESERVATION_TASK_ID);
        assertEquals(1, service.tracker().inFlight(bucket));
        assertEquals(0, service.tracker().pendingChecks());

        // It finishes without its release arriving. The next check frees the slot and hands it to the second request.
        when(taskManager.getTask(firstTask)).thenReturn(null);
        nanos.set(2 * PERMIT_TTL_NANOS + 2);
        service.tracker().sweepExpired();
        assertEquals("the freed slot goes to the second queued request", 2, admitted.size());
        assertEquals(1, service.tracker().inFlight(bucket));
        admitted.get(0).close();
        assertEquals("the reclaimed search's late release is a no-op", 1, service.tracker().inFlight(bucket));
        admitted.get(1).close();
        assertEquals(0, service.tracker().inFlight(bucket));
        assertEquals("the unused follow-up grant deregisters the drained waiter", 0, service.waiterCount(bucket));
    }

    public void testGrantReplyNamesTheAdmittedTaskOrNone() {
        // Coordinator side of a remote grant. The reply carries the admitted request's task id, or none when there was no
        // request or dispatch failed.
        WorkloadGroupSharedThrottleService service = newService();
        final GrantPermitRequest grant = new GrantPermitRequest(groupBucketKey("g1"), "permit-g");

        wireQueue(service, (bucketKey, permit) -> OptionalLong.of(42));
        assertEquals(OptionalLong.of(42), service.handleGrant(grant).admittedTaskId);

        wireQueue(service, (bucketKey, permit) -> NOT_ADMITTED);
        assertEquals(OptionalLong.empty(), service.handleGrant(grant).admittedTaskId);

        wireQueue(service, (bucketKey, permit) -> { throw new IllegalStateException("dispatch unavailable"); });
        assertEquals(OptionalLong.empty(), service.handleGrant(grant).admittedTaskId);
    }

    public void testTtlSweepOffersEveryPermitReclaimedInOneBucket() {
        // One sweep finds every expired permit in the bucket. Their batched task check frees each slot, and each freed slot
        // must be offered.
        final int sharedLimit = 3;
        final String bucket = groupBucketKey("multi-expiry");
        final AtomicLong nanos = new AtomicLong(0L);
        inlineTaskChecks();
        WorkloadGroupSharedThrottleService service = newService(nanos::get);
        stubGroupFor(bucket, sharedLimit);

        final AtomicInteger parked = new AtomicInteger(3);
        final AtomicInteger admits = new AtomicInteger();
        final List<Releasable> grantedPermits = new ArrayList<>();
        wireQueue(service, (bucketKey, permit) -> {
            if (parked.getAndDecrement() <= 0) {
                return NOT_ADMITTED;
            }
            admits.incrementAndGet();
            grantedPermits.add(permit);
            return ADMITTED;
        });

        final List<Releasable> expiredHolders = new ArrayList<>();
        for (int i = 0; i < sharedLimit; i++) {
            expiredHolders.add(awaitGrant(service, bucket, sharedLimit));
        }
        for (int i = 0; i < sharedLimit; i++) {
            denyAndRegister(service, bucket, sharedLimit);
        }

        nanos.set(PERMIT_TTL_NANOS + 1L);
        service.tracker().sweepExpired();

        assertEquals("one sweep must offer all three slots reclaimed in the same bucket", sharedLimit, admits.get());
        assertEquals("the replacement grants refill, but never exceed, the live limit", sharedLimit, service.tracker().inFlight(bucket));

        expiredHolders.forEach(Releasable::close); // already reclaimed, so these releases are no-ops
        while (grantedPermits.isEmpty() == false) {
            grantedPermits.remove(0).close();
        }
        assertEquals(0, service.tracker().inFlight(bucket));
    }

    public void testSharedLimitIncreaseOffersOnlyTheAddedCapacityFromClusterChange() {
        final String groupId = "limit-increase";
        final String bucket = groupBucketKey(groupId);
        final int previousLimit = 1;
        final int currentLimit = 4;
        WorkloadGroupSharedThrottleService service = newService();
        stubGroupFor(bucket, previousLimit);
        when(threadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(OpenSearchExecutors.newDirectExecutorService());

        final AtomicInteger parked = new AtomicInteger(5);
        final AtomicInteger admits = new AtomicInteger();
        final List<Releasable> grantedPermits = new ArrayList<>();
        wireQueue(service, (bucketKey, permit) -> {
            if (parked.getAndDecrement() <= 0) {
                return NOT_ADMITTED;
            }
            admits.incrementAndGet();
            grantedPermits.add(permit);
            return ADMITTED;
        });

        final Releasable originalHolder = awaitGrant(service, bucket, previousLimit);
        for (int i = 0; i < 5; i++) {
            denyAndRegister(service, bucket, previousLimit);
        }

        final DiscoveryNodes nodes = clusterService.state().nodes();
        final ClusterState previousState = clusterState(nodes, Map.of(groupId, sharedLimitGroup(groupId, previousLimit, Settings.EMPTY)));
        final ClusterState currentState = clusterState(nodes, Map.of(groupId, sharedLimitGroup(groupId, currentLimit, Settings.EMPTY)));
        when(clusterService.state()).thenReturn(currentState);

        // A metadata-only event, delivered after the ring was initialized. The ring update returns early on it, but the
        // metadata-driven hook must still run.
        final ClusterChangedEvent event = new ClusterChangedEvent("shared limit increased", currentState, previousState);
        assertFalse("precondition: a metadata-only event", event.nodesChanged());
        service.clusterChanged(event);

        assertEquals("the hook must grant exactly newLimit - oldLimit requests", currentLimit - previousLimit, admits.get());
        assertEquals("the owner must stop at the new live limit", currentLimit, service.tracker().inFlight(bucket));
        assertEquals("requests beyond the one-time added-capacity budget remain queued", 2, parked.get());

        originalHolder.close();
        while (grantedPermits.isEmpty() == false) {
            grantedPermits.remove(0).close();
        }
        assertEquals(0, service.tracker().inFlight(bucket));
    }

    public void testClusterChangePrunesWaitersOfGroupsThatLostTheirSharedTier() {
        // One group is deleted and the other loses its shared_limit, the two ways a bucket's shared-tier demand ends.
        final String deletedBucket = groupBucketKey("deleted");
        final String nodeOnlyBucket = groupBucketKey("node-only");
        final DiscoveryNodes nodes = clusterService.state().nodes();
        final ClusterState previousState = clusterState(
            nodes,
            Map.of("deleted", sharedLimitGroup("deleted", 1, Settings.EMPTY), "node-only", sharedLimitGroup("node-only", 1, Settings.EMPTY))
        );
        final ClusterState currentState = clusterState(nodes, Map.of("node-only", nodeLimitGroup("node-only")));
        when(clusterService.state()).thenReturn(previousState);
        WorkloadGroupSharedThrottleService service = newService();
        AtomicReference<Runnable> cleanupTask = new AtomicReference<>();
        ExecutorService genericExecutor = Mockito.mock(ExecutorService.class);
        Mockito.doAnswer(invocation -> {
            cleanupTask.set((Runnable) invocation.getArgument(0));
            return null;
        }).when(genericExecutor).execute(Mockito.any(Runnable.class));
        when(threadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(genericExecutor);

        List<Releasable> holders = new ArrayList<>();
        for (String bucket : List.of(deletedBucket, nodeOnlyBucket)) {
            holders.add(awaitGrant(service, bucket, 1));
            denyAndRegister(service, bucket, 1);
            assertEquals(1, service.waiterCount(bucket));
        }

        when(clusterService.state()).thenReturn(currentState);
        final ClusterChangedEvent event = new ClusterChangedEvent("shared tiers removed", currentState, previousState);
        assertFalse("precondition: a metadata-only event", event.nodesChanged());
        service.clusterChanged(event);

        assertNotNull("cleanup must be scheduled off the cluster-applier thread", cleanupTask.get());
        assertEquals("the asynchronous cleanup must not run inline", 1, service.waiterCount(deletedBucket));
        cleanupTask.get().run();
        assertEquals("deleting the group must prune its owner-side waiter membership", 0, service.waiterCount(deletedBucket));
        assertEquals("removing shared_limit must prune it too", 0, service.waiterCount(nodeOnlyBucket));
        holders.forEach(Releasable::close);
        assertEquals(0, service.tracker().inFlight(deletedBucket));
        assertEquals(0, service.tracker().inFlight(nodeOnlyBucket));
    }

    public void testOfferDropsTheWaitersOfABucketWhoseSharedTierIsGone() {
        // A queueing acquire that read the config before the shared tier was removed can register after the cluster-change
        // cleanup ran. No grant can follow, so the next offer for the bucket drops that waiter.
        final String groupId = "tier-removed";
        final String bucket = groupBucketKey(groupId);
        final DiscoveryNodes nodes = clusterService.state().nodes();
        when(clusterService.state()).thenReturn(clusterState(nodes, Map.of(groupId, sharedLimitGroup(groupId, 1, Settings.EMPTY))));
        WorkloadGroupSharedThrottleService service = newService();
        Releasable holder = awaitGrant(service, bucket, 1);

        when(clusterService.state()).thenReturn(clusterState(nodes, Map.of(groupId, nodeLimitGroup(groupId))));
        // The bucket is full, so this first registration offers nothing.
        denyAndRegister(service, bucket, 1);
        assertEquals(1, service.waiterCount(bucket));

        holder.close();
        assertEquals("the release's offer drops the waiter no grant can reach", 0, service.waiterCount(bucket));
        assertEquals(0, service.tracker().inFlight(bucket));
    }

    public void testOrdinaryReleaseOffersOneSlotEvenWhenLiveLimitIsHigher() {
        final String bucket = groupBucketKey("one-slot-release");
        WorkloadGroupSharedThrottleService service = newService();
        stubGroupFor(bucket, 1);

        final AtomicInteger parked = new AtomicInteger(4);
        final AtomicInteger admits = new AtomicInteger();
        final List<Releasable> grantedPermits = new ArrayList<>();
        wireQueue(service, (bucketKey, permit) -> {
            if (parked.getAndDecrement() <= 0) {
                return NOT_ADMITTED;
            }
            admits.incrementAndGet();
            grantedPermits.add(permit);
            return ADMITTED;
        });

        final Releasable holder = awaitGrant(service, bucket, 1);
        for (int i = 0; i < 4; i++) {
            denyAndRegister(service, bucket, 1);
        }

        // Model the new state being visible without invoking its cluster-change hook. The release path now sees limit 4,
        // but the single completed request still represents only one newly-freed slot and must not perform a bulk fill.
        stubGroupFor(bucket, 4);
        holder.close();

        assertEquals("a normal return must hand off only its one freed slot", 1, admits.get());
        assertEquals(1, service.tracker().inFlight(bucket));
        assertEquals(3, parked.get());

        while (grantedPermits.isEmpty() == false) {
            grantedPermits.remove(0).close();
        }
        assertEquals(0, service.tracker().inFlight(bucket));
    }

    public void testLocalWaiterWithNothingQueuedDoesNotHoldBackAFreeSharedSlot() {
        final String bucket = groupBucketKey("stale-waiter");
        WorkloadGroupSharedThrottleService service = newService();
        stubGroupFor(bucket, 1);
        final AtomicInteger grants = new AtomicInteger();
        wireQueue(service, (bucketKey, permit) -> {
            grants.incrementAndGet();
            return NOT_ADMITTED; // its queued request already left the queue
        });
        final Releasable holder = awaitGrant(service, bucket, 1);
        denyAndRegister(service, bucket, 1);
        assertEquals(1, service.waiterCount(bucket));

        // The raised limit is visible without its cluster-change hook, so no offer has used the added slot yet. A waiter
        // that held the free slot back would make this acquire throw its denial.
        stubGroupFor(bucket, 2);
        final Releasable granted = awaitGrant(service, bucket, 2);
        assertEquals("the waiter was offered the slot first", 1, grants.get());
        assertEquals("and dropped, having nothing to admit", 0, service.waiterCount(bucket));
        assertEquals(2, service.tracker().inFlight(bucket));
        granted.close();
        holder.close();
    }

    public void testReleaseWithNoWaiterSkipsTheOwnershipCheck() {
        final String bucket = groupBucketKey("no-waiter-release");
        WorkloadGroupSharedThrottleService service = newService();
        stubGroupFor(bucket, 1);
        Releasable permit = awaitGrant(service, bucket, 1);
        assertEquals(0, service.waiterCount(bucket));
        Mockito.clearInvocations(clusterService);
        permit.close();
        assertEquals("the release frees the slot", 0, service.tracker().inFlight(bucket));
        // Without a queue there is never a waiter, so a release must not pay for the ring lookup (isStillOwner reads localNode()).
        Mockito.verify(clusterService, Mockito.never()).localNode();
    }

    public void testWaiterReconcileFindsAnExpiredPermitWithoutTheOwnerSweep() {
        // The offer a waiter re-registration triggers runs tryAcquire on the full bucket, which finds the expired permit and
        // starts its task check, so a lost permit in a bucket with parked requests does not wait for the owner's sweep.
        final String bucket = groupBucketKey("reconcile-expiry");
        final AtomicLong nanos = new AtomicLong(0L);
        inlineTaskChecks();
        WorkloadGroupSharedThrottleService service = newService(nanos::get);
        stubGroupFor(bucket, 1);
        final AtomicInteger admits = new AtomicInteger();
        wireQueue(service, (bucketKey, permit) -> {
            admits.incrementAndGet();
            return ADMITTED;
        });
        assertNotNull("the leaked holder, never closed", awaitGrant(service, bucket, 1));

        nanos.set(PERMIT_TTL_NANOS + 1);
        service.reconcileRetainedWaiters(bucket); // no tracker().sweepExpired()

        assertEquals("the check that found the search gone must offer the freed slot", 1, admits.get());
        assertEquals(0, service.tracker().pendingChecks());
        assertEquals(1, service.tracker().inFlight(bucket));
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

    public void testFormerOwnerPrunesWaitersAndCannotIssueOrPushPermits() {
        final int sharedLimit = 1;
        final DiscoveryNode remote = dataNode("remote");
        final DiscoveryNodes bothNodes = DiscoveryNodes.builder().add(localNode).add(remote).localNodeId(localNode.getId()).build();
        final String bucket = groupBucketKey(groupOwnedBy(serviceWithRing(bothNodes), remote));

        WorkloadGroupSharedThrottleService service = newService();
        stubGroupFor(bucket, sharedLimit);
        AtomicInteger admits = new AtomicInteger();
        wireQueue(service, (bucketKey, permit) -> {
            admits.incrementAndGet();
            return ADMITTED;
        });

        Releasable oldPermit = awaitGrant(service, bucket, sharedLimit);
        denyAndRegister(service, bucket, sharedLimit);
        assertEquals(1, service.waiterCount(bucket));

        deliverNodesChanged(service, bothNodes);
        assertEquals(remote, service.ring().ownerFor(bucket).orElseThrow());
        assertEquals("the former owner must drop stale waiter routing state", 0, service.waiterCount(bucket));

        AcquirePermitResponse staleAcquire = service.handleAcquire(acquireRequest(bucket, sharedLimit, "stale-acquire", localNode, true));
        assertFalse("a former owner must not mint another permit", staleAcquire.granted);
        assertTrue("the refusal is not_owner (unavailable to the caller), not a denial", staleAcquire.notOwner);
        assertFalse("a former owner must not register another waiter", staleAcquire.registered);
        assertEquals("only the pre-remap permit may remain", 1, service.tracker().inFlight(bucket));

        oldPermit.close();
        assertEquals("the old permit may drain locally but must not create a pushed grant", 0, service.tracker().inFlight(bucket));
        assertEquals(0, admits.get());
    }

    public void testOwnerChangeDuringPushReservationReclaimsPermitBeforeGrant() {
        final int sharedLimit = 1;
        final DiscoveryNode remote = dataNode("remote-race");
        final DiscoveryNodes bothNodes = DiscoveryNodes.builder().add(localNode).add(remote).localNodeId(localNode.getId()).build();
        final String bucket = groupBucketKey(groupOwnedBy(serviceWithRing(bothNodes), remote));

        RingMovingClock clock = new RingMovingClock();
        WorkloadGroupSharedThrottleService service = newService(clock);
        stubGroupFor(bucket, sharedLimit);
        AtomicInteger admits = new AtomicInteger();
        wireQueue(service, (bucketKey, permit) -> {
            admits.incrementAndGet();
            return ADMITTED;
        });

        Releasable holder = awaitGrant(service, bucket, sharedLimit);
        denyAndRegister(service, bucket, sharedLimit);
        assertEquals(1, service.waiterCount(bucket));

        // The release below reads no clock until the owner-push reservation's tracker acquire, which reads it once, after
        // the offer's ownership check and before the post-reservation fence (as in the acquire-side fence test). Moving
        // the bucket away on that read lands the move inside the reservation window.
        clock.onNextRead(() -> deliverNodesChanged(service, bothNodes));
        holder.close();

        assertTrue("the reservation window was exercised", clock.fired());
        assertEquals(remote, service.ring().ownerFor(bucket).orElseThrow());
        assertEquals("the post-reservation owner fence must reclaim the stale permit", 0, service.tracker().inFlight(bucket));
        assertEquals("the former owner must not expose the stale permit to its local waiter", 0, admits.get());
        assertEquals(0, service.waiterCount(bucket));
    }

    public void testRegisterWaiterIsRefusedWithoutAPositiveSharedLimit() {
        final String bucket = groupBucketKey("re-register-unset");
        WorkloadGroupSharedThrottleService service = newService(); // no group stubbed, so its shared_limit reads as unset
        assertFalse(service.handleRegisterWaiter(new RegisterWaiterRequest(bucket, localNode.getEphemeralId())).registered);
        assertEquals(0, service.waiterCount(bucket));
    }

    public void testWaiterRegistrationResolvesTheExactCoordinatorProcess() {
        // The owner looks a waiter up by the ephemeral id its message carries. A coordinator that restarted (same persistent
        // id, new ephemeral id) is therefore absent until the owner applies its rejoin. It is refused even while its previous
        // incarnation is still a member here and looks connected, and is never registered as that other process.
        final String groupId = "exact-process";
        final String bucket = groupBucketKey(groupId);
        final DiscoveryNode previous = coordinatingOnlyNode("restarting");
        final DiscoveryNode restarted = coordinatingOnlyNode("restarting");
        assertEquals("a restart keeps the persistent id", previous.getId(), restarted.getId());
        assertNotEquals("but is a new process", previous, restarted);
        final DiscoveryNodes beforeRejoin = DiscoveryNodes.builder().add(localNode).add(previous).localNodeId("local").build();
        final DiscoveryNodes afterRejoin = DiscoveryNodes.builder().add(localNode).add(restarted).localNodeId("local").build();
        final Map<String, WorkloadGroup> groups = Map.of(groupId, sharedLimitGroup(groupId, 1, Settings.EMPTY));
        final ClusterState stateBeforeRejoin = clusterState(beforeRejoin, groups);
        when(clusterService.state()).thenReturn(stateBeforeRejoin);
        when(transportService.nodeConnected(Mockito.any(DiscoveryNode.class))).thenReturn(true);
        WorkloadGroupSharedThrottleService service = newService();
        assertTrue(tryAcquire(service.tracker(), bucket, 1, "held", PERMIT_TTL_NANOS, "other"));

        AcquirePermitResponse denial = service.handleAcquire(acquireRequest(bucket, 1, "restarted-denied", restarted, true));
        assertFalse(denial.granted);
        assertFalse("a process the owner has not applied is refused, not resolved to its previous incarnation", denial.registered);
        assertFalse(service.handleRegisterWaiter(new RegisterWaiterRequest(bucket, restarted.getEphemeralId())).registered);
        assertEquals(0, service.waiterCount(bucket));
        assertTrue(
            "the previous incarnation registers as itself",
            service.handleRegisterWaiter(new RegisterWaiterRequest(bucket, previous.getEphemeralId())).registered
        );
        assertEquals(1, service.waiterCount(bucket));

        // The owner applies the rejoin. The previous process is purged, and the next pass registers the restarted one.
        final ClusterState stateAfterRejoin = clusterState(afterRejoin, groups);
        when(clusterService.state()).thenReturn(stateAfterRejoin);
        deliverNodesChanged(service, beforeRejoin, afterRejoin);
        assertEquals("the departed incarnation's registration is purged", 0, service.waiterCount(bucket));
        assertTrue(service.handleRegisterWaiter(new RegisterWaiterRequest(bucket, restarted.getEphemeralId())).registered);
        assertEquals(1, service.waiterCount(bucket));
        deliverNodesChanged(service, afterRejoin, DiscoveryNodes.builder().add(localNode).localNodeId("local").build());
        assertEquals("the registered waiter was exactly the restarted process", 0, service.waiterCount(bucket));
    }

    public void testWaiterRegistrationRefusesAMemberCoordinatorThatIsNotConnected() {
        // Membership is not enough. A grant is pushed over the owner's connection to the coordinator, so a member this
        // node is not connected to (say, before fault detection removes it) is refused, on a denial and on REGISTER_WAITER
        // alike, and a later pass registers it once connected.
        final String groupId = "not-connected";
        final String bucket = groupBucketKey(groupId);
        final DiscoveryNode coordinator = coordinatingOnlyNode("coordinator");
        final DiscoveryNodes nodes = DiscoveryNodes.builder().add(localNode).add(coordinator).localNodeId("local").build();
        final ClusterState state = clusterState(nodes, Map.of(groupId, sharedLimitGroup(groupId, 1, Settings.EMPTY)));
        when(clusterService.state()).thenReturn(state);
        when(transportService.nodeConnected(coordinator)).thenReturn(false);
        WorkloadGroupSharedThrottleService service = newService(); // applies the membership, which holds the coordinator
        assertTrue(tryAcquire(service.tracker(), bucket, 1, "held", PERMIT_TTL_NANOS, "other"));
        final RegisterWaiterRequest registration = new RegisterWaiterRequest(bucket, coordinator.getEphemeralId());

        AcquirePermitResponse denial = service.handleAcquire(acquireRequest(bucket, 1, "denied", coordinator, true));
        assertFalse(denial.granted);
        assertFalse("a member this node is not connected to is not registered on a denial", denial.registered);
        assertFalse("nor by its backstop pass", service.handleRegisterWaiter(registration).registered);
        assertEquals(0, service.waiterCount(bucket));

        when(transportService.nodeConnected(coordinator)).thenReturn(true);
        assertTrue("the first pass once connected registers it", service.handleRegisterWaiter(registration).registered);
        assertEquals(1, service.waiterCount(bucket));
        assertEquals("the full bucket offers it nothing yet", 1, service.tracker().inFlight(bucket));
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

    public void testOwnerPushDrainsEveryParkedRequestOnOneCoordinator() {
        // One coordinator (here the local owner) parks several requests for a shared bucket, but the owner waiter registry
        // holds one Set membership per coordinator. A grant must not deregister the coordinator on a successful admit, since
        // it may still have more queued requests, so each successive freed slot drains the next parked request.
        final int sharedLimit = 1;
        final String bucket = groupBucketKey("drain");
        WorkloadGroupSharedThrottleService service = newService();
        stubGroupFor(bucket, sharedLimit);

        // A stand-in for this coordinator's queues, which holds `parked` requests and admits one per grant. It keeps the
        // reserved permit, so the test can complete that request by closing it.
        final AtomicInteger parked = new AtomicInteger(3);
        final AtomicInteger admits = new AtomicInteger(0);
        final List<Releasable> heldPermits = new ArrayList<>();
        wireQueue(service, (bucketKey, reservedPermit) -> {
            if (parked.get() <= 0) {
                return NOT_ADMITTED; // nothing left to admit, so the grant goes unused and this waiter is deregistered
            }
            parked.decrementAndGet();
            admits.incrementAndGet();
            heldPermits.add(reservedPermit);
            return ADMITTED;
        });

        Releasable slotHolder = awaitGrant(service, bucket, sharedLimit);
        assertNotNull("first acquire takes the only shared slot", slotHolder);
        for (int i = 0; i < 3; i++) {
            denyAndRegister(service, bucket, sharedLimit);
        }
        assertEquals("one Set membership for the coordinator regardless of parked count", 1, service.waiterCount(bucket));

        slotHolder.close();
        assertEquals("first freed slot drains exactly one parked request", 1, admits.get());
        assertEquals("coordinator must remain registered while it still has parked requests", 1, service.waiterCount(bucket));

        heldPermits.remove(0).close();
        assertEquals("second freed slot drains the second parked request", 2, admits.get());
        assertEquals(1, service.waiterCount(bucket));

        heldPermits.remove(0).close();
        assertEquals("third freed slot drains the third (last) parked request", 3, admits.get());

        // The last request completes with nothing left queued. The next grant comes back unused, so the coordinator
        // self-deregisters and the freed slot returns to the pool. No stranding, no leaked permit.
        heldPermits.remove(0).close();
        assertEquals("no further admits once the queue is empty", 3, admits.get());
        assertEquals("coordinator self-reconciles out of the registry when it has nothing queued", 0, service.waiterCount(bucket));
        assertEquals("no shared permit leaked after the burst fully drains", 0, service.tracker().inFlight(bucket));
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
        service.acquireAsync("b", 1, NO_SUCH_TASK, false, ActionListener.wrap(p -> fail("must not admit: " + p), failure::set));
        assertNotNull("listener must be invoked inline", failure.get());
        assertTrue("empty ring must report the shared tier unavailable", isUnavailable(failure.get()));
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
        service.acquireAsync("b", 1, NO_SUCH_TASK, false, ActionListener.wrap(p -> fail("must not admit: " + p), failure::set));

        // An inline result proves the nodeConnected() pre-check fired: the mock cannot intercept the final sendRequest,
        // so sending would throw rather than complete the listener.
        assertNotNull("listener must be invoked inline (no RTT to a dead node)", failure.get());
        assertTrue("disconnected owner -> shared tier unavailable", isUnavailable(failure.get()));
    }

    public void testAcquirePermitRequestSerializationRoundTrip() throws Exception {
        for (boolean wantsQueue : new boolean[] { false, true }) {
            AcquirePermitRequest original = new AcquirePermitRequest(
                "grp1:username:alice",
                42,
                "permit-xyz",
                123_456_789L,
                "coordinator-ephemeral-id",
                randomLongBetween(0, Long.MAX_VALUE),
                wantsQueue
            );
            AcquirePermitRequest copy = copyWriteable(original, writableRegistry(), AcquirePermitRequest::new);
            assertEquals(original.bucketKey, copy.bucketKey);
            assertEquals(original.sharedLimit, copy.sharedLimit);
            assertEquals(original.permitId, copy.permitId);
            assertEquals("the owner applies its own TTL, whatever the sender held", PERMIT_TTL_NANOS, copy.ttlNanos);
            assertEquals(original.coordinatorId, copy.coordinatorId);
            assertEquals(original.coordinatorTaskId, copy.coordinatorTaskId);
            assertEquals(wantsQueue, copy.wantsQueue);
            // The ephemeral id is the coordinator's only identity on the wire: no persistent node id is sent.
            assertEquals(fullAcquireRequestBody().keySet(), writtenRequestKeys(original));
        }
    }

    public void testAcquirePermitResponseSerializationRoundTrip() throws Exception {
        for (AcquirePermitResponse original : List.of(
            AcquirePermitResponse.GRANTED,
            AcquirePermitResponse.DENIED,
            AcquirePermitResponse.DENIED_AND_REGISTERED,
            AcquirePermitResponse.NOT_OWNER
        )) {
            AcquirePermitResponse copy = copyWriteable(original, writableRegistry(), AcquirePermitResponse::new);
            assertEquals(original.granted, copy.granted);
            assertEquals(original.notOwner, copy.notOwner);
            assertEquals(original.registered, copy.registered);
        }
    }

    /** Only the explicit registered-denial response may claim a registration (never silently "registered"). */
    public void testAcquireResponseConstantsOnlyRegisterOnARegisteredDenial() {
        assertFalse(AcquirePermitResponse.GRANTED.registered);
        assertFalse(AcquirePermitResponse.DENIED.registered);
        assertFalse(AcquirePermitResponse.NOT_OWNER.registered);
        assertTrue(AcquirePermitResponse.DENIED_AND_REGISTERED.registered);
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
        AcquirePermitResponse response = service.handleAcquire(acquireRequest(key, "stale"));
        assertFalse("a former owner must not grant against its stale counter", response.granted);
        assertTrue("the refusal must say not_owner, not denied", response.notOwner);
        assertEquals("existing records drain by release or TTL, never cleared", 1, service.tracker().inFlight(key));
    }

    public void testJoiningNodeGrantsBeforeItsFirstClusterStateInsteadOfRefusing() {
        // Coordinators that applied this node's join route its buckets here before it applies its own first cluster state.
        WorkloadGroupSharedThrottleService joining = new WorkloadGroupSharedThrottleService(clusterService, threadPool, transportService);
        AcquirePermitResponse early = joining.handleAcquire(acquireRequest("b", "early"));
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
        AcquirePermitResponse response = owner.handleAcquire(acquireRequest(key, "racy"));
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
        local.acquireAsync(key, 5, NO_SUCH_TASK, false, ActionListener.wrap(p -> fail("must not admit: " + p), failure::set));
        assertTrue("the bucket must move during the tracker acquire", localClock.fired());
        // Once to build the request and once for the post-acquire re-check.
        Mockito.verify(clusterService, Mockito.times(2)).localNode();
        assertTrue("lost ownership mid-acquire must report the shared tier unavailable", isUnavailable(failure.get()));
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

    private static AcquirePermitRequest acquireRequest(String key, String permitId) {
        return acquireRequest(key, permitId, "coord");
    }

    private static AcquirePermitRequest acquireRequest(String key, String permitId, String coordinatorId) {
        return new AcquirePermitRequest(key, 5, permitId, PERMIT_TTL_NANOS, coordinatorId, NO_SUCH_TASK, false);
    }

    // An acquire as the given coordinator sends it; wantsQueue asks the owner to register it as a waiter on a denial.
    private static AcquirePermitRequest acquireRequest(
        String key,
        int sharedLimit,
        String permitId,
        DiscoveryNode coordinator,
        boolean wantsQueue
    ) {
        return new AcquirePermitRequest(
            key,
            sharedLimit,
            permitId,
            PERMIT_TTL_NANOS,
            coordinator.getEphemeralId(),
            NO_SUCH_TASK,
            wantsQueue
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
            ACQUIRE_TIMEOUT,
            now::get
        );
        deliverNodesChanged(service, clusterService.state().nodes());
        int permits = MAX_QUEUED_CHECKS + 1;
        for (int i = 0; i < permits; i++) {
            assertTrue(tryAcquire(service.tracker(), "b", permits, "p" + i, PERMIT_TTL_NANOS, localNode.getEphemeralId(), i + 1));
        }

        now.addAndGet(PERMIT_TTL_NANOS + 1);
        service.tracker().sweepExpired();
        assertEquals(MAX_QUEUED_CHECKS, service.queuedChecks().size());
        assertEquals("the overflowing permit stays counted", permits, service.tracker().inFlight("b"));

        // The overflowing permit was extended rather than left pending: once the extension passes, a scan collects it again.
        service.queuedChecks().clear();
        now.addAndGet(FAILED_CHECK_TTL.nanos() + 1);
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
        assertTrue(tryAcquire(service.tracker(), "b", 5, "new", PERMIT_TTL_NANOS, secondIncarnation.getEphemeralId()));

        ClusterChangedEvent restart = nodesChangedEvent(before, after);
        assertTrue("precondition: the restart must register as a node change", restart.nodesChanged());
        service.clusterChanged(restart);
        assertEquals("only the old incarnation's permit is purged", 1, service.tracker().inFlight("b"));
        assertEquals(
            "the survivor belongs to the new incarnation",
            Map.of("b", 1),
            service.tracker().releaseAllFrom(Set.of(secondIncarnation.getEphemeralId()))
        );
    }

    public void testCoordinatorPurgeDropsItsWaitersAndOffersTheFreedSlot() {
        final String groupId = "purge";
        final String bucket = groupBucketKey(groupId);
        DiscoveryNode leaving = coordinatingOnlyNode("leaving");
        DiscoveryNodes before = DiscoveryNodes.builder().add(localNode).add(leaving).localNodeId("local").build();
        DiscoveryNodes after = DiscoveryNodes.builder().add(localNode).localNodeId("local").build();
        ClusterState state = clusterState(before, Map.of(groupId, sharedLimitGroup(groupId, 1, Settings.EMPTY)));
        when(clusterService.state()).thenReturn(state);
        when(transportService.nodeConnected(leaving)).thenReturn(true);
        when(threadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(OpenSearchExecutors.newDirectExecutorService());
        WorkloadGroupSharedThrottleService service = newService();
        AtomicInteger admits = new AtomicInteger();
        wireQueue(service, (bucketKey, permit) -> {
            admits.incrementAndGet();
            return ADMITTED;
        });

        assertTrue(service.handleAcquire(acquireRequest(bucket, 1, "held-by-leaving", leaving, false)).granted);
        AcquirePermitResponse leavingWaits = service.handleAcquire(acquireRequest(bucket, 1, "leaving-denied", leaving, true));
        assertTrue("precondition: the leaving coordinator is a registered waiter", leavingWaits.registered);
        denyAndRegister(service, bucket, 1);
        assertEquals(2, service.waiterCount(bucket));

        deliverNodesChanged(service, before, after);
        assertEquals("the departed coordinator's waiter registration is dropped", 1, service.waiterCount(bucket));
        assertEquals("the purged permit's slot is pushed to the remaining waiter", 1, admits.get());
        assertEquals("the pushed grant holds the only slot", 1, service.tracker().inFlight(bucket));
    }

    public void testTaskCheckUsesExistingTaskManagerAndCountsCancelledTasks() {
        TaskManager taskManager = Mockito.mock(TaskManager.class);
        when(transportService.getTaskManager()).thenReturn(taskManager);
        SearchTask task = new SearchTask(42, "transport", "indices:data/read/search", () -> "search", TaskId.EMPTY_TASK_ID, Map.of());
        task.cancel("still stopping");
        when(taskManager.getTask(42)).thenReturn(task);
        WorkloadGroupSharedThrottleService service = newService();
        TaskCheckResponse response = service.checkTasks(new TaskCheckRequest(localNode.getEphemeralId(), new long[] { 41, 42, 43 }));
        assertArrayEquals(new boolean[] { false, true, false }, response.active);
        Mockito.verify(taskManager).getTask(41);
        Mockito.verify(taskManager).getTask(42);
        Mockito.verify(taskManager).getTask(43);
        Mockito.verifyNoMoreInteractions(taskManager);
    }

    public void testTaskCheckReportsATaskWaitingInTheQueueInactive() {
        // A WAITING request holds no shared permit, so a permit recorded for its task is a grant whose reply was lost.
        // Reported active, it would be renewed for as long as the request waits. A running task is still reported active.
        TaskManager taskManager = Mockito.mock(TaskManager.class);
        when(transportService.getTaskManager()).thenReturn(taskManager);
        when(taskManager.getTask(41)).thenReturn(
            new SearchTask(41, "transport", "indices:data/read/search", () -> "parked", TaskId.EMPTY_TASK_ID, Map.of())
        );
        when(taskManager.getTask(42)).thenReturn(
            new SearchTask(42, "transport", "indices:data/read/search", () -> "running", TaskId.EMPTY_TASK_ID, Map.of())
        );
        WorkloadGroupSharedThrottleService service = newService();
        TaskCheckRequest request = new TaskCheckRequest(localNode.getEphemeralId(), new long[] { 41, 42, 43 });
        assertArrayEquals(
            "with nothing waiting, a registered task is active",
            new boolean[] { true, true, false },
            service.checkTasks(request).active
        );

        WorkloadGroupQueueService queue = wireQueue(service, (bucketKey, permit) -> NOT_ADMITTED);
        when(queue.isWaiting(41L)).thenReturn(true);
        when(queue.isWaiting(43L)).thenReturn(true);
        assertArrayEquals(new boolean[] { false, true, false }, service.checkTasks(request).active);
    }

    public void testTaskCheckRejectsAnotherCoordinatorIncarnation() {
        TaskManager taskManager = Mockito.mock(TaskManager.class);
        when(transportService.getTaskManager()).thenReturn(taskManager);
        WorkloadGroupSharedThrottleService service = newService();
        expectThrows(IllegalStateException.class, () -> service.checkTasks(new TaskCheckRequest("old-incarnation", new long[] { 42 })));
        Mockito.verifyNoInteractions(taskManager);
    }

    public void testTaskCheckRequestSerializationRoundTrip() throws Exception {
        long[] ids = new long[MAX_TASKS_PER_CHECK];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = randomLongBetween(0, Long.MAX_VALUE);
        }
        TaskCheckRequest original = new TaskCheckRequest("coordinator", ids);
        TaskCheckRequest copy = copyWriteable(original, writableRegistry(), TaskCheckRequest::new);
        assertEquals(original.coordinatorId, copy.coordinatorId);
        assertArrayEquals(original.taskIds, copy.taskIds);
    }

    public void testTaskCheckResponseSerializationRoundTrip() throws Exception {
        boolean[] active = new boolean[MAX_TASKS_PER_CHECK];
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
            new TaskCheckRequest("coordinator", new long[MAX_TASKS_PER_CHECK + 1]).writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                expectThrows(IOException.class, () -> new TaskCheckRequest(in));
            }
        }
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            new TaskCheckResponse(new boolean[MAX_TASKS_PER_CHECK + 1]).writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                expectThrows(IOException.class, () -> new TaskCheckResponse(in));
            }
        }
    }

    public void testReleasePermitResponseIgnoresFieldsAddedByANewerPeer() throws Exception {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            ReleasePermitResponse.INSTANCE.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                new ReleasePermitResponse(in);
                assertEquals(0, in.available());
            }
        }
        Map<String, Object> body = new HashMap<>();
        body.put("future_was_known", true);
        StreamInput in = bodyBytes(body, false);
        new ReleasePermitResponse(in);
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

    // A workload group whose whole-group bucket (see groupBucketKey) the service's ring maps to owner.
    private static String groupOwnedBy(WorkloadGroupSharedThrottleService service, DiscoveryNode owner) {
        for (int i = 0; i < 10000; i++) {
            String groupId = "group-" + i;
            if (service.ring().ownerFor(groupBucketKey(groupId)).filter(owner::equals).isPresent()) {
                return groupId;
            }
        }
        throw new AssertionError("no group whose bucket " + owner + " owns");
    }

    private static String bucketOwnedBy(WorkloadGroupSharedThrottleService service, DiscoveryNode owner) {
        for (int i = 0; i < 10000; i++) {
            String candidate = "bucket-" + i;
            if (service.ring().ownerFor(candidate).filter(owner::equals).isPresent()) {
                return candidate;
            }
        }
        throw new AssertionError("no bucket owned by " + owner);
    }

    public void testReleasePermitRequestSerializationRoundTrip() throws Exception {
        ReleasePermitRequest original = new ReleasePermitRequest("grp1:group", "permit-abc");
        ReleasePermitRequest copy = copyWriteable(original, writableRegistry(), ReleasePermitRequest::new);
        assertEquals(original.bucketKey, copy.bucketKey);
        assertEquals(original.permitId, copy.permitId);

        // A release only names the permit: an unused grant is returned by the GRANT's reply, not by a flagged RELEASE.
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            original.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                TaskId.readFromStream(in); // TransportRequest preamble
                assertEquals(
                    Set.of(ReleasePermitRequest.KEY_BUCKET, ReleasePermitRequest.KEY_PERMIT_ID),
                    in.readMap(StreamInput::readString, StreamInput::readGenericValue).keySet()
                );
            }
        }
    }

    public void testGrantPermitRequestSerializationRoundTrip() throws Exception {
        GrantPermitRequest original = new GrantPermitRequest("grp1:group", "permit-g");
        GrantPermitRequest copy = copyWriteable(original, writableRegistry(), GrantPermitRequest::new);
        assertEquals("grp1:group", copy.bucketKey);
        assertEquals("permit-g", copy.permitId);

        // The coordinator needs no limit, so the grant carries none: a dead strict field would bind every future owner.
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            original.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                TaskId.readFromStream(in); // TransportRequest preamble
                assertEquals(
                    Set.of(GrantPermitRequest.KEY_BUCKET, GrantPermitRequest.KEY_PERMIT_ID),
                    in.readMap(StreamInput::readString, StreamInput::readGenericValue).keySet()
                );
            }
        }
    }

    public void testGrantPermitResponseSerializationRoundTrip() throws Exception {
        final long taskId = randomLongBetween(1, Long.MAX_VALUE);
        for (OptionalLong admitted : List.of(OptionalLong.empty(), OptionalLong.of(taskId))) {
            GrantPermitResponse original = new GrantPermitResponse(admitted);
            GrantPermitResponse copy = copyWriteable(original, writableRegistry(), GrantPermitResponse::new);
            assertEquals(admitted, copy.admittedTaskId);

            // Always written, as a list of zero or one ids: "nothing admitted" is an empty list, never a sentinel id.
            try (BytesStreamOutput out = new BytesStreamOutput()) {
                original.writeTo(out);
                try (StreamInput in = out.bytes().streamInput()) {
                    assertEquals(
                        Map.of(GrantPermitResponse.KEY_ADMITTED_TASK_IDS, admitted.isPresent() ? List.of(taskId) : List.of()),
                        in.readMap(StreamInput::readString, StreamInput::readGenericValue)
                    );
                }
            }
        }
        assertEquals(OptionalLong.empty(), GrantPermitResponse.NOT_ADMITTED.admittedTaskId);
    }

    public void testRegisterWaiterRequestSerializationRoundTrip() throws Exception {
        RegisterWaiterRequest original = new RegisterWaiterRequest("grp1:group", "coordinator-ephemeral-id");
        RegisterWaiterRequest copy = copyWriteable(original, writableRegistry(), RegisterWaiterRequest::new);
        assertEquals(original.bucketKey, copy.bucketKey);
        assertEquals(original.coordinatorId, copy.coordinatorId);
        // The sender is named by its ephemeral id, as on an acquire: no persistent node id is sent.
        assertEquals(Set.of(RegisterWaiterRequest.KEY_BUCKET, RegisterWaiterRequest.KEY_COORDINATOR), writtenRequestKeys(original));
        assertEquals("the same key as the acquire's", AcquirePermitRequest.KEY_COORDINATOR, RegisterWaiterRequest.KEY_COORDINATOR);
    }

    public void testRegisterWaiterResponseSerializationRoundTrip() throws Exception {
        for (boolean registered : new boolean[] { true, false }) {
            RegisterWaiterResponse original = new RegisterWaiterResponse(registered);
            RegisterWaiterResponse copy = copyWriteable(original, writableRegistry(), RegisterWaiterResponse::new);
            assertEquals(registered, copy.registered);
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

    // Every key a current writer sends, so tolerance and strictness tests start from a complete body.
    private static Map<String, Object> fullAcquireRequestBody() {
        Map<String, Object> body = new HashMap<>();
        body.put(AcquirePermitRequest.KEY_BUCKET, "grp1:group");
        body.put(AcquirePermitRequest.KEY_SHARED_LIMIT, 5);
        body.put(AcquirePermitRequest.KEY_PERMIT_ID, "permit-abc");
        body.put(AcquirePermitRequest.KEY_COORDINATOR, "eph-coordinator");
        body.put(AcquirePermitRequest.KEY_COORDINATOR_TASK_ID, 7L);
        body.put(AcquirePermitRequest.KEY_WANTS_QUEUE, true);
        return body;
    }

    private static Map<String, Object> fullAcquireResponseBody() {
        Map<String, Object> body = new HashMap<>();
        body.put(AcquirePermitResponse.KEY_GRANTED, false);
        body.put(AcquirePermitResponse.KEY_NOT_OWNER, false);
        body.put(AcquirePermitResponse.KEY_REGISTERED, true);
        return body;
    }

    private static Map<String, Object> fullReleaseRequestBody() {
        Map<String, Object> body = new HashMap<>();
        body.put(ReleasePermitRequest.KEY_BUCKET, "grp1:group");
        body.put(ReleasePermitRequest.KEY_PERMIT_ID, "permit-abc");
        return body;
    }

    private static Map<String, Object> fullGrantRequestBody() {
        Map<String, Object> body = new HashMap<>();
        body.put(GrantPermitRequest.KEY_BUCKET, "grp1:group");
        body.put(GrantPermitRequest.KEY_PERMIT_ID, "permit-g");
        return body;
    }

    private static Map<String, Object> fullGrantResponseBody(List<?> admittedTaskIds) {
        Map<String, Object> body = new HashMap<>();
        body.put(GrantPermitResponse.KEY_ADMITTED_TASK_IDS, admittedTaskIds);
        return body;
    }

    private static Map<String, Object> fullRegisterWaiterRequestBody() {
        Map<String, Object> body = new HashMap<>();
        body.put(RegisterWaiterRequest.KEY_BUCKET, "grp1:group");
        body.put(RegisterWaiterRequest.KEY_COORDINATOR, "eph-coordinator");
        return body;
    }

    private static Map<String, Object> fullRegisterWaiterResponseBody() {
        Map<String, Object> body = new HashMap<>();
        body.put(RegisterWaiterResponse.KEY_REGISTERED, true);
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
        AcquirePermitRequest parsed = new AcquirePermitRequest(in);
        assertEquals("grp1:group", parsed.bucketKey);
        assertEquals(5, parsed.sharedLimit);
        assertEquals("permit-abc", parsed.permitId);
        assertEquals(PERMIT_TTL_NANOS, parsed.ttlNanos);
        assertEquals("eph-coordinator", parsed.coordinatorId);
        assertEquals(7L, parsed.coordinatorTaskId);
        assertTrue(parsed.wantsQueue);
        assertEquals("unknown keys must be consumed, not left as trailing bytes", 0, in.available());
    }

    public void testAcquirePermitRequestIsStrict() throws Exception {
        // Every field that shipped with throttling (3.10) is required, so a missing one fails decoding (reported unavailable).
        Map<String, Object> baseline = fullAcquireRequestBody();
        baseline.remove(AcquirePermitRequest.KEY_WANTS_QUEUE);
        assertEveryKeyRequired(baseline, true, AcquirePermitRequest::new);
    }

    // wants_queue postdates 3.10, so an acquire from a 3.10 coordinator, which lacks it, reads as not asking to queue.
    public void testAcquirePermitRequestWithoutWantsQueueReadsAsFalse() throws Exception {
        Map<String, Object> body = fullAcquireRequestBody();
        body.remove(AcquirePermitRequest.KEY_WANTS_QUEUE);
        StreamInput in = bodyBytes(body, true);
        AcquirePermitRequest parsed = new AcquirePermitRequest(in);
        assertFalse(parsed.wantsQueue);
        assertEquals("grp1:group", parsed.bucketKey);
        assertEquals(0, in.available());

        body.put(AcquirePermitRequest.KEY_WANTS_QUEUE, "true");
        StreamInput wrongType = bodyBytes(body, true);
        expectThrows(IllegalStateException.class, () -> new AcquirePermitRequest(wrongType));
    }

    public void testAcquirePermitRequestAcceptsAWidenedNumericType() throws Exception {
        // A peer that widens shared_limit to a long must still interoperate.
        Map<String, Object> body = fullAcquireRequestBody();
        body.put(AcquirePermitRequest.KEY_SHARED_LIMIT, 5L);
        AcquirePermitRequest parsed = new AcquirePermitRequest(bodyBytes(body, true));
        assertEquals(5, parsed.sharedLimit);
    }

    public void testAcquirePermitResponseIgnoresFieldsAddedByANewerPeer() throws Exception {
        StreamInput in = bodyBytes(withFutureFields(fullAcquireResponseBody()), false); // TransportResponse has no TaskId preamble
        AcquirePermitResponse parsed = new AcquirePermitResponse(in);
        assertFalse(parsed.granted);
        assertFalse(parsed.notOwner);
        assertTrue(parsed.registered);
        assertEquals(0, in.available());
    }

    public void testAcquirePermitResponseIsStrict() throws Exception {
        Map<String, Object> baseline = fullAcquireResponseBody();
        baseline.remove(AcquirePermitResponse.KEY_REGISTERED);
        assertEveryKeyRequired(baseline, false, AcquirePermitResponse::new);
    }

    // registered postdates 3.10, so a reply from a 3.10 owner, which lacks it, reads as "not registered", which is all a
    // 3.10 owner can mean since it keeps no waiters.
    public void testAcquirePermitResponseWithoutRegisteredReadsAsFalse() throws Exception {
        Map<String, Object> body = fullAcquireResponseBody();
        body.remove(AcquirePermitResponse.KEY_REGISTERED);
        StreamInput in = bodyBytes(body, false);
        AcquirePermitResponse parsed = new AcquirePermitResponse(in);
        assertFalse(parsed.registered);
        assertEquals(0, in.available());

        body.put(AcquirePermitResponse.KEY_REGISTERED, 1);
        StreamInput wrongType = bodyBytes(body, false);
        expectThrows(IllegalStateException.class, () -> new AcquirePermitResponse(wrongType));
    }

    public void testReleasePermitRequestIgnoresFieldsAddedByANewerPeer() throws Exception {
        Map<String, Object> body = withFutureFields(fullReleaseRequestBody());
        body.put("shared_limit", 5);
        // Not part of the format: a release carries no deregistration signal, whoever sends it.
        body.put("requesting_node_id", "node-1");
        body.put("unused_grant", true);
        StreamInput in = bodyBytes(body, true);
        ReleasePermitRequest parsed = new ReleasePermitRequest(in);
        assertEquals("grp1:group", parsed.bucketKey);
        assertEquals("permit-abc", parsed.permitId);
        assertEquals(0, in.available());
    }

    public void testReleasePermitRequestIsStrictLikeTheOthers() throws Exception {
        assertEveryKeyRequired(fullReleaseRequestBody(), true, ReleasePermitRequest::new);
    }

    public void testGrantPermitRequestIgnoresFieldsAddedByANewerPeer() throws Exception {
        Map<String, Object> body = withFutureFields(fullGrantRequestBody());
        body.put("shared_limit", 4); // not part of the format: the coordinator needs no limit
        StreamInput in = bodyBytes(body, true);
        GrantPermitRequest parsed = new GrantPermitRequest(in);
        assertEquals("grp1:group", parsed.bucketKey);
        assertEquals("permit-g", parsed.permitId);
        assertEquals(0, in.available());
    }

    public void testGrantPermitRequestIsStrict() throws Exception {
        assertEveryKeyRequired(fullGrantRequestBody(), true, GrantPermitRequest::new);
    }

    public void testGrantPermitResponseIgnoresFieldsAddedByANewerPeer() throws Exception {
        for (List<?> admittedTaskIds : List.of(List.of(), List.of(7L))) {
            StreamInput in = bodyBytes(withFutureFields(fullGrantResponseBody(admittedTaskIds)), false);
            GrantPermitResponse parsed = new GrantPermitResponse(in);
            assertEquals(admittedTaskIds.isEmpty() ? OptionalLong.empty() : OptionalLong.of(7L), parsed.admittedTaskId);
            assertEquals("unknown keys must be consumed, not left as trailing bytes", 0, in.available());
        }
    }

    public void testGrantPermitResponseIsStrict() throws Exception {
        // A missing outcome is rejected, never read as "nothing admitted" (which would reclaim a slot a search holds).
        assertEveryKeyRequired(fullGrantResponseBody(List.of(7L)), false, GrantPermitResponse::new);
        assertEveryKeyRequired(fullGrantResponseBody(List.of()), false, GrantPermitResponse::new);
    }

    public void testGrantPermitResponseRejectsMoreThanOneAdmittedTask() throws Exception {
        // One grant admits at most one request.
        IOException e = expectThrows(
            IOException.class,
            () -> new GrantPermitResponse(bodyBytes(fullGrantResponseBody(List.of(7L, 8L)), false))
        );
        assertTrue(e.getMessage(), e.getMessage().contains(GrantPermitResponse.KEY_ADMITTED_TASK_IDS));
    }

    public void testGrantPermitResponseRejectsAMalformedOutcome() throws Exception {
        for (Object malformed : List.<Object>of(7L, "7", List.of("seven"), List.of(true))) {
            Map<String, Object> body = new HashMap<>();
            body.put(GrantPermitResponse.KEY_ADMITTED_TASK_IDS, malformed);
            IllegalStateException e = expectThrows(IllegalStateException.class, () -> new GrantPermitResponse(bodyBytes(body, false)));
            assertTrue(e.getMessage(), e.getMessage().contains(GrantPermitResponse.KEY_ADMITTED_TASK_IDS));
        }
    }

    public void testRegisterWaiterRequestIgnoresFieldsAddedByANewerPeer() throws Exception {
        Map<String, Object> body = withFutureFields(fullRegisterWaiterRequestBody());
        body.put("requesting_node_id", "node-1"); // not part of the format: an older dev build sent it
        StreamInput in = bodyBytes(body, true);
        RegisterWaiterRequest parsed = new RegisterWaiterRequest(in);
        assertEquals("grp1:group", parsed.bucketKey);
        assertEquals("eph-coordinator", parsed.coordinatorId);
        assertEquals(0, in.available());
    }

    public void testRegisterWaiterRequestIsStrict() throws Exception {
        assertEveryKeyRequired(fullRegisterWaiterRequestBody(), true, RegisterWaiterRequest::new);
        // An older dev build named itself by its persistent id only: that id is ignored, and the missing key is reported.
        Map<String, Object> older = new HashMap<>();
        older.put(RegisterWaiterRequest.KEY_BUCKET, "grp1:group");
        older.put("requesting_node_id", "node-1");
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> new RegisterWaiterRequest(bodyBytes(older, true)));
        assertTrue(e.getMessage(), e.getMessage().contains(RegisterWaiterRequest.KEY_COORDINATOR));
    }

    public void testRegisterWaiterResponseIgnoresFieldsAddedByANewerPeer() throws Exception {
        StreamInput in = bodyBytes(withFutureFields(fullRegisterWaiterResponseBody()), false);
        assertTrue(new RegisterWaiterResponse(in).registered);
        assertEquals(0, in.available());
    }

    public void testRegisterWaiterResponseIsStrict() throws Exception {
        assertEveryKeyRequired(fullRegisterWaiterResponseBody(), false, RegisterWaiterResponse::new);
    }

    // The action names and body keys every other version uses, spelled out rather than taken from the constants: renaming
    // one changes the writer and the reader alike, so every round trip still passes while a mixed cluster breaks.
    public void testActionNamesAndBodyKeysAreFixed() throws IOException {
        assertEquals("internal:wlm/throttle/shared/acquire", ACQUIRE_ACTION_NAME);
        assertEquals("internal:wlm/throttle/shared/release", RELEASE_ACTION_NAME);
        assertEquals("internal:wlm/throttle/shared/check_tasks", CHECK_TASKS_ACTION_NAME);
        assertEquals("internal:wlm/throttle/shared/grant", GRANT_ACTION_NAME);
        assertEquals("internal:wlm/throttle/shared/register_waiter", REGISTER_WAITER_ACTION_NAME);

        assertEquals(
            Set.of("bucket_key", "shared_limit", "permit_id", "coordinator_node_id", "coordinator_task_id", "wants_queue"),
            writtenRequestKeys(acquireRequest("grp1:group", "permit-1"))
        );
        assertEquals(Set.of("granted", "not_owner", "registered"), writtenResponseKeys(AcquirePermitResponse.DENIED));
        assertEquals(Set.of("bucket_key", "permit_id"), writtenRequestKeys(new ReleasePermitRequest("grp1:group", "permit-1")));
        assertEquals(Set.of(), writtenResponseKeys(ReleasePermitResponse.INSTANCE));
        assertEquals(
            Set.of("coordinator_node_id", "task_ids"),
            writtenRequestKeys(new TaskCheckRequest("eph-coordinator", new long[] { 7 }))
        );
        assertEquals(Set.of("active"), writtenResponseKeys(new TaskCheckResponse(new boolean[] { true })));
        assertEquals(
            Set.of("bucket_key", "coordinator_node_id"),
            writtenRequestKeys(new RegisterWaiterRequest("grp1:group", "eph-coordinator"))
        );
        assertEquals(Set.of("registered"), writtenResponseKeys(RegisterWaiterResponse.NOT_REGISTERED));
        assertEquals(Set.of("bucket_key", "permit_id"), writtenRequestKeys(new GrantPermitRequest("grp1:group", "permit-1")));
        assertEquals(Set.of("admitted_task_ids"), writtenResponseKeys(GrantPermitResponse.NOT_ADMITTED));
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

    public void testSlotFreedBetweenLocalDenialAndRegistrationStillWakesTheWaiter() {
        // The slot frees after the failed tryAcquire but before registerWaiter, so it sees no waiter and is offered to
        // nobody. Without the post-registration re-check the request would wait for an unrelated later release.
        // The denying acquire itself opens that window. The holder's permit has expired, so the acquire collects it and,
        // once the bucket lock is released (after the denial, before registration), runs its task check inline. The check
        // finds the holder's search finished and frees the slot while this coordinator is not yet a waiter.
        final String bucket = groupBucketKey("deny-register-race");
        final AtomicLong nanos = new AtomicLong(0L);
        inlineTaskChecks();
        WorkloadGroupSharedThrottleService service = newService(nanos::get);
        stubGroupFor(bucket, 1);
        AtomicInteger admits = new AtomicInteger();
        wireQueue(service, (bucketKey, permit) -> {
            admits.incrementAndGet();
            return ADMITTED;
        });
        assertNotNull(awaitGrant(service, bucket, 1));
        nanos.set(PERMIT_TTL_NANOS + 1);

        denyAndRegister(service, bucket, 1);

        assertEquals("the expired holder's slot was freed inside the denial window", 0, service.tracker().pendingChecks());
        assertEquals("the slot freed inside the window must be offered to the new waiter", 1, admits.get());
        assertEquals("only the pushed grant holds the slot", 1, service.tracker().inFlight(bucket));
    }

    public void testReconcileRetainedWaitersWithTheLocalOwner() {
        final String bucket = groupBucketKey("g1");
        WorkloadGroupSharedThrottleService service = newService();

        // No shared tier in this node's view, so nothing is registered.
        service.reconcileRetainedWaiters(bucket);
        assertEquals(0, service.waiterCount(bucket));

        stubGroupFor(bucket, 1);
        Releasable holder = awaitGrant(service, bucket, 1);
        service.reconcileRetainedWaiters(bucket);
        assertEquals("the backstop restores a dropped waiter membership", 1, service.waiterCount(bucket));
        holder.close();
    }

    public void testReconcileRetainedWaitersNeverSendsARegistrationToAnOwnerBeforeQueueing() {
        // An owner before WorkloadGroupQueueSettings.MIN_SUPPORTED_VERSION has no REGISTER_WAITER handler.
        final DiscoveryNode olderOwner = dataNode(
            "older-owner",
            VersionUtils.getPreviousVersion(WorkloadGroupQueueSettings.MIN_SUPPORTED_VERSION)
        );
        WorkloadGroupSharedThrottleService service = serviceWithRing(
            DiscoveryNodes.builder().add(localNode).add(olderOwner).localNodeId(localNode.getId()).build()
        );
        final String bucket = groupBucketKey(groupOwnedBy(service, olderOwner));
        stubGroupFor(bucket, 1);

        // The mock cannot intercept the final sendRequest, so a send would throw here. Returning before the connection
        // check proves the registration was never attempted.
        service.reconcileRetainedWaiters(bucket);

        Mockito.verify(transportService, Mockito.never()).nodeConnected(olderOwner);
        assertEquals(0, service.waiterCount(bucket));
    }

    public void testReconcileRetainedWaitersSendsNothingForABucketWithoutASharedTier() {
        // Only the node tier admits the requests of a group without shared_limit, so there is no owner to register with.
        final DiscoveryNode owner = dataNode("owner");
        WorkloadGroupSharedThrottleService service = serviceWithRing(
            DiscoveryNodes.builder().add(localNode).add(owner).localNodeId(localNode.getId()).build()
        );
        final String groupId = groupOwnedBy(service, owner);
        when(metadata.workloadGroups()).thenReturn(Map.of(groupId, nodeLimitGroup(groupId)));

        // As above, a send would throw, so returning before the connection check proves nothing was sent.
        service.reconcileRetainedWaiters(groupBucketKey(groupId));

        Mockito.verify(transportService, Mockito.never()).nodeConnected(owner);
    }

    public void testOwnerReturningReRegistersRetainedWaitersAndAdmitsThem() {
        final String bucket = groupBucketKey("g1");
        stubGroupFor(bucket, 1);
        when(threadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(OpenSearchExecutors.newDirectExecutorService());
        WorkloadGroupSharedThrottleService service = newService();
        // One retained request. The first grant admits it, and a later one finds nothing to admit.
        List<Releasable> admitted = new ArrayList<>();
        WorkloadGroupQueueService queue = wireQueue(service, (bucketKey, permit) -> {
            if (admitted.isEmpty()) {
                admitted.add(permit);
                return ADMITTED;
            }
            return NOT_ADMITTED;
        });
        when(queue.retainedBucketKeys()).thenReturn(Set.of(bucket));
        final DiscoveryNodes withOwner = clusterService.state().nodes();
        deliverNodesChanged(service, withOwner, DiscoveryNodes.EMPTY_NODES);
        assertFalse("every owner left", service.hasEligibleOwner());
        assertTrue("so nothing was admitted", admitted.isEmpty());

        deliverNodesChanged(service, DiscoveryNodes.EMPTY_NODES, withOwner);

        // The retained bucket registers with its new owner, here this node, whose free slot then admits the request.
        assertEquals("the new owner's grant admits the retained request", 1, admitted.size());
        assertEquals(1, service.waiterCount(bucket));
        assertEquals(1, service.tracker().inFlight(bucket));
        admitted.get(0).close();
        assertEquals(0, service.tracker().inFlight(bucket));
        assertEquals("the unused follow-up grant deregisters the drained coordinator", 0, service.waiterCount(bucket));
    }

    public void testStartSchedulesTheWaiterReconcileEveryIntervalAndStopCancelsIt() {
        // The waiter reconcile is its own task, so it runs on its own interval, whatever the WLM service loop does.
        WorkloadGroupSharedThrottleService service = newService();
        WorkloadGroupQueueService queue = wireQueue(service, (bucketKey, permit) -> NOT_ADMITTED);
        Scheduler.Cancellable sweep = Mockito.mock(Scheduler.Cancellable.class);
        Scheduler.Cancellable reconcile = Mockito.mock(Scheduler.Cancellable.class);
        when(threadPool.scheduleWithFixedDelay(Mockito.any(), Mockito.eq(SWEEP_INTERVAL), Mockito.eq(ThreadPool.Names.GENERIC))).thenReturn(
            sweep
        );
        when(threadPool.scheduleWithFixedDelay(Mockito.any(), Mockito.eq(WAITER_RECONCILE_INTERVAL), Mockito.eq(ThreadPool.Names.GENERIC)))
            .thenReturn(reconcile);

        service.start();
        ArgumentCaptor<Runnable> reconcileTask = ArgumentCaptor.forClass(Runnable.class);
        Mockito.verify(threadPool)
            .scheduleWithFixedDelay(reconcileTask.capture(), Mockito.eq(WAITER_RECONCILE_INTERVAL), Mockito.eq(ThreadPool.Names.GENERIC));
        reconcileTask.getValue().run();
        Mockito.verify(queue).bucketKeysWithWaiting();

        service.stop();
        Mockito.verify(sweep).cancel();
        Mockito.verify(reconcile).cancel();
    }
}
