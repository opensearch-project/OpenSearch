/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.Version;
import org.opensearch.action.search.SearchAction;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchTask;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodeRole;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.CheckedRunnable;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.OpenSearchExecutors;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.core.transport.TransportResponse;
import org.opensearch.search.backpressure.trackers.NodeDuressTrackers;
import org.opensearch.tasks.Task;
import org.opensearch.telemetry.tracing.noop.NoopTracer;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.ConnectTransportException;
import org.opensearch.transport.RequestHandlerRegistry;
import org.opensearch.transport.TestTransportChannel;
import org.opensearch.transport.Transport;
import org.opensearch.transport.TransportChannel;
import org.opensearch.transport.TransportException;
import org.opensearch.transport.TransportInterceptor;
import org.opensearch.transport.TransportRequest;
import org.opensearch.transport.TransportRequestOptions;
import org.opensearch.transport.TransportResponseHandler;
import org.opensearch.transport.TransportService;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.AcquirePermitRequest;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.AcquirePermitResponse;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.RegisterWaiterRequest;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.ReleasePermitRequest;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.RemoteAcquire;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.TaskCheckRequest;
import org.opensearch.wlm.cancellation.WorkloadGroupTaskCancellationService;

import java.io.IOException;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.opensearch.wlm.SharedThrottleTestPermits.ADMITTED;
import static org.opensearch.wlm.SharedThrottleTestPermits.NOT_ADMITTED;
import static org.opensearch.wlm.SharedThrottleTestPermits.NO_SUCH_TASK;
import static org.opensearch.wlm.SharedThrottleTestPermits.clusterState;
import static org.opensearch.wlm.SharedThrottleTestPermits.groupBucketKey;
import static org.opensearch.wlm.SharedThrottleTestPermits.sharedLimitGroup;
import static org.opensearch.wlm.SharedThrottleTestPermits.tryAcquire;
import static org.opensearch.wlm.SharedThrottleTestPermits.wireQueue;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.ACQUIRE_ACTION_NAME;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.CHECK_TASKS_ACTION_NAME;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.FAILED_CHECK_TTL;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.GRANT_ACTION_NAME;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.GRANT_TIMEOUT;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.MAX_TASKS_PER_CHECK;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.REGISTER_WAITER_ACTION_NAME;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.RELEASE_ACTION_NAME;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.isDenial;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.isUnavailable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Exercises the cross-node (remote owner) acquire/release path of {@link WorkloadGroupSharedThrottleService} over two
 * real {@link MockTransportService}s, since {@code TransportService#sendRequest} is final and cannot be mocked.
 */
public class WorkloadGroupSharedThrottleServiceTransportTests extends OpenSearchTestCase {

    // Far above any CI stall, so the grant/deny assertions never race the production 200ms acquire timeout.
    private static final TimeValue GENEROUS_ACQUIRE_TIMEOUT = TimeValue.timeValueSeconds(30);
    // The queue settings of a CoordinatorStack's group.
    private static final Settings QUEUE_5_PER_BUCKET = Settings.builder().put("size_per_bucket", 5).build();

    private ThreadPool threadPool;
    private MockTransportService coordinatorTransport;
    private MockTransportService ownerTransport;

    private ClusterService coordinatorClusterService;
    private ClusterService ownerClusterService;

    private WorkloadGroupSharedThrottleService coordinatorService;
    private WorkloadGroupSharedThrottleService ownerService;

    private DiscoveryNode coordinatorNode;
    private DiscoveryNode ownerNode;
    private AtomicLong ownerClock;

    // A bucket key whose ring owner is the remote (owner) node, forcing the coordinator down the transport path.
    private String remoteKey;

    // The last ACQUIRE response handler a coordinator sent, captured by its transport interceptor.
    private final AtomicReference<RemoteAcquire> sentAcquire = new AtomicReference<>();
    // Counted down once the owner has applied a CHECK_TASKS reply or failure; see expectTaskChecks.
    private final AtomicReference<CountDownLatch> checkRepliesHandled = new AtomicReference<>(new CountDownLatch(0));
    // Counted down once the owner has applied a GRANT reply or failure (see expectGrantReplies).
    private final AtomicReference<CountDownLatch> grantRepliesHandled = new AtomicReference<>(new CountDownLatch(0));
    // Counted down once the coordinator has applied a REGISTER_WAITER reply or failure (see expectRegisterReplies).
    private final AtomicReference<CountDownLatch> registerRepliesHandled = new AtomicReference<>(new CountDownLatch(0));

    @Override
    public void setUp() throws Exception {
        super.setUp();
        threadPool = new TestThreadPool(getClass().getName());

        // Two real transports. Default node roles include DATA at Version.CURRENT (>= WorkloadGroupThrottleSettings.MIN_SUPPORTED_VERSION),
        // so both nodes are eligible ring owners.
        coordinatorTransport = newTransport(chain(captureAcquires(), countCoordinatorReplies()));
        ownerTransport = newTransport(countOwnerReplies());
        coordinatorTransport.start();
        coordinatorTransport.acceptIncomingRequests();
        ownerTransport.start();
        ownerTransport.acceptIncomingRequests();
        // The coordinator must be able to reach the owner for the acquire/release RPCs.
        coordinatorTransport.connectToNode(ownerTransport.getLocalDiscoNode());
        ownerTransport.connectToNode(coordinatorTransport.getLocalDiscoNode());

        coordinatorNode = coordinatorTransport.getLocalDiscoNode();
        ownerNode = ownerTransport.getLocalDiscoNode();

        // Each service sees itself as the local node.
        coordinatorClusterService = mock(ClusterService.class);
        when(coordinatorClusterService.localNode()).thenReturn(coordinatorNode);
        ownerClusterService = mock(ClusterService.class);
        when(ownerClusterService.localNode()).thenReturn(ownerNode);

        // Build one service per transport so BOTH register their acquire/release handlers on their own transport.
        coordinatorService = newService(coordinatorClusterService, coordinatorTransport, GENEROUS_ACQUIRE_TIMEOUT);
        ownerClock = new AtomicLong();
        ownerService = new WorkloadGroupSharedThrottleService(
            ownerClusterService,
            threadPool,
            ownerTransport,
            GENEROUS_ACQUIRE_TIMEOUT,
            ownerClock::get
        );

        // Drive an identical membership (both nodes as data nodes) into both services so they build the same ring and
        // agree on a single deterministic owner per bucket.
        DiscoveryNodes bothNodes = DiscoveryNodes.builder()
            .add(coordinatorNode)
            .add(ownerNode)
            .localNodeId(coordinatorNode.getId())
            .build();
        // Each node's applied state holds both nodes and no workload group until a test applies one.
        applyState(coordinatorClusterService, clusterState(bothNodes, Map.of()));
        applyState(ownerClusterService, clusterState(DiscoveryNodes.builder(bothNodes).localNodeId(ownerNode.getId()).build(), Map.of()));
        wireQueue(ownerService, (bucketKey, permit) -> NOT_ADMITTED);
        // The ring change below schedules a re-registration on GENERIC that reads this node's queue when it runs. Wait for it
        // here, so it cannot run after a test has wired in a real queue and register that test's parked requests again.
        final CountDownLatch reRegistrationRan = new CountDownLatch(1);
        final WorkloadGroupQueueService coordinatorStandIn = wireQueue(coordinatorService, (bucketKey, permit) -> NOT_ADMITTED);
        when(coordinatorStandIn.retainedBucketKeys()).thenAnswer(invocation -> {
            reRegistrationRan.countDown();
            return Set.of();
        });
        deliverNodes(coordinatorService, bothNodes);
        deliverNodes(ownerService, bothNodes);
        assertTrue("the ring change's re-registration must run before the test", reRegistrationRan.await(10, TimeUnit.SECONDS));

        remoteKey = findKeyOwnedBy(ownerNode, coordinatorService, ownerService);
    }

    // A service wired, as Node wires it, with this node's queues, here a stand-in that has nothing queued.
    private WorkloadGroupSharedThrottleService newService(
        ClusterService clusterService,
        MockTransportService transport,
        TimeValue timeout
    ) {
        final WorkloadGroupSharedThrottleService service = new WorkloadGroupSharedThrottleService(
            clusterService,
            threadPool,
            transport,
            timeout
        );
        wireQueue(service, (bucketKey, permit) -> NOT_ADMITTED);
        return service;
    }

    private MockTransportService newTransport(TransportInterceptor interceptor) {
        return MockTransportService.createNewService(
            Settings.EMPTY,
            MockTransportService.newMockTransport(Settings.EMPTY, Version.CURRENT, threadPool),
            Version.CURRENT,
            threadPool,
            null,
            Collections.emptySet(),
            interceptor,
            NoopTracer.INSTANCE
        );
    }

    // Records each ACQUIRE's response handler (the service's RemoteAcquire, passed through unwrapped) as it is sent.
    private TransportInterceptor captureAcquires() {
        return new TransportInterceptor() {
            @Override
            public AsyncSender interceptSender(AsyncSender sender) {
                return new AsyncSender() {
                    @Override
                    public <T extends TransportResponse> void sendRequest(
                        Transport.Connection connection,
                        String action,
                        TransportRequest request,
                        TransportRequestOptions options,
                        TransportResponseHandler<T> handler
                    ) {
                        if (ACQUIRE_ACTION_NAME.equals(action) && handler instanceof RemoteAcquire acquire) {
                            sentAcquire.set(acquire);
                        }
                        sender.sendRequest(connection, action, request, options, handler);
                    }
                };
            }
        };
    }

    // Counts down checkRepliesHandled (grantRepliesHandled) after the owner's CHECK_TASKS (GRANT) handler has applied a
    // reply or a failure.
    private TransportInterceptor countOwnerReplies() {
        return afterRepliesTo(
            Map.of(
                CHECK_TASKS_ACTION_NAME,
                () -> checkRepliesHandled.get().countDown(),
                GRANT_ACTION_NAME,
                () -> grantRepliesHandled.get().countDown()
            )
        );
    }

    // Counts down registerRepliesHandled after the coordinator's REGISTER_WAITER handler has applied a reply or a failure.
    private TransportInterceptor countCoordinatorReplies() {
        return afterRepliesTo(Map.of(REGISTER_WAITER_ACTION_NAME, () -> registerRepliesHandled.get().countDown()));
    }

    // Sends through outer, then inner, then the transport, so outer sees each handler exactly as the service passed it.
    private static TransportInterceptor chain(TransportInterceptor outer, TransportInterceptor inner) {
        return new TransportInterceptor() {
            @Override
            public AsyncSender interceptSender(AsyncSender sender) {
                return outer.interceptSender(inner.interceptSender(sender));
            }
        };
    }

    // Runs an action's callback after the sender has applied a reply or a failure to a request it sent for that action.
    private static TransportInterceptor afterRepliesTo(Map<String, Runnable> onHandledByAction) {
        return new TransportInterceptor() {
            @Override
            public AsyncSender interceptSender(AsyncSender sender) {
                return new AsyncSender() {
                    @Override
                    public <T extends TransportResponse> void sendRequest(
                        Transport.Connection connection,
                        String action,
                        TransportRequest request,
                        TransportRequestOptions options,
                        TransportResponseHandler<T> handler
                    ) {
                        final Runnable onHandled = onHandledByAction.get(action);
                        if (onHandled == null) {
                            sender.sendRequest(connection, action, request, options, handler);
                            return;
                        }
                        sender.sendRequest(connection, action, request, options, new TransportResponseHandler<T>() {
                            @Override
                            public T read(StreamInput in) throws IOException {
                                return handler.read(in);
                            }

                            @Override
                            public void handleResponse(T response) {
                                try {
                                    handler.handleResponse(response);
                                } finally {
                                    onHandled.run();
                                }
                            }

                            @Override
                            public void handleException(TransportException exp) {
                                try {
                                    handler.handleException(exp);
                                } finally {
                                    onHandled.run();
                                }
                            }

                            @Override
                            public void handleRejection(Exception exp) {
                                handler.handleRejection(exp);
                            }

                            @Override
                            public String executor() {
                                return handler.executor();
                            }
                        });
                    }
                };
            }
        };
    }

    // Finds a whole-group bucket key that every given service's ring maps to the remote owner, so acquireAsync takes the
    // transport path (and the owner does not refuse it as not_owner).
    private static String findKeyOwnedBy(DiscoveryNode owner, WorkloadGroupSharedThrottleService... services) {
        for (int i = 0; i < 10000; i++) {
            String candidate = groupBucketKey("bucket-" + i);
            if (isOwnedByAll(candidate, owner, services)) {
                return candidate;
            }
        }
        throw new AssertionError("could not find a bucket owned by the remote owner node");
    }

    // As findKeyOwnedBy, for a workload group whose whole-group bucket (see groupBucketKey) every service maps to owner.
    private static String findGroupOwnedBy(DiscoveryNode owner, WorkloadGroupSharedThrottleService... services) {
        for (int i = 0; i < 10000; i++) {
            String groupId = "queued-group-" + i;
            if (isOwnedByAll(groupBucketKey(groupId), owner, services)) {
                return groupId;
            }
        }
        throw new AssertionError("could not find a workload group whose bucket is owned by the remote owner node");
    }

    private static boolean isOwnedByAll(String bucketKey, DiscoveryNode owner, WorkloadGroupSharedThrottleService... services) {
        for (WorkloadGroupSharedThrottleService service : services) {
            DiscoveryNode candidateOwner = service.ring().ownerFor(bucketKey).orElse(null);
            if (candidateOwner == null || candidateOwner.getId().equals(owner.getId()) == false) {
                return false;
            }
        }
        return true;
    }

    @Override
    public void tearDown() throws Exception {
        coordinatorTransport.close();
        ownerTransport.close();
        ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
        super.tearDown();
    }

    // Like a real applier, the previous state holds the nodes the service's ring was built from, so nodesChanged() is
    // true exactly when the membership differs (including a change to an empty node set).
    private void deliverNodes(WorkloadGroupSharedThrottleService service, DiscoveryNodes nodes) {
        DiscoveryNodes.Builder previousNodes = DiscoveryNodes.builder();
        service.ring().eligibleNodeSet().forEach(previousNodes::add);
        deliverNodes(service, previousNodes.build(), nodes);
    }

    // A membership change that leaves the workload group metadata alone.
    private void deliverNodes(WorkloadGroupSharedThrottleService service, DiscoveryNodes previousNodes, DiscoveryNodes nodes) {
        service.clusterChanged(new ClusterChangedEvent("test", clusterState(nodes, Map.of()), clusterState(previousNodes, Map.of())));
    }

    /**
     * Neither handler may trip the in-flight breaker: one owner's heap pressure would otherwise fail every bucket it owns
     * closed, and a breaker-rejected RELEASE would hold its permit until the TTL.
     */
    public void testAcquireAndReleaseHandlersCannotTripCircuitBreaker() {
        for (String action : List.of(
            ACQUIRE_ACTION_NAME,
            RELEASE_ACTION_NAME,
            CHECK_TASKS_ACTION_NAME,
            GRANT_ACTION_NAME,
            REGISTER_WAITER_ACTION_NAME
        )) {
            RequestHandlerRegistry<? extends TransportRequest> handler = ownerTransport.getRequestHandler(action);
            assertNotNull("handler must be registered for " + action, handler);
            assertFalse(action + " must not trip the in-flight circuit breaker", handler.canTripCircuitBreaker());
        }
    }

    /**
     * Happy path across nodes: the coordinator asks the remote owner for a permit, the owner grants it over the wire,
     * and closing the returned {@link Releasable} sends the fire-and-forget RELEASE RPC that drains the owner's tracker.
     */
    public void testRemoteAcquireGrantedThenReleaseRoundTrips() throws Exception {
        CapturingListener listener = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, NO_SUCH_TASK, false, listener);
        listener.await();

        assertNull("granted acquire must not fail", listener.failure.get());
        assertTrue("listener must have been notified via onResponse", listener.responded.get());
        Releasable permit = listener.response.get();
        assertNotNull("remote owner granted a permit, so a non-null Releasable is expected", permit);
        assertOnSearchThread(listener);
        // The grant was recorded on the OWNER node's tracker (the acquire handler ran there before responding).
        assertEquals("owner tracker must hold exactly one in-flight permit", 1, ownerService.tracker().inFlight(remoteKey));

        // Closing the permit fires the RELEASE RPC (fire-and-forget), which the owner applies asynchronously.
        permit.close();
        assertBusy(() -> assertEquals("release RPC must drain the owner's in-flight count", 0, ownerService.tracker().inFlight(remoteKey)));
    }

    public void testShortRequestsNeverSendTaskChecks() throws Exception {
        AtomicInteger checks = countTaskChecks();
        Task task = registerSearchTask();
        Releasable permit = null;
        try {
            permit = acquireTrackedPermit(task);
            ownerClock.set(PERMIT_TTL_NANOS - 1);
            ownerService.tracker().sweepExpired();
            CapturingListener overflow = new CapturingListener();
            coordinatorService.acquireAsync(remoteKey, 1, task.getId(), false, overflow);
            overflow.await();
            assertTrue(isDenial(overflow.failure.get()));
            assertEquals("fresh permits require no liveness RPC", 0, checks.get());
            permit.close();
            assertBusy(() -> assertEquals(0, ownerService.tracker().inFlight(remoteKey)));
            ownerClock.set(PERMIT_TTL_NANOS);
            ownerService.tracker().sweepExpired();
            assertEquals("completed short searches also require no liveness RPC", 0, checks.get());
        } finally {
            if (permit != null) {
                permit.close();
            }
            coordinatorTransport.getTaskManager().unregister(task);
        }
    }

    public void testExpiredRemotePermitRenewsOnlyWhileItsTaskIsRegistered() throws Exception {
        AtomicInteger checks = countTaskChecks();
        Task task = registerSearchTask();
        Releasable permit = null;
        try {
            permit = acquireTrackedPermit(task);
            CountDownLatch applied = expectTaskChecks(1);
            ownerClock.set(PERMIT_TTL_NANOS);
            ownerService.tracker().sweepExpired();
            awaitChecks(applied);
            assertEquals(1, checks.get());
            assertEquals(1, ownerService.tracker().inFlight(remoteKey));
            CapturingListener overflow = new CapturingListener();
            coordinatorService.acquireAsync(remoteKey, 1, task.getId(), false, overflow);
            overflow.await();
            assertTrue("the active expired search still occupies its slot", isDenial(overflow.failure.get()));

            ownerClock.set(2 * PERMIT_TTL_NANOS - 1);
            ownerService.tracker().sweepExpired();
            assertEquals("renewal uses the original five-minute TTL", 1, checks.get());
            coordinatorTransport.getTaskManager().unregister(task);
            applied = expectTaskChecks(1);
            ownerClock.set(2 * PERMIT_TTL_NANOS);
            ownerService.tracker().sweepExpired();
            awaitChecks(applied);
            assertEquals(2, checks.get());
            assertEquals("a lost release is reclaimed once the task is absent", 0, ownerService.tracker().inFlight(remoteKey));
        } finally {
            if (permit != null) {
                permit.close();
            }
            if (coordinatorTransport.getTaskManager().getTask(task.getId()) != null) {
                coordinatorTransport.getTaskManager().unregister(task);
            }
        }
    }

    public void testExpiredPermitsAreBatchedAcrossBuckets() throws Exception {
        List<Integer> sizes = new CopyOnWriteArrayList<>();
        ownerTransport.addSendBehavior(coordinatorTransport, (connection, requestId, action, request, options) -> {
            if (CHECK_TASKS_ACTION_NAME.equals(action)) {
                sizes.add(((TaskCheckRequest) request).taskIds.length);
            }
            connection.sendRequest(requestId, action, request, options);
        });
        Task task = registerSearchTask();
        try {
            for (int i = 0; i < 3; i++) {
                assertTrue(
                    tryAcquire(ownerService.tracker(), "batch-" + i, 1, "permit-" + i, 100, coordinatorNode.getEphemeralId(), task.getId())
                );
            }
            CountDownLatch applied = expectTaskChecks(1);
            ownerClock.set(100);
            ownerService.tracker().sweepExpired();
            awaitChecks(applied);
            assertEquals(List.of(3), sizes);
            for (int i = 0; i < 3; i++) {
                assertEquals(1, ownerService.tracker().inFlight("batch-" + i));
                ownerService.tracker().release("batch-" + i, "permit-" + i);
            }
        } finally {
            coordinatorTransport.getTaskManager().unregister(task);
        }
    }

    public void testExpiredChecksSplitAtTheBatchLimit() throws Exception {
        List<Integer> sizes = new CopyOnWriteArrayList<>();
        ownerTransport.addSendBehavior(coordinatorTransport, (connection, requestId, action, request, options) -> {
            if (CHECK_TASKS_ACTION_NAME.equals(action)) {
                sizes.add(((TaskCheckRequest) request).taskIds.length);
            }
            connection.sendRequest(requestId, action, request, options);
        });
        Task task = registerSearchTask();
        int permits = MAX_TASKS_PER_CHECK + 1;
        try {
            for (int i = 0; i < permits; i++) {
                assertTrue(
                    tryAcquire(
                        ownerService.tracker(),
                        remoteKey,
                        permits,
                        "permit-" + i,
                        100,
                        coordinatorNode.getEphemeralId(),
                        task.getId()
                    )
                );
            }
            CountDownLatch applied = expectTaskChecks(2);
            ownerClock.set(100);
            ownerService.tracker().sweepExpired();
            awaitChecks(applied);
            assertEquals(List.of(1, MAX_TASKS_PER_CHECK), sizes.stream().sorted().toList());
            assertEquals(permits, ownerService.tracker().inFlight(remoteKey));
        } finally {
            ownerService.tracker().releaseAllFrom(Set.of(coordinatorNode.getEphemeralId()));
            coordinatorTransport.getTaskManager().unregister(task);
        }
    }

    public void testFailedCheckUsesShortTtlAndRecoveryRestoresFullTtl() throws Exception {
        AtomicBoolean failChecks = new AtomicBoolean(true);
        AtomicInteger checks = new AtomicInteger();
        ownerTransport.addSendBehavior(coordinatorTransport, (connection, requestId, action, request, options) -> {
            if (CHECK_TASKS_ACTION_NAME.equals(action)) {
                checks.incrementAndGet();
                if (failChecks.get()) {
                    throw new ConnectTransportException(connection.getNode(), "simulated task check failure");
                }
            }
            connection.sendRequest(requestId, action, request, options);
        });
        Task task = registerSearchTask();
        Releasable permit = null;
        try {
            permit = acquireTrackedPermit(task);
            CountDownLatch applied = expectTaskChecks(1);
            long expiry = PERMIT_TTL_NANOS;
            ownerClock.set(expiry);
            ownerService.tracker().sweepExpired();
            awaitChecks(applied);
            assertEquals(1, ownerService.tracker().inFlight(remoteKey));
            ownerClock.set(expiry + FAILED_CHECK_TTL.nanos() - 1);
            ownerService.tracker().sweepExpired();
            assertEquals("failed checks do not trigger continuous retries", 1, checks.get());
            failChecks.set(false);
            applied = expectTaskChecks(1);
            ownerClock.set(expiry + FAILED_CHECK_TTL.nanos());
            ownerService.tracker().sweepExpired();
            awaitChecks(applied);
            assertEquals("retry occurs after thirty seconds, not another five minutes", 2, checks.get());
            ownerClock.addAndGet(FAILED_CHECK_TTL.nanos());
            ownerService.tracker().sweepExpired();
            assertEquals("an active reply restores the full five-minute TTL", 2, checks.get());
        } finally {
            if (permit != null) {
                permit.close();
            }
            coordinatorTransport.getTaskManager().unregister(task);
        }
    }

    public void testUnreachableCoordinatorGetsShortExtension() throws Exception {
        Task task = registerSearchTask();
        Releasable permit = null;
        try {
            permit = acquireTrackedPermit(task);
            ownerTransport.disconnectFromNode(coordinatorNode);
            long scansBefore = ownerService.tracker().pruneScanCount();
            ownerClock.set(PERMIT_TTL_NANOS);
            ownerService.tracker().sweepExpired();
            assertTrue("the sweep must collect the expired permit", ownerService.tracker().pruneScanCount() > scansBefore);
            // A disconnected coordinator gets no RPC; the drain extends the permit directly, clearing its pending mark.
            assertBusy(() -> assertEquals("task checks were not applied", 0, ownerService.tracker().pendingChecks()));
            assertEquals(1, ownerService.tracker().inFlight(remoteKey));
            ownerTransport.connectToNode(coordinatorNode);
            CountDownLatch applied = expectTaskChecks(1);
            ownerClock.addAndGet(FAILED_CHECK_TTL.nanos());
            ownerService.tracker().sweepExpired();
            awaitChecks(applied);
            assertEquals(1, ownerService.tracker().inFlight(remoteKey));
        } finally {
            if (permit != null) {
                permit.close();
            }
            coordinatorTransport.getTaskManager().unregister(task);
        }
    }

    public void testLateTaskCheckCannotRestoreReleasedPermit() throws Exception {
        CountDownLatch received = new CountDownLatch(1);
        AtomicReference<CheckedRunnable<Exception>> heldCheck = new AtomicReference<>();
        coordinatorTransport.addRequestHandlingBehavior(CHECK_TASKS_ACTION_NAME, (handler, request, channel, transportTask) -> {
            heldCheck.set(() -> handler.messageReceived(request, channel, transportTask));
            received.countDown();
        });
        Task task = registerSearchTask();
        Releasable permit = null;
        try {
            permit = acquireTrackedPermit(task);
            CountDownLatch applied = expectTaskChecks(1);
            ownerClock.set(PERMIT_TTL_NANOS);
            ownerService.tracker().sweepExpired();
            assertTrue(received.await(10, TimeUnit.SECONDS));
            permit.close();
            assertBusy(() -> assertEquals(0, ownerService.tracker().inFlight(remoteKey)));
            heldCheck.getAndSet(null).run();
            awaitChecks(applied);
            assertEquals("a delayed active reply must never recreate a released permit", 0, ownerService.tracker().inFlight(remoteKey));
        } finally {
            CheckedRunnable<Exception> pending = heldCheck.getAndSet(null);
            if (pending != null) {
                pending.run();
            }
            coordinatorTransport.clearAllRules();
            if (permit != null) {
                permit.close();
            }
            coordinatorTransport.getTaskManager().unregister(task);
        }
    }

    public void testFormerOwnerCanVerifyItsRetainedPermits() throws Exception {
        DiscoveryNode third = new DiscoveryNode(
            "third",
            "third",
            buildNewFakeTransportAddress(),
            Map.of(),
            Set.of(DiscoveryNodeRole.DATA_ROLE),
            Version.CURRENT
        );
        DiscoveryNodes before = DiscoveryNodes.builder().add(ownerNode).add(coordinatorNode).localNodeId(ownerNode.getId()).build();
        DiscoveryNodes after = DiscoveryNodes.builder()
            .add(ownerNode)
            .add(coordinatorNode)
            .add(third)
            .localNodeId(ownerNode.getId())
            .build();
        ThrottleOwnerSelector nextRing = ThrottleOwnerSelector.fromDiscoveryNodes(after);
        String moved = null;
        for (int i = 0; i < 10000; i++) {
            String candidate = "moving-" + i;
            if (ownerService.ring().ownerFor(candidate).orElseThrow().equals(ownerNode)
                && nextRing.ownerFor(candidate).orElseThrow().equals(ownerNode) == false) {
                moved = candidate;
                break;
            }
        }
        assertNotNull(moved);
        Task task = registerSearchTask();
        Releasable permit = null;
        try {
            CapturingListener listener = new CapturingListener();
            coordinatorService.acquireAsync(moved, 1, task.getId(), false, listener);
            listener.await();
            permit = listener.response.get();
            assertNotNull(permit);
            deliverNodes(ownerService, before, after);
            CountDownLatch applied = expectTaskChecks(1);
            ownerClock.set(PERMIT_TTL_NANOS);
            ownerService.tracker().sweepExpired();
            awaitChecks(applied);
            assertEquals(1, ownerService.tracker().inFlight(moved));
        } finally {
            if (permit != null) {
                permit.close();
            }
            coordinatorTransport.getTaskManager().unregister(task);
        }
    }

    private Task registerSearchTask() {
        return coordinatorTransport.getTaskManager().register("transport", "indices:data/read/search", new SearchRequest("test"));
    }

    private Releasable acquireTrackedPermit(Task task) throws Exception {
        CapturingListener listener = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, task.getId(), false, listener);
        listener.await();
        assertNull(listener.failure.get());
        assertNotNull(listener.response.get());
        return listener.response.get();
    }

    private AtomicInteger countTaskChecks() {
        AtomicInteger checks = new AtomicInteger();
        ownerTransport.addSendBehavior(coordinatorTransport, (connection, requestId, action, request, options) -> {
            if (CHECK_TASKS_ACTION_NAME.equals(action)) {
                checks.incrementAndGet();
            }
            connection.sendRequest(requestId, action, request, options);
        });
        return checks;
    }

    // Expects count CHECK_TASKS round trips (reply or failure) to be applied by the owner.
    private CountDownLatch expectTaskChecks(int count) {
        CountDownLatch applied = new CountDownLatch(count);
        checkRepliesHandled.set(applied);
        return applied;
    }

    private static void awaitChecks(CountDownLatch applied) throws InterruptedException {
        assertTrue("task checks were not applied", applied.await(10, TimeUnit.SECONDS));
    }

    // Expects count GRANT round trips (reply or failure) to be applied by the owner.
    private CountDownLatch expectGrantReplies(int count) {
        CountDownLatch applied = new CountDownLatch(count);
        grantRepliesHandled.set(applied);
        return applied;
    }

    private static void awaitGrantReplies(CountDownLatch applied) throws InterruptedException {
        assertTrue("grant replies were not applied", applied.await(10, TimeUnit.SECONDS));
    }

    // Expects count REGISTER_WAITER round trips (reply or failure) to be applied by the setUp coordinator.
    private CountDownLatch expectRegisterReplies(int count) {
        CountDownLatch applied = new CountDownLatch(count);
        registerRepliesHandled.set(applied);
        return applied;
    }

    private static void awaitRegisterReplies(CountDownLatch applied) throws InterruptedException {
        assertTrue("waiter registration replies were not applied", applied.await(10, TimeUnit.SECONDS));
    }

    /**
     * A coordinator that leaves the cluster never releases what it holds; the owner purges its permits on the node
     * removal instead of pinning the slots until the TTL.
     */
    public void testOwnerPurgesPermitsOfDepartedCoordinator() throws Exception {
        CapturingListener listener = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, NO_SUCH_TASK, false, listener);
        listener.await();
        assertNotNull("the remote grant must be delivered, failure: " + listener.failure.get(), listener.response.get());
        assertEquals(1, ownerService.tracker().inFlight(remoteKey));

        DiscoveryNodes both = DiscoveryNodes.builder()
            .add(coordinatorTransport.getLocalDiscoNode())
            .add(ownerNode)
            .localNodeId(ownerNode.getId())
            .build();
        deliverNodes(ownerService, both, DiscoveryNodes.builder().add(ownerNode).localNodeId(ownerNode.getId()).build());
        assertEquals("the departed coordinator's permit must be purged", 0, ownerService.tracker().inFlight(remoteKey));
    }

    /**
     * An owner at its shared limit denies over the wire, and a caller that rejects on denial gets the denial inline on the
     * response thread (see {@code acquireAsync}).
     */
    public void testRemoteAcquireDeniedReturns429() throws Exception {
        // Pre-fill the owner's tracker to the limit directly so the next acquire is denied at the source.
        assertTrue(tryAcquire(ownerService.tracker(), remoteKey, 1, "pre", PERMIT_TTL_NANOS, "filler-coordinator"));
        assertEquals(1, ownerService.tracker().inFlight(remoteKey));

        CapturingListener listener = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, NO_SUCH_TASK, false, listener);
        listener.await();

        assertFalse("denied acquire must not invoke onResponse", listener.responded.get());
        assertTrue("must be the shared-limit denial marker", isDenial(listener.failure.get()));
        assertNotOnSearchThread(listener);
        assertTrue(
            "denial must be an OpenSearchRejectedExecutionException (429), was: " + listener.failure.get(),
            listener.failure.get() instanceof OpenSearchRejectedExecutionException
        );
    }

    /** A caller that proceeds on denial (MONITOR) continues the search from the callback, so it gets it on the search pool. */
    public void testRemoteDenialForCallerThatProceedsIsDeliveredOnSearch() throws Exception {
        assertTrue(tryAcquire(ownerService.tracker(), remoteKey, 1, "pre", PERMIT_TTL_NANOS, "filler-coordinator"));

        CapturingListener listener = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, NO_SUCH_TASK, true, listener);
        listener.await();

        assertTrue("must be the shared-limit denial marker", isDenial(listener.failure.get()));
        assertOnSearchThread(listener);
    }

    /**
     * Mid-rebalance the coordinator's ring can still name a node that no longer owns the bucket. That node refuses with
     * not_owner, and the coordinator must treat it as the shared tier being unavailable (fail closed), not as a denial.
     */
    public void testNotOwnerReplyIsUnavailable() throws Exception {
        // The owner node's own ring now says the coordinator owns every bucket, so it is a former owner for remoteKey.
        deliverNodes(
            ownerService,
            DiscoveryNodes.builder().add(coordinatorTransport.getLocalDiscoNode()).localNodeId(ownerNode.getId()).build()
        );

        CapturingListener listener = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, NO_SUCH_TASK, false, listener);
        listener.await();

        assertFalse("a not_owner reply must not admit", listener.responded.get());
        assertTrue(
            "a not_owner reply must report the shared tier unavailable, was: " + listener.failure.get(),
            isUnavailable(listener.failure.get())
        );
        assertEquals("the former owner must not have recorded a permit", 0, ownerService.tracker().inFlight(remoteKey));
        assertNotOnSearchThread(listener);
    }

    /**
     * An acquire that fails at send time fails closed through {@code handleException} (the owner stays connected, so the
     * {@code nodeConnected} pre-check passes) and sends no release.
     */
    public void testUnavailableWhenOwnerTransportFails() throws Exception {
        assertTrue(
            "precondition: owner must be connected so we exercise the send path, not the pre-check",
            coordinatorTransport.nodeConnected(ownerNode)
        );
        AtomicInteger releasesSent = new AtomicInteger();
        coordinatorTransport.addSendBehavior(ownerTransport, (connection, requestId, action, request, options) -> {
            if (ACQUIRE_ACTION_NAME.equals(action)) {
                // Simulate the send blowing up; TransportService routes this to the handler's handleException.
                throw new ConnectTransportException(connection.getNode(), "simulated acquire send failure");
            }
            if (RELEASE_ACTION_NAME.equals(action)) {
                releasesSent.incrementAndGet();
            }
            connection.sendRequest(requestId, action, request, options);
        });

        CapturingListener listener = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, NO_SUCH_TASK, false, listener);
        listener.await();

        assertFalse("a transport error must not admit the request", listener.responded.get());
        assertTrue(
            "a transport error must report the shared tier unavailable, was: " + listener.failure.get(),
            isUnavailable(listener.failure.get())
        );
        assertEquals("listener must be notified exactly once", 1, listener.invocations.get());
        // handleException sends any release before it notifies the listener, so this is already final.
        assertEquals("a failure that never reached the owner must not send a release", 0, releasesSent.get());
        assertEquals(0, ownerService.tracker().inFlight(remoteKey));
    }

    /**
     * The owner records the grant but answers with an error, so the coordinator gets a {@code RemoteTransportException}.
     * The owner provably processed the acquire, so the coordinator reports the shared tier unavailable once and releases
     * the permit (ordered after the grant) instead of leaving it to the TTL.
     */
    public void testRemoteErrorAfterOwnerGrantedReleasesThePermit() throws Exception {
        AtomicReference<TransportResponse> recordedReply = new AtomicReference<>();
        ownerTransport.addRequestHandlingBehavior(ACQUIRE_ACTION_NAME, (handler, request, channel, task) -> {
            handler.messageReceived(
                request,
                new TestTransportChannel(ActionListener.wrap(recordedReply::set, e -> fail("the owner handler must not fail: " + e))),
                task
            );
            channel.sendResponse(new IllegalStateException("simulated failure after the grant was recorded"));
        });

        CapturingListener listener = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, NO_SUCH_TASK, false, listener);
        listener.await();

        assertTrue("the owner must have granted (and recorded) the acquire", ((AcquirePermitResponse) recordedReply.get()).granted);
        assertFalse("a remote error must not admit the request", listener.responded.get());
        assertTrue(
            "a remote error must report the shared tier unavailable, was: " + listener.failure.get(),
            isUnavailable(listener.failure.get())
        );
        assertBusy(() -> assertEquals("the recorded grant must be released", 0, ownerService.tracker().inFlight(remoteKey)));
        assertEquals("listener must be notified exactly once", 1, listener.invocations.get());
    }

    /** A queueing acquire whose send fails reports the shared tier unavailable, not a denial, and registers no waiter. */
    public void testQueueingAcquireTransportFailureIsUnavailable() throws Exception {
        ownerSees(coordinatorNode);
        coordinatorTransport.addSendBehavior(ownerTransport, (connection, requestId, action, request, options) -> {
            if (ACQUIRE_ACTION_NAME.equals(action)) {
                throw new ConnectTransportException(connection.getNode(), "simulated acquire send failure");
            }
            connection.sendRequest(requestId, action, request, options);
        });

        CapturingListener listener = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, NO_SUCH_TASK, false, true, listener);
        listener.await();

        assertTrue(isUnavailable(listener.failure.get()));
        assertEquals(0, ownerService.waiterCount(remoteKey));
    }

    /**
     * An acquire the owner never answers must fail closed once the acquire timeout elapses: an unavailable
     * {@code onFailure}, exactly once. The coordinator's timer decides the outcome, so no RELEASE is sent at the timeout:
     * the acquire may still be in flight, and a release could overtake it.
     */
    public void testUnavailableWhenAcquireTimesOut() throws Exception {
        withShortTimeoutCoordinator((transport, service, key) -> {
            AtomicBoolean acquireSwallowed = new AtomicBoolean();
            AtomicInteger releasesSent = new AtomicInteger();
            transport.addSendBehavior(ownerTransport, (connection, requestId, action, request, options) -> {
                if (ACQUIRE_ACTION_NAME.equals(action)) {
                    acquireSwallowed.set(true); // never delivered, never answered
                    return;
                }
                if (RELEASE_ACTION_NAME.equals(action)) {
                    releasesSent.incrementAndGet();
                }
                connection.sendRequest(requestId, action, request, options);
            });

            CapturingListener listener = new CapturingListener();
            service.acquireAsync(key, 1, NO_SUCH_TASK, false, listener);
            listener.await();

            assertTrue("the ACQUIRE must have been sent (and swallowed)", acquireSwallowed.get());
            assertFalse("a timeout must not admit the request", listener.responded.get());
            assertTrue(
                "a timeout must report the shared tier unavailable, was: " + listener.failure.get(),
                isUnavailable(listener.failure.get())
            );
            assertFalse(
                "listener must be notified exactly once",
                waitUntil(() -> listener.invocations.get() > 1, 500, TimeUnit.MILLISECONDS)
            );
            assertEquals("a timeout must not send a release", 0, releasesSent.get());
            assertEquals("the owner never saw the acquire, so it holds nothing", 0, ownerService.tracker().inFlight(key));
        });
    }

    /**
     * The acquire reaches the owner only after the coordinator's timer reported it unavailable (a stalled owner). No
     * release may be sent at the timeout, since it would arrive first and strand the later grant; the late grant reply
     * triggers the release instead.
     */
    public void testLateGrantAfterTimeoutIsReleasedAfterTheGrant() throws Exception {
        withShortTimeoutCoordinator((transport, service, key) -> {
            // Hold the whole owner-side handling (acquire + reply) until the coordinator has given up on it.
            CountDownLatch acquireArrived = new CountDownLatch(1);
            AtomicReference<CheckedRunnable<Exception>> heldAcquire = new AtomicReference<>();
            AtomicBoolean acquireProcessed = new AtomicBoolean();
            AtomicInteger releasesBeforeAcquire = new AtomicInteger();
            ownerTransport.addRequestHandlingBehavior(ACQUIRE_ACTION_NAME, (handler, request, channel, task) -> {
                heldAcquire.set(() -> {
                    handler.messageReceived(request, channel, task);
                    acquireProcessed.set(true);
                });
                acquireArrived.countDown();
            });
            ownerTransport.addRequestHandlingBehavior(RELEASE_ACTION_NAME, (handler, request, channel, task) -> {
                if (acquireProcessed.get() == false) {
                    releasesBeforeAcquire.incrementAndGet();
                }
                handler.messageReceived(request, channel, task);
            });

            CapturingListener listener = new CapturingListener();
            service.acquireAsync(key, 1, NO_SUCH_TASK, false, listener);
            listener.await();
            assertTrue(
                "the timer must report the shared tier unavailable, was: " + listener.failure.get(),
                isUnavailable(listener.failure.get())
            );
            assertTrue("the acquire must have reached the owner", acquireArrived.await(10, TimeUnit.SECONDS));
            // The handler stays registered for the late reply, but must no longer pin the answered request's listener.
            RemoteAcquire acquire = sentAcquire.get();
            assertNotNull("the ACQUIRE handler must reach the interceptor unwrapped", acquire);
            assertFalse("a decided acquire must drop the caller's listener", acquire.holdsListener());
            assertFalse(
                "no release may reach the owner ahead of the acquire it would reclaim",
                waitUntil(() -> releasesBeforeAcquire.get() > 0, 500, TimeUnit.MILLISECONDS)
            );

            // The owner now grants, and its reply reaches the coordinator after the timeout.
            heldAcquire.get().run();
            assertTrue(acquireProcessed.get());
            assertBusy(() -> assertEquals("the late grant must be released", 0, ownerService.tracker().inFlight(key)));
            assertEquals("listener must be notified exactly once", 1, listener.invocations.get());
            assertFalse(listener.responded.get());
        });
    }

    /**
     * A reply that beats the timer decides the outcome: a normal grant, the timer is cancelled, and the timer firing
     * anyway afterwards must neither notify again nor release the permit the caller now holds.
     */
    public void testReplyBeforeTimeoutIsDeliveredOnce() throws Exception {
        CapturingListener listener = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, NO_SUCH_TASK, false, listener);
        listener.await();
        assertNotNull("a prompt grant must be delivered, failure: " + listener.failure.get(), listener.response.get());

        RemoteAcquire acquire = sentAcquire.get();
        assertNotNull("the ACQUIRE handler must reach the interceptor unwrapped", acquire);
        assertTrue("the reply must cancel the acquire timer", acquire.timer().isCancelled());
        assertFalse("a decided acquire must drop the caller's listener", acquire.holdsListener());
        // Simulate the timer having already fired when the reply decided: it must be a no-op.
        acquire.onTimeout();
        assertEquals("a grant must not be followed by a second notification", 1, listener.invocations.get());
        assertEquals("the delivered permit still holds its slot", 1, ownerService.tracker().inFlight(remoteKey));
        listener.response.get().close();
        assertBusy(() -> assertEquals(0, ownerService.tracker().inFlight(remoteKey)));
    }

    private interface ShortTimeoutBody {
        void run(MockTransportService transport, WorkloadGroupSharedThrottleService service, String key) throws Exception;
    }

    // Runs body against a dedicated coordinator with a short acquire timeout; key is owned by the remote owner node.
    private void withShortTimeoutCoordinator(ShortTimeoutBody body) throws Exception {
        final TimeValue acquireTimeout = TimeValue.timeValueMillis(50);
        try (MockTransportService transport = newTransport(captureAcquires())) {
            transport.start();
            transport.acceptIncomingRequests();
            transport.connectToNode(ownerNode);
            DiscoveryNode node = transport.getLocalDiscoNode();
            ClusterService clusterService = mock(ClusterService.class);
            when(clusterService.localNode()).thenReturn(node);
            WorkloadGroupSharedThrottleService service = newService(clusterService, transport, acquireTimeout);
            DiscoveryNodes nodes = DiscoveryNodes.builder().add(node).add(ownerNode).localNodeId(node.getId()).build();
            deliverNodes(service, nodes);
            // The owner must know this coordinator too, both to agree on the ring and so its removal can be observed.
            deliverNodes(ownerService, nodes);
            String key = findKeyOwnedBy(ownerNode, service, ownerService);
            body.run(transport, service, key);
        }
    }

    /**
     * If the search pool rejects the hand-off of a granted acquire, the coordinator must release the shared permit it was
     * just granted and surface the pool's own rejection (a 429), never the shared-limit denial marker.
     */
    public void testSearchPoolRejectionReleasesGrantedPermit() throws Exception {
        withSaturatedSearchPool((service, key) -> {
            CapturingListener listener = new CapturingListener();
            service.acquireAsync(key, 1, NO_SUCH_TASK, false, listener);
            listener.await();

            assertFalse("a rejected hand-off must not admit the request", listener.responded.get());
            assertTrue(
                "the pool's rejection must surface, was: " + listener.failure.get(),
                listener.failure.get() instanceof OpenSearchRejectedExecutionException
            );
            assertFalse("a pool rejection is not a shared-limit denial", isDenial(listener.failure.get()));
            assertBusy(() -> assertEquals("the granted permit must be released", 0, ownerService.tracker().inFlight(key)));
        });
    }

    /**
     * A caller that proceeds on every outcome (MONITOR) must never be rejected by the shared tier: when the pool rejects
     * the hand-off of a grant, the grant is delivered inline instead.
     */
    public void testSearchPoolRejectionDeliversGrantInlineForCallerThatProceeds() throws Exception {
        withSaturatedSearchPool((service, key) -> {
            CapturingListener listener = new CapturingListener();
            service.acquireAsync(key, 1, NO_SUCH_TASK, true, listener);
            listener.await();

            assertNull("the grant must not be turned into a failure, was: " + listener.failure.get(), listener.failure.get());
            assertNotNull("the granted permit must be delivered", listener.response.get());
            assertEquals("the delivered permit still holds its slot", 1, ownerService.tracker().inFlight(key));
            listener.response.get().close();
            assertBusy(() -> assertEquals(0, ownerService.tracker().inFlight(key)));
        });
    }

    /** With the search pool saturated, a denial for a caller that proceeds (MONITOR) is delivered inline, not lost to the pool. */
    public void testSearchPoolRejectionDeliversDenialInlineForCallerThatProceeds() throws Exception {
        withSaturatedSearchPool((service, key) -> {
            assertTrue(tryAcquire(ownerService.tracker(), key, 1, "pre", PERMIT_TTL_NANOS, "filler-coordinator"));
            CapturingListener listener = new CapturingListener();
            service.acquireAsync(key, 1, NO_SUCH_TASK, true, listener);
            listener.await();

            assertTrue("the denial must survive the pool rejection, was: " + listener.failure.get(), isDenial(listener.failure.get()));
            assertNotOnSearchThread(listener);
        });
    }

    /** With the search pool saturated, a denial for a caller that rejects on denial is still the denial marker. */
    public void testSaturatedSearchPoolDoesNotMaskDenial() throws Exception {
        withSaturatedSearchPool((service, key) -> {
            assertTrue(tryAcquire(ownerService.tracker(), key, 1, "pre", PERMIT_TTL_NANOS, "filler-coordinator"));
            CapturingListener listener = new CapturingListener();
            service.acquireAsync(key, 1, NO_SUCH_TASK, false, listener);
            listener.await();

            assertTrue("a denial must not become a pool rejection, was: " + listener.failure.get(), isDenial(listener.failure.get()));
        });
    }

    private interface CoordinatorBody {
        void run(WorkloadGroupSharedThrottleService service, String key) throws Exception;
    }

    // Runs body against a fresh coordinator whose search pool has its only thread and only queue slot occupied, so any
    // hand-off to it is rejected. key is owned by the remote owner node.
    private void withSaturatedSearchPool(CoordinatorBody body) throws Exception {
        Settings oneSlotSearchPool = Settings.builder().put("thread_pool.search.size", 1).put("thread_pool.search.queue_size", 1).build();
        ThreadPool saturatedPool = new TestThreadPool("saturated-search", oneSlotSearchPool);
        CountDownLatch unblock = new CountDownLatch(1);
        try (
            MockTransportService transport = MockTransportService.createNewService(
                Settings.EMPTY,
                Version.CURRENT,
                threadPool,
                NoopTracer.INSTANCE
            )
        ) {
            transport.start();
            transport.acceptIncomingRequests();
            transport.connectToNode(ownerNode);
            DiscoveryNode node = transport.getLocalDiscoNode();
            ClusterService clusterService = mock(ClusterService.class);
            when(clusterService.localNode()).thenReturn(node);
            WorkloadGroupSharedThrottleService service = new WorkloadGroupSharedThrottleService(
                clusterService,
                saturatedPool,
                transport,
                GENEROUS_ACQUIRE_TIMEOUT
            );
            wireQueue(service, (bucketKey, permit) -> NOT_ADMITTED);
            deliverNodes(service, DiscoveryNodes.builder().add(node).add(ownerNode).localNodeId(node.getId()).build());
            String key = findKeyOwnedBy(ownerNode, service, ownerService);

            // Occupy the only search thread, then the only queue slot, so the next hand-off is rejected.
            CountDownLatch running = new CountDownLatch(1);
            saturatedPool.executor(ThreadPool.Names.SEARCH).execute(() -> {
                running.countDown();
                try {
                    unblock.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(running.await(10, TimeUnit.SECONDS));
            saturatedPool.executor(ThreadPool.Names.SEARCH).execute(() -> {});

            body.run(service, key);
        } finally {
            unblock.countDown();
            ThreadPool.terminate(saturatedPool, 10, TimeUnit.SECONDS);
        }
    }

    private static final String TEST_HEADER = "x-wlm-test-header";
    private static final String TEST_TRANSIENT = "x-wlm-test-transient";

    /**
     * A remote grant resumes the search on the coordinator's SEARCH pool, not on the thread that called acquireAsync. The
     * caller's ThreadContext (request headers and transients, e.g. the security user) must be restored for that
     * continuation, not the network thread's.
     */
    public void testRemoteGrantResumesOnSearchWithCallersThreadContext() throws Exception {
        ContextCapturingListener listener = acquireWithCallerContext(coordinatorService, remoteKey, false);
        assertNotNull("remote owner granted a permit", listener.response.get());
        assertOnSearchThread(listener);
        listener.assertSawCallerContext();
        listener.response.get().close();
    }

    /** A MONITOR denial also continues the search, on the SEARCH pool, with the caller's context. */
    public void testRemoteDenialForCallerThatProceedsKeepsCallersThreadContext() throws Exception {
        fillOwner(remoteKey);
        ContextCapturingListener listener = acquireWithCallerContext(coordinatorService, remoteKey, true);
        assertTrue(isDenial(listener.failure.get()));
        assertOnSearchThread(listener);
        listener.assertSawCallerContext();
    }

    /** An ENFORCED denial is delivered inline on the response (network) thread, still with the caller's context. */
    public void testInlineDenialKeepsCallersThreadContext() throws Exception {
        fillOwner(remoteKey);
        ContextCapturingListener listener = acquireWithCallerContext(coordinatorService, remoteKey, false);
        assertTrue(isDenial(listener.failure.get()));
        assertNotOnSearchThread(listener);
        listener.assertSawCallerContext();
    }

    /** A timed-out acquire is reported from the GENERIC timer thread, still with the caller's context. */
    public void testTimeoutKeepsCallersThreadContext() throws Exception {
        withShortTimeoutCoordinator((transport, service, key) -> {
            transport.addSendBehavior(ownerTransport, (connection, requestId, action, request, options) -> {
                if (ACQUIRE_ACTION_NAME.equals(action) == false) {
                    connection.sendRequest(requestId, action, request, options);
                } // the ACQUIRE is swallowed so the timer decides
            });
            ContextCapturingListener listener = acquireWithCallerContext(service, key, false);
            assertTrue(isUnavailable(listener.failure.get()));
            listener.assertSawCallerContext();
        });
    }

    private void fillOwner(String key) {
        assertTrue(tryAcquire(ownerService.tracker(), key, 1, "pre", PERMIT_TTL_NANOS, "filler-coordinator"));
    }

    // Calls acquireAsync under a caller context carrying a header and a transient, then restores the test thread's own
    // context before waiting, so anything the listener sees must have come from the captured caller context.
    private ContextCapturingListener acquireWithCallerContext(WorkloadGroupSharedThrottleService service, String key, boolean proceeds)
        throws InterruptedException {
        ContextCapturingListener listener = new ContextCapturingListener(threadPool.getThreadContext());
        try (ThreadContext.StoredContext ignored = threadPool.getThreadContext().stashContext()) {
            threadPool.getThreadContext().putHeader(TEST_HEADER, "caller");
            threadPool.getThreadContext().putTransient(TEST_TRANSIENT, "caller-transient");
            service.acquireAsync(key, 1, NO_SUCH_TASK, proceeds, listener);
        }
        assertNull("the caller context must not leak into the test thread", threadPool.getThreadContext().getHeader(TEST_HEADER));
        listener.await();
        return listener;
    }

    /** Records the header and transient visible in the ThreadContext when the outcome is delivered. */
    private static final class ContextCapturingListener extends CapturingListener {
        private final ThreadContext threadContext;
        final AtomicReference<String> header = new AtomicReference<>();
        final AtomicReference<Object> transientValue = new AtomicReference<>();

        ContextCapturingListener(ThreadContext threadContext) {
            this.threadContext = threadContext;
        }

        @Override
        public void onResponse(Releasable releasable) {
            capture();
            super.onResponse(releasable);
        }

        @Override
        public void onFailure(Exception e) {
            capture();
            super.onFailure(e);
        }

        private void capture() {
            header.set(threadContext.getHeader(TEST_HEADER));
            transientValue.set(threadContext.getTransient(TEST_TRANSIENT));
        }

        void assertSawCallerContext() {
            assertEquals("caller header must survive the hop to [" + thread.get() + "]", "caller", header.get());
            assertEquals("caller transient must survive the hop to [" + thread.get() + "]", "caller-transient", transientValue.get());
        }
    }

    /**
     * A queueing acquire that the owner denies without registering this coordinator, here because the owner has not
     * applied the coordinator's join, is reported as a plain denial. Like any refusal of a caller that does not proceed on
     * it, the denial is delivered inline, never on the search pool.
     */
    public void testDenialTheOwnerCouldNotRegisterIsAPlainDenialDeliveredInline() throws Exception {
        fillOwnerToLimit();
        ownerSees(); // the owner cannot address this coordinator, so the denial is unregistered

        CapturingListener listener = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, NO_SUCH_TASK, false, true, listener);
        listener.await();

        assertTrue("must be the denial marker, was: " + listener.failure.get(), wasDenied(listener));
        assertNotOnSearchThread(listener);
        assertEquals(0, ownerService.waiterCount(remoteKey));
    }

    public void testOnlyOneOfferedGrantAwaitsResponsePerCoordinatorBucket() throws Exception {
        ownerSeesWithGroup(coordinatorNode);
        ownerTransport.connectToNode(coordinatorNode);
        fillOwnerToLimit();

        denyAndRegister();
        assertEquals(1, ownerService.waiterCount(remoteKey));

        AtomicInteger grantSends = new AtomicInteger();
        AtomicReference<TimeValue> grantTimeout = new AtomicReference<>();
        ownerTransport.addSendBehavior(coordinatorTransport, (connection, requestId, action, request, options) -> {
            if (GRANT_ACTION_NAME.equals(action)) {
                grantSends.incrementAndGet();
                grantTimeout.set(options.timeout());
                return; // keep the first GRANT unacknowledged
            }
            connection.sendRequest(requestId, action, request, options);
        });

        final DiscoveryNodes nodes = ownerClusterService.state().nodes();
        final ClusterState previousState = stateWithGroup(nodes, 1);
        final ClusterState currentState = stateWithGroup(nodes, 4);
        when(ownerClusterService.state()).thenReturn(currentState);
        ownerService.clusterChanged(new ClusterChangedEvent("shared limit increased", currentState, previousState));

        assertBusy(() -> {
            assertEquals("the bulk event must stop after one unacknowledged GRANT to this coordinator", 1, grantSends.get());
            assertEquals(GRANT_TIMEOUT, grantTimeout.get());
            assertEquals(1, ownerService.pendingGrantCount(remoteKey));
            assertEquals("the original holder plus one reserved GRANT", 2, ownerService.tracker().inFlight(remoteKey));
        });

        // A fresh denial can idempotently register the same coordinator while its GRANT is pending. With no slot free under
        // the denied acquire's limit, it brings no second GRANT before the first response resolves.
        AcquirePermitResponse reRegistration = ownerService.handleAcquire(queueingAcquire("re-register-while-pending", 2));
        assertFalse(reRegistration.granted);
        assertTrue(reRegistration.registered);

        releaseHolder();
        assertEquals("another freed slot must skip the coordinator while its first GRANT is pending", 1, grantSends.get());
        assertEquals(1, ownerService.pendingGrantCount(remoteKey));
        assertEquals("only the unacknowledged GRANT remains reserved", 1, ownerService.tracker().inFlight(remoteKey));

        // Closing the connection fails the unacknowledged send at once. The coordinator registered again while that GRANT
        // was pending, so the failure keeps it as a waiter, and the offer of the reclaimed slot then drops it, since it is
        // not connected.
        ownerTransport.disconnectFromNode(coordinatorNode);
        assertBusy(() -> {
            assertEquals(0, ownerService.pendingGrantCount(remoteKey));
            assertEquals("the offer of the reclaimed slot drops the disconnected waiter", 0, ownerService.waiterCount(remoteKey));
            assertEquals("the unacknowledged reservation must be reclaimed", 0, ownerService.tracker().inFlight(remoteKey));
            assertEquals("no GRANT is sent to the disconnected waiter", 1, grantSends.get());
        });
    }

    /**
     * Offers skip a waiter whose grant is in flight, so the owner holds the free slot for that waiter's next grant. Another
     * coordinator's non-queueing acquire is denied instead of taking the free slot, but the waiter's own next acquire
     * brings it one more grant. Such a grant that admits nothing only returns its reservation.
     */
    public void testFreeSlotGoesToTheWaiterWhoseGrantIsInFlight() throws Exception {
        ownerSeesWithGroup(coordinatorNode);
        ownerTransport.connectToNode(coordinatorNode);
        fillOwnerToLimit();
        denyAndRegister();
        AtomicInteger grantSends = new AtomicInteger();
        ownerTransport.addSendBehavior(coordinatorTransport, (connection, requestId, action, request, options) -> {
            if (GRANT_ACTION_NAME.equals(action) && grantSends.incrementAndGet() == 1) {
                return; // keep the first GRANT unacknowledged
            }
            connection.sendRequest(requestId, action, request, options);
        });
        AtomicReference<Releasable> admitted = new AtomicReference<>();
        wireQueue(coordinatorService, (bucketKey, permit) -> admitted.compareAndSet(null, permit) ? ADMITTED : NOT_ADMITTED);
        releaseHolder();
        assertEquals("the freed slot went to the waiter's grant", 1, ownerService.pendingGrantCount(remoteKey));

        // A shared_limit increase the owner has applied adds a slot that no offer can give the waiter while its grant is in flight.
        applyState(ownerClusterService, stateWithGroup(ownerView(coordinatorNode), 2));
        assertFalse(
            "another coordinator's non-queueing acquire is denied instead of taking the free slot",
            ownerService.handleAcquire(otherCoordinatorAcquire("newcomer", 2)).granted
        );
        assertEquals(1, ownerService.tracker().inFlight(remoteKey));

        CountDownLatch replied = expectGrantReplies(1);
        AcquirePermitResponse own = ownerService.handleAcquire(queueingAcquire("own", 2));
        assertFalse(own.granted);
        assertTrue(own.registered);
        awaitGrantReplies(replied);
        assertNotNull("the waiter's own acquire brought it a second grant", admitted.get());
        assertEquals(2, grantSends.get());
        assertEquals(2, ownerService.tracker().inFlight(remoteKey));

        // One more slot, again held for the waiter. Its next acquire brings another grant, which finds nothing to admit.
        applyState(ownerClusterService, stateWithGroup(ownerView(coordinatorNode), 3));
        replied = expectGrantReplies(1);
        assertFalse(ownerService.handleAcquire(queueingAcquire("own-again", 3)).granted);
        awaitGrantReplies(replied);
        assertEquals(3, grantSends.get());
        assertEquals("the unused grant returned its reservation", 2, ownerService.tracker().inFlight(remoteKey));
        assertEquals("and left the waiter registered", 1, ownerService.waiterCount(remoteKey));

        ownerTransport.disconnectFromNode(coordinatorNode);
        assertBusy(() -> {
            assertEquals("the re-offer of the returned slot drops the disconnected waiter", 0, ownerService.waiterCount(remoteKey));
            assertEquals("and the held grant's reservation is returned", 1, ownerService.tracker().inFlight(remoteKey));
        });
        admitted.get().close();
    }

    /**
     * A waiter holds back only the slot its next grant needs, since the owner cannot tell whether its queue has drained.
     * An acquire whose own offer sends the waiter a grant is served by that grant alone. While more slots are free than
     * coordinators wait, new acquires are granted directly, the waiter's own included, instead of queueing behind a
     * backlog that may be gone.
     */
    public void testWaiterHoldsBackOnlyTheSlotItsNextGrantNeeds() throws Exception {
        ownerSeesWithGroup(coordinatorNode);
        ownerTransport.connectToNode(coordinatorNode);
        fillOwnerToLimit();
        denyAndRegister();
        AtomicInteger grantSends = new AtomicInteger();
        ownerTransport.addSendBehavior(coordinatorTransport, (connection, requestId, action, request, options) -> {
            if (GRANT_ACTION_NAME.equals(action)) {
                grantSends.incrementAndGet();
                return; // keep every GRANT unacknowledged
            }
            connection.sendRequest(requestId, action, request, options);
        });

        // Two slots are free. The acquire's offer sends the waiter a grant, and the other slot is held for its next one.
        applyState(ownerClusterService, stateWithGroup(ownerView(coordinatorNode), 3));
        AcquirePermitResponse own = ownerService.handleAcquire(queueingAcquire("own", 3));
        assertFalse("the other free slot is held for the waiter's next grant", own.granted);
        assertTrue(own.registered);
        assertEquals("the grant the acquire's offer sent serves it, with no second one", 1, grantSends.get());
        assertEquals(2, ownerService.tracker().inFlight(remoteKey));

        applyState(ownerClusterService, stateWithGroup(ownerView(coordinatorNode), 5));
        assertTrue("a slot beyond the held one is granted directly", ownerService.handleAcquire(queueingAcquire("own-again", 5)).granted);
        assertTrue(ownerService.handleAcquire(otherCoordinatorAcquire("other", 5)).granted);
        assertEquals("no acquire pushed a grant", 1, grantSends.get());
        assertEquals(4, ownerService.tracker().inFlight(remoteKey));
        assertEquals(1, ownerService.waiterCount(remoteKey));

        ownerTransport.disconnectFromNode(coordinatorNode);
        assertBusy(() -> {
            assertEquals(0, ownerService.waiterCount(remoteKey));
            assertEquals("the held grant's reservation is returned", 3, ownerService.tracker().inFlight(remoteKey));
        });
    }

    /**
     * Free slots held for the waiters' next grants are not taken by new requests. A new request from a coordinator that is
     * not waiting yet registers it behind the waiter with no grant. A waiter's own new acquire brings it one more grant only
     * while every waiter keeps its held slot, and the other waiter's next grant then takes the slot held for it.
     */
    public void testNewRequestsDoNotTakeSlotsHeldForOtherWaiters() throws Exception {
        final SecondCoordinator second = joinSecondCoordinator();
        try {
            fillOwnerToLimit();
            denyAndRegister();
            final List<CheckedRunnable<Exception>> grantsToFirst = holdGrantsTo(coordinatorTransport);
            final List<CheckedRunnable<Exception>> grantsToSecond = holdGrantsTo(second.transport());
            wireQueue(second.service(), (bucketKey, permit) -> ADMITTED);
            releaseHolder();
            assertEquals("the freed slot went to the first waiter's grant", 1, grantsToFirst.size());

            // A shared_limit increase the owner has applied frees a slot, held for that waiter's next grant.
            final DiscoveryNodes nodes = ownerClusterService.state().nodes();
            applyState(ownerClusterService, stateWithGroup(nodes, 2));
            AcquirePermitResponse newcomer = ownerService.handleAcquire(queueingAcquire(second.node(), "newcomer", 2));
            assertFalse(newcomer.granted);
            assertTrue(newcomer.registered);
            assertEquals("the newcomer's coordinator gets no grant", 0, grantsToSecond.size());
            assertEquals(1, ownerService.tracker().inFlight(remoteKey));

            // Two more free slots. The first waiter's acquire offers one to the second waiter and is pushed the other. Its
            // next acquire is pushed none, since that grant would take the slot held for the second waiter.
            applyState(ownerClusterService, stateWithGroup(nodes, 4));
            assertTrue(ownerService.handleAcquire(queueingAcquire("own", 4)).registered);
            assertEquals(1, grantsToSecond.size());
            assertEquals("the push takes the first waiter's own held slot", 2, grantsToFirst.size());
            assertTrue(ownerService.handleAcquire(queueingAcquire("own-again", 4)).registered);
            assertEquals("no push takes the second waiter's held slot", 2, grantsToFirst.size());
            assertEquals(3, ownerService.tracker().inFlight(remoteKey));

            CountDownLatch replied = expectGrantReplies(1);
            grantsToSecond.get(0).run();
            awaitGrantReplies(replied);
            assertEquals("the second waiter's next grant takes the slot held for it", 2, grantsToSecond.size());
            assertEquals(4, ownerService.tracker().inFlight(remoteKey));

            ownerTransport.disconnectFromNode(coordinatorNode);
            ownerTransport.disconnectFromNode(second.node());
            assertBusy(() -> {
                assertEquals(0, ownerService.waiterCount(remoteKey));
                assertEquals("only the request the second waiter admitted stays counted", 1, ownerService.tracker().inFlight(remoteKey));
            });
        } finally {
            second.transport().close();
        }
    }

    public void testFailedGrantIsRemovedBeforePermitMovesToAnotherWaiter() throws Exception {
        final SecondCoordinator healthy = joinSecondCoordinator();
        final WorkloadGroupSharedThrottleService healthyService = healthy.service();
        try {
            fillOwnerToLimit();
            CapturingListener failedWaiterDenial = new CapturingListener();
            coordinatorService.acquireAsync(remoteKey, 1, NO_SUCH_TASK, false, true, failedWaiterDenial);
            failedWaiterDenial.await();
            assertTrue(wasDenied(failedWaiterDenial));

            CapturingListener healthyWaiterDenial = new CapturingListener();
            healthyService.acquireAsync(remoteKey, 1, NO_SUCH_TASK, false, true, healthyWaiterDenial);
            healthyWaiterDenial.await();
            assertTrue(wasDenied(healthyWaiterDenial));
            assertEquals(2, ownerService.waiterCount(remoteKey));

            AtomicInteger failedGrantAttempts = new AtomicInteger();
            ownerTransport.addSendBehavior(coordinatorTransport, (connection, requestId, action, request, options) -> {
                if (GRANT_ACTION_NAME.equals(action)) {
                    failedGrantAttempts.incrementAndGet();
                    throw new ConnectTransportException(connection.getNode(), "simulated unresponsive waiter");
                }
                connection.sendRequest(requestId, action, request, options);
            });

            AtomicInteger healthyAdmissions = new AtomicInteger();
            AtomicReference<Releasable> healthyPermit = new AtomicReference<>();
            wireQueue(healthyService, (bucketKey, permit) -> {
                if (healthyAdmissions.incrementAndGet() == 1) {
                    healthyPermit.set(permit);
                    return ADMITTED;
                }
                return NOT_ADMITTED;
            });

            releaseHolder();
            assertBusy(() -> {
                assertEquals("the failed waiter must not be retried", 1, failedGrantAttempts.get());
                assertEquals("the reclaimed slot must move to the healthy waiter", 1, healthyAdmissions.get());
                assertNotNull(healthyPermit.get());
                assertEquals("only the healthy waiter remains registered", 1, ownerService.waiterCount(remoteKey));
                assertEquals(0, ownerService.pendingGrantCount(remoteKey));
                assertEquals(1, ownerService.tracker().inFlight(remoteKey));
            });

            healthyPermit.get().close();
            assertBusy(() -> {
                assertEquals(
                    "one more grant finds the drained queue, and its own reply deregisters the waiter",
                    2,
                    healthyAdmissions.get()
                );
                assertEquals(0, ownerService.waiterCount(remoteKey));
                assertEquals(0, ownerService.tracker().inFlight(remoteKey));
            });
        } finally {
            healthy.transport().close();
        }
    }

    /**
     * A GRANT sent before the bucket mapped away and back is delivered late, after a replacement grant went out in the
     * restored ownership tenure. The ownership change cleared the old hand-off's marker, so its admitted reply leaves the
     * replacement grant's marker in place and sends no GRANT. It still re-keys its reservation, so the search it admitted
     * stays counted past PERMIT_TTL.
     */
    public void testStaleAdmittedGrantReplyAfterOwnerChurnStillReKeysItsReservation() throws Exception {
        // Two slots, so the pre-churn reservation and the replacement grant's reservation can be recorded together.
        final int sharedLimit = 2;
        final DiscoveryNodes nodes = DiscoveryNodes.builder().add(ownerNode).add(coordinatorNode).localNodeId(ownerNode.getId()).build();
        final ClusterState state = stateWithGroup(nodes, sharedLimit);
        when(ownerClusterService.state()).thenReturn(state);
        ownerTransport.connectToNode(coordinatorNode);
        for (String filler : List.of("pre", "pre2")) {
            assertTrue(tryAcquire(ownerService.tracker(), remoteKey, sharedLimit, filler, PERMIT_TTL_NANOS, "other"));
        }

        // Every GRANT is held until the test delivers it, and every task check is recorded.
        List<CheckedRunnable<Exception>> heldGrants = new CopyOnWriteArrayList<>();
        List<Long> checkedTaskIds = new CopyOnWriteArrayList<>();
        ownerTransport.addSendBehavior(coordinatorTransport, (connection, requestId, action, request, options) -> {
            if (GRANT_ACTION_NAME.equals(action)) {
                heldGrants.add(() -> connection.sendRequest(requestId, action, request, options));
                return;
            }
            if (CHECK_TASKS_ACTION_NAME.equals(action)) {
                for (long taskId : ((TaskCheckRequest) request).taskIds) {
                    checkedTaskIds.add(taskId);
                }
            }
            connection.sendRequest(requestId, action, request, options);
        });
        Task task = registerSearchTask();
        AtomicReference<Releasable> admittedPermit = new AtomicReference<>();
        wireQueue(
            coordinatorService,
            (bucketKey, permit) -> admittedPermit.compareAndSet(null, permit) ? OptionalLong.of(task.getId()) : NOT_ADMITTED
        );
        try {
            CapturingListener denial = new CapturingListener();
            coordinatorService.acquireAsync(remoteKey, sharedLimit, NO_SUCH_TASK, false, true, denial);
            denial.await();
            assertTrue(wasDenied(denial));

            // The first tenure's hand-off. Its GRANT is held while the bucket maps away and back, which clears its marker.
            releaseHolder();
            assertEquals(1, heldGrants.size());
            mapBucketAwayAndBack(sharedLimit);

            // In the restored tenure a new denial registers the coordinator again, and the other filler's release sends it
            // the replacement grant, held too, while the first reservation is still recorded.
            AcquirePermitResponse registeredAgain = ownerService.handleAcquire(queueingAcquire("post-churn-registration", sharedLimit));
            assertFalse(registeredAgain.granted);
            assertTrue(registeredAgain.registered);
            ownerService.handleRelease(new ReleasePermitRequest(remoteKey, "pre2"));
            assertEquals(2, heldGrants.size());
            assertEquals(1, ownerService.pendingGrantCount(remoteKey));
            assertEquals(2, ownerService.tracker().inFlight(remoteKey));

            // The delayed first GRANT admits the search.
            CountDownLatch replied = expectGrantReplies(1);
            heldGrants.get(0).run();
            awaitGrantReplies(replied);
            assertNotNull(admittedPermit.get());
            assertEquals("the stale reply leaves the replacement grant's marker in place", 1, ownerService.pendingGrantCount(remoteKey));
            assertEquals("the stale reply sends no GRANT", 2, heldGrants.size());

            // The replacement grant finds the queue drained, so its reply returns that reservation and drops the waiter.
            replied = expectGrantReplies(1);
            heldGrants.get(1).run();
            awaitGrantReplies(replied);
            assertEquals(0, ownerService.pendingGrantCount(remoteKey));
            assertEquals(0, ownerService.waiterCount(remoteKey));
            assertEquals("only the admitted search's reservation remains", 1, ownerService.tracker().inFlight(remoteKey));

            // The stale reply re-keyed that reservation, so past PERMIT_TTL its check names the admitted search and renews it.
            CountDownLatch applied = expectTaskChecks(1);
            ownerClock.set(PERMIT_TTL_NANOS);
            ownerService.tracker().sweepExpired();
            awaitChecks(applied);
            assertEquals("the check names the admitted search, not the placeholder", List.of(task.getId()), checkedTaskIds);
            assertEquals("the running search keeps its slot", 1, ownerService.tracker().inFlight(remoteKey));
        } finally {
            coordinatorTransport.getTaskManager().unregister(task);
        }
        admittedPermit.get().close();
        assertBusy(() -> assertEquals(0, ownerService.tracker().inFlight(remoteKey)));
        ownerTransport.clearAllRules();
    }

    // Replaces the owner's node incarnation and then restores it, so the bucket maps away from this owner and back. The
    // ownership change drops the bucket's waiters and the marker of any GRANT still awaiting its reply.
    private void mapBucketAwayAndBack(int sharedLimit) {
        final DiscoveryNodes originalNodes = ownerClusterService.state().nodes();
        final DiscoveryNode replacementOwner = new DiscoveryNode(
            ownerNode.getName(),
            ownerNode.getId(),
            ownerNode.getEphemeralId() + "-replacement",
            ownerNode.getHostName(),
            ownerNode.getHostAddress(),
            ownerNode.getAddress(),
            ownerNode.getAttributes(),
            ownerNode.getRoles(),
            ownerNode.getVersion()
        );
        final DiscoveryNodes replacementNodes = DiscoveryNodes.builder()
            .add(coordinatorNode)
            .add(replacementOwner)
            .localNodeId(replacementOwner.getId())
            .build();
        final ClusterState originalState = stateWithGroup(originalNodes, sharedLimit);
        final ClusterState replacementState = stateWithGroup(replacementNodes, sharedLimit);

        when(ownerClusterService.state()).thenReturn(replacementState);
        ownerService.clusterChanged(new ClusterChangedEvent("owner incarnation replaced", replacementState, originalState));
        assertEquals(0, ownerService.pendingGrantCount(remoteKey));
        assertEquals(0, ownerService.waiterCount(remoteKey));

        final ClusterState restoredState = stateWithGroup(originalNodes, sharedLimit);
        when(ownerClusterService.state()).thenReturn(restoredState);
        ownerService.clusterChanged(new ClusterChangedEvent("original owner restored", restoredState, replacementState));
    }

    /**
     * A search that a pushed GRANT admitted and that runs past PERMIT_TTL stays counted. The coordinator's reply names
     * the admitted task, the owner re-keys the reservation's placeholder to it, and the expiry check then renews the
     * permit through CHECK_TASKS instead of freeing the slot for the next waiter while the search still runs.
     */
    public void testGrantReplyReKeysTheReservationSoALongQueuedSearchStaysCounted() throws Exception {
        ownerSeesWithGroup(coordinatorNode);
        ownerTransport.connectToNode(coordinatorNode);
        fillOwnerToLimit();
        List<Long> checkedTaskIds = new CopyOnWriteArrayList<>();
        AtomicInteger grantSends = new AtomicInteger();
        ownerTransport.addSendBehavior(coordinatorTransport, (connection, requestId, action, request, options) -> {
            if (CHECK_TASKS_ACTION_NAME.equals(action)) {
                for (long taskId : ((TaskCheckRequest) request).taskIds) {
                    checkedTaskIds.add(taskId);
                }
            } else if (GRANT_ACTION_NAME.equals(action)) {
                grantSends.incrementAndGet();
            }
            connection.sendRequest(requestId, action, request, options);
        });
        Task task = registerSearchTask();
        AtomicReference<Releasable> admittedPermit = new AtomicReference<>();
        wireQueue(
            coordinatorService,
            (bucketKey, permit) -> admittedPermit.compareAndSet(null, permit) ? OptionalLong.of(task.getId()) : NOT_ADMITTED
        );
        try {
            denyAndRegister();

            releaseHolder();
            assertBusy(() -> {
                assertNotNull("the pushed grant admitted the queued search", admittedPermit.get());
                assertEquals("the owner applied the grant's reply", 0, ownerService.pendingGrantCount(remoteKey));
            });
            assertEquals(1, ownerService.tracker().inFlight(remoteKey));

            // Still running past its TTL. The check asks about the admitted task, which is registered, so it renews.
            CountDownLatch applied = expectTaskChecks(1);
            ownerClock.set(PERMIT_TTL_NANOS);
            ownerService.tracker().sweepExpired();
            awaitChecks(applied);
            assertEquals("the running search's slot must not be re-granted", 1, grantSends.get());
            assertEquals("the check names the admitted search, not the placeholder", List.of(task.getId()), checkedTaskIds);
            assertEquals("the running search keeps its slot", 1, ownerService.tracker().inFlight(remoteKey));

            admittedPermit.get().close();
            assertBusy(() -> {
                assertEquals(0, ownerService.tracker().inFlight(remoteKey));
                assertEquals(0, ownerService.waiterCount(remoteKey));
            });
        } finally {
            coordinatorTransport.getTaskManager().unregister(task);
        }
    }

    /**
     * A grant whose coordinator no longer retains a request is returned by its reply alone, with no RELEASE. The owner
     * frees the reservation, deregisters that coordinator, and offers the slot to the next waiter.
     */
    public void testNotAdmittedGrantReplyReturnsTheReservationToTheNextWaiter() throws Exception {
        ownerSeesWithGroup(coordinatorNode);
        ownerTransport.connectToNode(coordinatorNode);
        fillOwnerToLimit();
        AtomicInteger releasesSent = new AtomicInteger();
        coordinatorTransport.addSendBehavior(ownerTransport, (connection, requestId, action, request, options) -> {
            if (RELEASE_ACTION_NAME.equals(action)) {
                releasesSent.incrementAndGet();
            }
            connection.sendRequest(requestId, action, request, options);
        });
        AtomicInteger remoteGrants = new AtomicInteger();
        wireQueue(coordinatorService, (bucketKey, permit) -> {
            remoteGrants.incrementAndGet();
            return NOT_ADMITTED; // its retained request left the queue before the grant arrived
        });
        AtomicReference<Releasable> localPermit = new AtomicReference<>();
        wireQueue(ownerService, (bucketKey, permit) -> localPermit.compareAndSet(null, permit) ? ADMITTED : NOT_ADMITTED);

        // The remote coordinator registers first, then the owner's own waiter, so the waiters are [coordinator, owner].
        denyAndRegister();
        registerOwnerAsWaiter(1);
        assertEquals(2, ownerService.waiterCount(remoteKey));

        releaseHolder();
        assertBusy(() -> {
            assertEquals("the head waiter is offered the freed slot first", 1, remoteGrants.get());
            assertNotNull("the returned reservation is offered to the next waiter", localPermit.get());
            assertEquals(0, ownerService.pendingGrantCount(remoteKey));
        });
        assertEquals("the slot moved, it was not duplicated", 1, ownerService.tracker().inFlight(remoteKey));
        assertEquals("the waiter that admitted nothing is deregistered, the admitted one stays", 1, ownerService.waiterCount(remoteKey));
        assertEquals("the reply alone returned the unused grant", 0, releasesSent.get());

        localPermit.get().close();
        assertBusy(() -> {
            assertEquals(0, ownerService.tracker().inFlight(remoteKey));
            assertEquals(0, ownerService.waiterCount(remoteKey));
        });
        assertEquals("the deregistered coordinator draws no further grant", 1, remoteGrants.get());
    }

    /**
     * The admitted search can finish, and its RELEASE reach the owner, before the GRANT's reply does. The reply's late
     * re-key must find the reservation gone and leave it gone, rather than re-create a permit nothing would ever release.
     */
    public void testReleaseThatOvertakesTheGrantReplyIsNotResurrected() throws Exception {
        ownerSeesWithGroup(coordinatorNode);
        ownerTransport.connectToNode(coordinatorNode);
        fillOwnerToLimit();
        // Admit on the coordinator as usual, but hold the GRANT's reply.
        CountDownLatch admitted = new CountDownLatch(1);
        AtomicReference<TransportResponse> heldReply = new AtomicReference<>();
        AtomicReference<TransportChannel> heldChannel = new AtomicReference<>();
        coordinatorTransport.addRequestHandlingBehavior(GRANT_ACTION_NAME, (handler, request, channel, task) -> {
            handler.messageReceived(
                request,
                new TestTransportChannel(ActionListener.wrap(heldReply::set, e -> fail("the grant handler must not fail: " + e))),
                task
            );
            heldChannel.set(channel);
            admitted.countDown();
        });
        AtomicReference<Releasable> admittedPermit = new AtomicReference<>();
        wireQueue(coordinatorService, (bucketKey, permit) -> {
            admittedPermit.set(permit);
            return OptionalLong.of(42L);
        });
        denyAndRegister();

        releaseHolder();
        assertTrue("the grant must reach the coordinator", admitted.await(10, TimeUnit.SECONDS));
        assertEquals(1, ownerService.pendingGrantCount(remoteKey));

        // The admitted search completes at once, so its RELEASE overtakes the held reply.
        admittedPermit.get().close();
        assertBusy(() -> assertEquals("the release freed the reservation", 0, ownerService.tracker().inFlight(remoteKey)));
        // Refill the bucket, so the reply's follow-up offer cannot spend the slot and hide a re-created record.
        fillOwnerToLimit();

        heldChannel.get().sendResponse(heldReply.get());
        assertBusy(() -> assertEquals("the reply was applied", 0, ownerService.pendingGrantCount(remoteKey)));
        assertEquals("the late re-key must not re-create the released reservation", 1, ownerService.tracker().inFlight(remoteKey));
        assertEquals("an admitted coordinator stays registered", 1, ownerService.waiterCount(remoteKey));
        assertTrue(ownerService.tracker().release(remoteKey, "pre"));
    }

    /**
     * A coordinator that registers again (a new request's denial) while a grant to it is in flight has demand that grant
     * did not see. If the grant's reply reports nothing admitted, the registration survives and the returned slot is
     * offered to it again, instead of leaving the new request parked until the coordinator's next reconcile.
     */
    public void testNotAdmittedGrantReplyKeepsAWaiterThatRegisteredAgain() throws Exception {
        ownerSeesWithGroup(coordinatorNode);
        ownerTransport.connectToNode(coordinatorNode);
        fillOwnerToLimit();
        denyAndRegister();

        // Hold the first GRANT on the coordinator until the coordinator has registered again.
        AtomicBoolean holdNext = new AtomicBoolean(true);
        CountDownLatch firstGrantArrived = new CountDownLatch(1);
        AtomicReference<CheckedRunnable<Exception>> heldGrant = new AtomicReference<>();
        coordinatorTransport.addRequestHandlingBehavior(GRANT_ACTION_NAME, (handler, request, channel, task) -> {
            if (holdNext.compareAndSet(true, false)) {
                heldGrant.set(() -> handler.messageReceived(request, channel, task));
                firstGrantArrived.countDown();
            } else {
                handler.messageReceived(request, channel, task);
            }
        });
        AtomicInteger grants = new AtomicInteger();
        AtomicReference<Releasable> admittedPermit = new AtomicReference<>();
        wireQueue(coordinatorService, (bucketKey, permit) -> {
            final int grant = grants.incrementAndGet();
            if (grant == 2) {
                admittedPermit.set(permit); // the request whose denial registered the coordinator again
                return ADMITTED;
            }
            return NOT_ADMITTED; // the first grant's request already left the queue, and the third finds it drained
        });

        releaseHolder();
        assertTrue("the first grant must reach the coordinator", firstGrantArrived.await(10, TimeUnit.SECONDS));
        AcquirePermitResponse registeredAgain = ownerService.handleAcquire(queueingAcquire("registered-while-granting", 1));
        assertFalse(registeredAgain.granted);
        assertTrue(registeredAgain.registered);

        heldGrant.get().run();
        assertBusy(() -> {
            assertEquals("the returned slot is offered to the re-registered coordinator", 2, grants.get());
            assertNotNull(admittedPermit.get());
            assertEquals(0, ownerService.pendingGrantCount(remoteKey));
        });
        assertEquals("a registration made while the grant was in flight survives its reply", 1, ownerService.waiterCount(remoteKey));
        assertEquals(1, ownerService.tracker().inFlight(remoteKey));

        admittedPermit.get().close();
        assertBusy(() -> {
            assertEquals("the drained queue's reply deregisters the waiter", 3, grants.get());
            assertEquals(0, ownerService.waiterCount(remoteKey));
            assertEquals(0, ownerService.tracker().inFlight(remoteKey));
        });
    }

    public void testSharedLimitIncreaseBulkOffersAddedSlotsAndUnusedGrantsReturn() throws Exception {
        ownerSeesWithGroup(coordinatorNode);
        ownerTransport.connectToNode(coordinatorNode);
        fillOwnerToLimit();

        final AtomicInteger grantAttempts = new AtomicInteger();
        final AtomicReference<Releasable> admittedPermit = new AtomicReference<>();
        wireQueue(coordinatorService, (bucketKey, permit) -> {
            grantAttempts.incrementAndGet();
            if (admittedPermit.compareAndSet(null, permit)) {
                return ADMITTED; // model one queued request
            }
            return NOT_ADMITTED; // the remaining speculative grants are returned unused
        });

        denyAndRegister();
        assertEquals(1, ownerService.waiterCount(remoteKey));

        final DiscoveryNodes nodes = ownerClusterService.state().nodes();
        final ClusterState previousState = stateWithGroup(nodes, 1);
        final ClusterState currentState = stateWithGroup(nodes, 4);
        when(ownerClusterService.state()).thenReturn(currentState);
        ownerService.clusterChanged(new ClusterChangedEvent("shared limit increased", currentState, previousState));

        assertBusy(() -> {
            assertEquals(
                "ACK pacing sends one grant at a time, so the second one's reply reports nothing admitted and removes the shallow "
                    + "waiter, so the third added slot is never offered",
                2,
                grantAttempts.get()
            );
            assertNotNull("one real queued request must consume one of the grants", admittedPermit.get());
            assertEquals("all unused speculative grants must return to the owner", 2, ownerService.tracker().inFlight(remoteKey));
            assertEquals("an unused grant reconciles the shallow coordinator queue", 0, ownerService.waiterCount(remoteKey));
        });

        admittedPermit.get().close();
        releaseHolder();
        assertBusy(() -> assertEquals(0, ownerService.tracker().inFlight(remoteKey)));
    }

    /**
     * A registration whose RPC fails leaves the parked request WAITING, and the next pass that gets through admits it. The
     * registration uses GRANT_TIMEOUT, since it is off the request hot path like a GRANT.
     */
    public void testParkedRequestStaysWaitingWhenItsRegistrationFails() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        final CapturingListener parked = parkWithoutAnOwnerRegistration(stack);
        final AtomicReference<TimeValue> registerTimeout = new AtomicReference<>();
        coordinatorTransport.addSendBehavior(ownerTransport, (connection, requestId, action, request, options) -> {
            if (REGISTER_WAITER_ACTION_NAME.equals(action)) {
                registerTimeout.set(options.timeout());
                throw new ConnectTransportException(connection.getNode(), "simulated registration send failure");
            }
            connection.sendRequest(requestId, action, request, options);
        });

        final CountDownLatch failed = expectRegisterReplies(1);
        stack.backstopPass();
        awaitRegisterReplies(failed);
        assertEquals(GRANT_TIMEOUT, registerTimeout.get());
        assertParked(stack, parked);
        assertEquals(0, ownerService.waiterCount(stack.bucketKey));

        coordinatorTransport.clearAllRules();
        stack.backstopPass();
        assertAdmittedByTheOwner(stack, parked);
    }

    /**
     * The bucket's owner restarts, with the same node id (so the same buckets) under a new ephemeral id. When this
     * coordinator applies the rejoin it re-registers its parked request with the new incarnation, which has not applied its
     * first cluster state and refuses. The request stays WAITING. Once that owner has applied its state, the next pass
     * registers this coordinator there and the restarted owner's free slot admits the request.
     */
    public void testParkedRequestStaysWaitingWhenARestartedOwnerRefusesItsRegistration() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        fillOwnerToLimit(stack.bucketKey);
        final CapturingListener parked = stack.admit();
        awaitAcquireOutcome(stack, parked);
        assertParked(stack, parked);

        try (MockTransportService restartedTransport = newRestartedOwnerTransport()) {
            restartedTransport.start();
            restartedTransport.acceptIncomingRequests();
            final DiscoveryNode restartedNode = restartedTransport.getLocalDiscoNode();
            assertEquals("a restart keeps the persistent node id", ownerNode.getId(), restartedNode.getId());
            assertNotEquals("but is a new incarnation", ownerNode, restartedNode);
            final ClusterService restartedClusterService = mock(ClusterService.class);
            when(restartedClusterService.localNode()).thenReturn(restartedNode);
            // Delivered no cluster-state event yet, so its ring is empty, as before it applies its first state.
            final WorkloadGroupSharedThrottleService restartedService = newService(
                restartedClusterService,
                restartedTransport,
                GENEROUS_ACQUIRE_TIMEOUT
            );
            coordinatorTransport.connectToNode(restartedNode);

            final DiscoveryNodes rejoined = DiscoveryNodes.builder()
                .add(coordinatorNode)
                .add(restartedNode)
                .localNodeId(coordinatorNode.getId())
                .build();
            applyState(coordinatorClusterService, stateWithGroup(rejoined, stack.groupId, 1, QUEUE_5_PER_BUCKET));
            final CountDownLatch refused = expectRegisterReplies(1);
            deliverNodes(coordinatorService, rejoined);
            awaitRegisterReplies(refused);
            assertEquals(restartedNode, coordinatorService.ring().ownerFor(stack.bucketKey).orElseThrow());
            assertEquals("an owner without its first cluster state registers nobody", 0, restartedService.waiterCount(stack.bucketKey));
            assertParked(stack, parked);

            applyState(restartedClusterService, stateWithGroup(rejoined, stack.bucketKey, 1));
            deliverNodes(restartedService, rejoined);
            restartedTransport.connectToNode(coordinatorNode);
            stack.backstopPass();
            parked.await();
            assertNotNull("the restarted owner's grant must admit the request: " + parked.failure.get(), parked.response.get());
            assertEquals(1, parked.invocations.get());
            assertEquals(0, stack.waiting());
            assertEquals(1, restartedService.tracker().inFlight(stack.bucketKey));
            parked.response.get().close();
            assertBusy(() -> {
                assertEquals(0, restartedService.tracker().inFlight(stack.bucketKey));
                assertEquals(
                    "the unused follow-up grant deregisters the drained coordinator",
                    0,
                    restartedService.waiterCount(stack.bucketKey)
                );
            });
        }
    }

    /**
     * A new request whose owner is not connected gets no answer, so it parks instead of getting the unavailable 429. A
     * pass while disconnected sends nothing, and the first pass after the connection is back registers this coordinator
     * and admits it.
     */
    public void testNewRequestParksWhileItsOwnerIsNotConnected() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        coordinatorTransport.disconnectFromNode(ownerNode);

        final CapturingListener parked = stack.admit(); // refused inline, since there is no connection to ask the owner on
        assertParked(stack, parked);
        assertEquals("nothing reached the owner", 0, ownerService.tracker().inFlight(stack.bucketKey));

        stack.backstopPass();
        assertParked(stack, parked);
        assertEquals(0, ownerService.waiterCount(stack.bucketKey));

        coordinatorTransport.connectToNode(ownerNode);
        stack.backstopPass();
        assertAdmittedByTheOwner(stack, parked);
    }

    /**
     * A new request denied by an owner that cannot register this coordinator yet (it has not applied the join) parks like
     * a registered denial. A pass while the owner still does not know this coordinator is refused and leaves the request
     * parked. Once the owner knows this coordinator, the next pass registers it and the freed slot admits the request.
     */
    public void testNewRequestParksOnADenialItsOwnerCouldNotRegister() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        final ClusterState ownerKnowsCoordinator = ownerClusterService.state();
        ownerApplies(stateWithGroup(ownerView(), stack.bucketKey, 1));
        fillOwnerToLimit(stack.bucketKey);

        final CapturingListener parked = stack.admit();
        awaitAcquireOutcome(stack, parked);
        assertParked(stack, parked);
        assertEquals("the owner registered nobody", 0, ownerService.waiterCount(stack.bucketKey));

        final CountDownLatch refused = expectRegisterReplies(1);
        stack.backstopPass();
        awaitRegisterReplies(refused);
        assertParked(stack, parked);
        assertEquals("the refused registration registered nobody", 0, ownerService.waiterCount(stack.bucketKey));

        // The owner applies the join and its holder finishes, with no waiter registered to push the slot to.
        ownerApplies(ownerKnowsCoordinator);
        releaseHolder(stack.bucketKey);
        assertEquals(0, ownerService.tracker().inFlight(stack.bucketKey));
        assertParked(stack, parked);

        stack.backstopPass();
        assertAdmittedByTheOwner(stack, parked);
    }

    /**
     * A request must not keep its own lost grant alive. The owner grants the request's ACQUIRE, but the connection drops
     * before the reply arrives, a transport failure after which no release is sent. The request parks as unavailable while
     * the owner counts that grant in the bucket's only slot. The request's task is registered, so were the grant's expiry
     * check to report it active, the grant would be renewed for as long as the request waits, for a slot only it holds.
     * A task WAITING in its coordinator's queue is reported inactive instead, so the orphan is freed and its slot pushed
     * to the request, which the backstop registered with the owner.
     */
    public void testParkedRequestDoesNotKeepItsLostGrantAlive() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        final CountDownLatch grantedUnanswered = new CountDownLatch(1);
        final AtomicReference<TransportChannel> unanswered = new AtomicReference<>();
        final AtomicReference<TransportResponse> grant = new AtomicReference<>();
        ownerTransport.addRequestHandlingBehavior(ACQUIRE_ACTION_NAME, (handler, request, channel, transportTask) -> {
            // The owner records its verdict, but the reply is held back until the coordinator has lost it.
            handler.messageReceived(
                request,
                new TestTransportChannel(ActionListener.wrap(grant::set, e -> fail(e.toString()))),
                transportTask
            );
            unanswered.set(channel);
            grantedUnanswered.countDown();
        });
        final WorkloadGroupTask task = (WorkloadGroupTask) registerSearchTask();
        Releasable admitted = null;
        try {
            final CapturingListener parked = stack.admit(task);
            assertTrue("the acquire must reach the owner", grantedUnanswered.await(10, TimeUnit.SECONDS));
            assertTrue("the owner granted it", ((AcquirePermitResponse) grant.get()).granted);
            assertEquals("and counts it", 1, ownerService.tracker().inFlight(stack.bucketKey));

            // The connection drops before the reply, so the acquire fails with a transport error, which sends no release.
            coordinatorTransport.disconnectFromNode(ownerNode);
            awaitAcquireOutcome(stack, parked);
            assertParked(stack, parked);
            unanswered.get().sendResponse(grant.get()); // lost, since the coordinator no longer waits for it
            ownerTransport.clearAllRules();
            coordinatorTransport.connectToNode(ownerNode);

            // The backstop registers this coordinator with the owner, whose only slot the lost grant still holds.
            final CountDownLatch registered = expectRegisterReplies(1);
            stack.backstopPass();
            awaitRegisterReplies(registered);
            assertEquals(1, ownerService.waiterCount(stack.bucketKey));
            assertParked(stack, parked);
            assertEquals(1, ownerService.tracker().inFlight(stack.bucketKey));

            // The lost grant's expiry check finds its task WAITING, so it is freed, and the freed slot admits the request.
            final CountDownLatch checked = expectTaskChecks(1);
            final CountDownLatch grantReplied = expectGrantReplies(1);
            ownerClock.set(PERMIT_TTL_NANOS);
            ownerService.tracker().sweepExpired();
            awaitChecks(checked);
            parked.await();
            admitted = parked.response.get();
            assertNotNull("the freed slot must admit the parked request, failure: " + parked.failure.get(), admitted);
            assertEquals("admitted exactly once", 1, parked.invocations.get());
            assertEquals(0, stack.waiting());
            assertEquals(0, stack.throttled());
            awaitGrantReplies(grantReplied);
            assertEquals("the grant that admitted it holds the only slot", 1, ownerService.tracker().inFlight(stack.bucketKey));

            admitted.close();
            admitted = null;
            assertBusy(() -> {
                assertEquals(0, ownerService.tracker().inFlight(stack.bucketKey));
                assertEquals(
                    "the drained coordinator's unused follow-up grant deregisters it",
                    0,
                    ownerService.waiterCount(stack.bucketKey)
                );
            });
        } finally {
            if (admitted != null) {
                admitted.close();
            }
            coordinatorTransport.getTaskManager().unregister(task);
        }
    }

    // A GRANT whose reply is lost past GRANT_TIMEOUT is reclaimed, and the accepted cost is one search beyond shared_limit.
    public void testGrantTimeoutReclaimsThePermitAndTheLateGrantStillAdmitsOnce() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        fillOwnerToLimit(stack.bucketKey);
        final CapturingListener parked = stack.admit();
        awaitAcquireOutcome(stack, parked);
        assertParked(stack, parked);
        assertEquals(1, ownerService.waiterCount(stack.bucketKey));

        // The GRANT is delivered only after GRANT_TIMEOUT, as after a long pause on the coordinator. The owner times it out
        // and reclaims the slot, and there is no GRANT retry.
        ownerTransport.addUnresponsiveRule(coordinatorTransport, TimeValue.timeValueMillis(GRANT_TIMEOUT.millis() + 1_000));
        ownerService.handleRelease(new WorkloadGroupSharedThrottleService.ReleasePermitRequest(stack.bucketKey, "pre"));
        assertBusy(() -> {
            assertEquals(1, ownerService.pendingGrantCount(stack.bucketKey));
            assertEquals(1, ownerService.tracker().inFlight(stack.bucketKey));
        });
        assertBusy(() -> {
            assertEquals("the timeout clears the pending grant", 0, ownerService.pendingGrantCount(stack.bucketKey));
            assertEquals("and drops the unchanged registration", 0, ownerService.waiterCount(stack.bucketKey));
            assertEquals("and reclaims the reservation", 0, ownerService.tracker().inFlight(stack.bucketKey));
        }, 20, TimeUnit.SECONDS);

        // The accepted cost of a timed-out GRANT. The late original still admits its request once, uncounted at the owner,
        // so the overshoot is one search for each GRANT whose reply is lost.
        parked.await();
        final Releasable late = parked.response.get();
        assertNotNull("the late GRANT admits the parked request, failure: " + parked.failure.get(), late);
        assertEquals("exactly once", 1, parked.invocations.get());
        assertEquals(0, stack.waiting());
        assertEquals("the owner does not count the late admission", 0, ownerService.tracker().inFlight(stack.bucketKey));
        late.close();
        assertEquals("the late release finds nothing to free", 0, ownerService.tracker().inFlight(stack.bucketKey));
        ownerTransport.clearAllRules();
    }

    /**
     * A grant the owner pushes admits a parked search on the coordinator's GRANT handler thread, whose thread context holds
     * the request headers the owner sent the GRANT with. The search must resume in the context it was submitted in, with
     * its own headers and transients, such as the user a security plugin authenticated, and not in the handler's.
     */
    public void testPushedGrantResumesTheParkedSearchInItsSubmittersContext() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        fillOwnerToLimit(stack.bucketKey);
        final ThreadContext threadContext = threadPool.getThreadContext();
        final AtomicReference<String> grantHandlerHeader = new AtomicReference<>();
        final AtomicReference<Object> grantHandlerTransient = new AtomicReference<>();
        coordinatorTransport.addRequestHandlingBehavior(GRANT_ACTION_NAME, (handler, request, channel, task) -> {
            grantHandlerHeader.set(threadContext.getHeader(TEST_HEADER));
            grantHandlerTransient.set(threadContext.getTransient(TEST_TRANSIENT));
            handler.messageReceived(request, channel, task);
        });
        final ContextCapturingListener parked = new ContextCapturingListener(threadContext);
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader(TEST_HEADER, "caller");
            threadContext.putTransient(TEST_TRANSIENT, "caller-transient");
            stack.admit(stack.newSearchTask(), parked);
        }
        awaitAcquireOutcome(stack, parked);
        assertParked(stack, parked);

        // The holder's release reaches the owner in another request's context, and its offer pushes the freed slot here.
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader(TEST_HEADER, "owner");
            threadContext.putTransient(TEST_TRANSIENT, "owner-transient");
            releaseHolder(stack.bucketKey);
        }
        parked.await();
        assertNotNull("the pushed grant must admit the request, failure: " + parked.failure.get(), parked.response.get());
        assertEquals("the GRANT handler runs with the owner's request headers", "owner", grantHandlerHeader.get());
        assertNull("and with none of its transients", grantHandlerTransient.get());
        parked.assertSawCallerContext();
        parked.response.get().close();
        assertBusy(() -> {
            assertEquals(0, ownerService.tracker().inFlight(stack.bucketKey));
            assertEquals("the drained coordinator's unused follow-up grant deregisters it", 0, ownerService.waiterCount(stack.bucketKey));
        });
    }

    public void testReleaseBetweenRemoteDenialAndRegistrationPushesAGrant() throws Exception {
        // The holder's release lands after the owner's failed tryAcquire but before it registers the coordinator, so the
        // release finds no waiter. The owner must re-check after registering and push the freed slot.
        ownerSeesWithGroup(coordinatorNode);
        ownerTransport.connectToNode(coordinatorNode);
        fillOwnerToLimit();
        AtomicInteger grants = new AtomicInteger();
        AtomicReference<Releasable> granted = new AtomicReference<>();
        wireQueue(coordinatorService, (bucketKey, permit) -> {
            grants.incrementAndGet();
            return granted.compareAndSet(null, permit) ? ADMITTED : NOT_ADMITTED; // one queued request, so a later grant goes unused
        });
        // On the acquire path the owner first checks a connection right after the tracker denies, when it checks that the
        // coordinator it is about to register is connected. Nothing on that path checks one earlier, so releasing the
        // holder on that check lands the release inside the window between the denial and the registration.
        final AtomicReference<Runnable> onNextConnectionCheck = new AtomicReference<>(this::releaseHolder);
        ownerTransport.addNodeConnectedBehavior((connectionManager, node) -> {
            Runnable action = onNextConnectionCheck.getAndSet(null);
            if (action != null) {
                action.run();
            }
            return connectionManager.nodeConnected(node);
        });

        CapturingListener denial = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, NO_SUCH_TASK, false, true, denial);
        denial.await();
        assertNull("the release must have run inside the window", onNextConnectionCheck.get());
        assertTrue("the acquire was denied, so the release landed after the tracker's verdict", wasDenied(denial));

        assertBusy(() -> assertEquals("the slot freed inside the window must be pushed to the new waiter", 1, grants.get()));
        assertEquals(1, ownerService.tracker().inFlight(remoteKey));
        granted.get().close();
        assertBusy(() -> {
            assertEquals(0, ownerService.tracker().inFlight(remoteKey));
            assertEquals("the unused follow-up grant deregisters the drained coordinator", 0, ownerService.waiterCount(remoteKey));
        });
    }

    /**
     * Successive freed slots round-robin across registered coordinators instead of favouring one. An offer that reserves
     * nothing, here the owner's answer to a waiter registration on the full bucket, does not cost the head waiter its turn.
     */
    public void testOwnerPushAlternatesFreedSlotsAcrossCoordinators() throws Exception {
        ownerSeesWithGroup(coordinatorNode);
        ownerTransport.connectToNode(coordinatorNode);
        fillOwnerToLimit();
        List<String> admissions = new CopyOnWriteArrayList<>();
        AtomicReference<Releasable> latest = new AtomicReference<>();
        AtomicBoolean drained = new AtomicBoolean();
        wireQueue(coordinatorService, (bucketKey, permit) -> {
            if (drained.get()) {
                return NOT_ADMITTED;
            }
            latest.set(permit);
            admissions.add("remote");
            return ADMITTED;
        });
        wireQueue(ownerService, (bucketKey, permit) -> {
            if (drained.get()) {
                return NOT_ADMITTED;
            }
            latest.set(permit);
            admissions.add("local");
            return ADMITTED;
        });

        denyAndRegister();
        registerOwnerAsWaiter(1);
        assertEquals(2, ownerService.waiterCount(remoteKey));

        // An offer against the still-full bucket, as a coordinator's waiter reconcile drives it, reserves nothing.
        assertTrue(ownerService.handleRegisterWaiter(new RegisterWaiterRequest(remoteKey, coordinatorNode.getEphemeralId())).registered);
        assertEquals(1, ownerService.tracker().inFlight(remoteKey));
        assertTrue(admissions.isEmpty());

        releaseHolder();
        for (int i = 1; i <= 4; i++) {
            final int admitted = i;
            // Wait for the remote GRANT's acknowledgement too, so its follow-up offer has been made.
            assertBusy(() -> {
                assertEquals(admitted, admissions.size());
                assertEquals(0, ownerService.pendingGrantCount(remoteKey));
            });
            if (i < 4) {
                latest.get().close();
            }
        }
        assertEquals("the failed offer left the head waiter first", List.of("remote", "local", "remote", "local"), admissions);

        drained.set(true);
        latest.get().close();
        assertBusy(() -> {
            assertEquals(0, ownerService.waiterCount(remoteKey));
            assertEquals(0, ownerService.tracker().inFlight(remoteKey));
        });
    }

    // --- a coordinator's admission stack over the shared tier ----------------------------------------------------------

    // Ids for the stack's searches. They count down from NO_SUCH_TASK, so none is the id of a task a test registers with the
    // coordinator's task manager, whose ids count up from 1.
    private static final AtomicLong STACK_TASK_IDS = new AtomicLong(NO_SUCH_TASK);

    /**
     * A coordinator's WLM admission wired as in Node. A real WorkloadGroupService and WorkloadGroupQueueService run over one
     * coordinator's shared throttle service, for one shared-only group ({@code shared_limit=1}) that queues. Their
     * executor hops run inline, so a request is parked, admitted or rejected on the thread that decides it.
     */
    private final class CoordinatorStack {
        final String groupId;
        final String bucketKey;
        final WorkloadGroupSharedThrottleService sharedService;
        final WorkloadGroupService workloadGroupService;
        final WorkloadGroupQueueService queueService;
        final WorkloadGroupsStateAccessor stateAccessor = new WorkloadGroupsStateAccessor();

        CoordinatorStack(
            WorkloadGroupSharedThrottleService sharedService,
            ClusterService clusterService,
            DiscoveryNodes nodes,
            String groupId
        ) {
            this.groupId = groupId;
            this.bucketKey = groupBucketKey(groupId);
            this.sharedService = sharedService;
            applyState(clusterService, stateWithGroup(nodes, groupId, 1, QUEUE_5_PER_BUCKET));
            final ThreadPool inlinePool = mock(ThreadPool.class);
            when(inlinePool.getThreadContext()).thenReturn(threadPool.getThreadContext());
            when(inlinePool.executor(ThreadPool.Names.GENERIC)).thenReturn(OpenSearchExecutors.newDirectExecutorService());
            when(inlinePool.preciseRelativeTimeInNanos()).thenAnswer(invocation -> System.nanoTime());
            final WorkloadManagementSettings settings = mock(WorkloadManagementSettings.class);
            when(settings.getWlmMode()).thenReturn(WlmMode.ENABLED);
            stateAccessor.addNewWorkloadGroup(groupId);
            queueService = new WorkloadGroupQueueService(inlinePool, stateAccessor);
            workloadGroupService = new WorkloadGroupService(
                mock(WorkloadGroupTaskCancellationService.class),
                clusterService,
                inlinePool,
                settings,
                mock(NodeDuressTrackers.class),
                stateAccessor,
                new HashSet<>(),
                new HashSet<>(),
                queueService
            );
            workloadGroupService.setSharedThrottleService(sharedService);
        }

        // Submits one search of the group for admission. A parked one is neither admitted nor failed yet.
        CapturingListener admit() {
            return admit(newSearchTask(), new CapturingListener());
        }

        // As admit(), for a given search task, e.g. one registered with the coordinator's task manager.
        CapturingListener admit(WorkloadGroupTask task) {
            return admit(task, new CapturingListener());
        }

        // As admit(), for a given search task and listener.
        <L extends CapturingListener> L admit(WorkloadGroupTask task, L listener) {
            final ThreadContext context = new ThreadContext(Settings.EMPTY);
            context.putHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, groupId);
            task.setWorkloadGroupId(context);
            workloadGroupService.acquireThrottlePermit(task, () -> false, listener);
            return listener;
        }

        WorkloadGroupTask newSearchTask() {
            return new SearchTask(
                STACK_TASK_IDS.decrementAndGet(),
                "transport",
                SearchAction.NAME,
                () -> "",
                TaskId.EMPTY_TASK_ID,
                Map.of()
            );
        }

        // One waiter reconcile pass (WorkloadGroupSharedThrottleService#reconcileWaitingBuckets), which re-registers this
        // coordinator for every bucket holding WAITING requests.
        void backstopPass() {
            sharedService.reconcileWaitingBuckets();
        }

        int waiting() {
            return queueService.waitingDepth(groupId);
        }

        long throttled() {
            return stateAccessor.getWorkloadGroupState(groupId).getTotalThrottled();
        }
    }

    // The setUp coordinator's stack, for a group whose bucket the remote owner owns. The owner's applied state holds both
    // nodes and the group.
    private CoordinatorStack coordinatorStackOnTheRemoteOwner() {
        final DiscoveryNodes bothNodes = DiscoveryNodes.builder()
            .add(coordinatorNode)
            .add(ownerNode)
            .localNodeId(coordinatorNode.getId())
            .build();
        final CoordinatorStack stack = new CoordinatorStack(
            coordinatorService,
            coordinatorClusterService,
            bothNodes,
            findGroupOwnedBy(ownerNode, coordinatorService, ownerService)
        );
        applyState(ownerClusterService, stateWithGroup(ownerView(coordinatorNode), stack.bucketKey, 1));
        return stack;
    }

    /**
     * Parks one request on a registered denial at the owner, whose bucket is full, then has the owner drop that
     * registration the way it drops any waiter it cannot reach. The holder's release offers the freed slot while the
     * owner is disconnected from this coordinator. The request is left WAITING with no registration at the owner, as
     * after a lost wake-up, and the owner's slot is free.
     */
    private CapturingListener parkWithoutAnOwnerRegistration(CoordinatorStack stack) throws Exception {
        fillOwnerToLimit(stack.bucketKey);
        final CapturingListener parked = stack.admit();
        awaitAcquireOutcome(stack, parked);
        assertParked(stack, parked);
        assertEquals("the denial registered this coordinator", 1, ownerService.waiterCount(stack.bucketKey));

        ownerTransport.disconnectFromNode(coordinatorNode);
        releaseHolder(stack.bucketKey);
        assertEquals("the owner dropped the waiter it could not reach", 0, ownerService.waiterCount(stack.bucketKey));
        assertEquals("and kept the freed slot", 0, ownerService.tracker().inFlight(stack.bucketKey));
        ownerTransport.connectToNode(coordinatorNode);
        assertParked(stack, parked);
        return parked;
    }

    // Waits until the request's acquire outcome was applied on the coordinator, so that it parked or completed.
    private static void awaitAcquireOutcome(CoordinatorStack stack, CapturingListener request) throws Exception {
        assertBusy(() -> assertTrue("no acquire outcome applied yet", request.invocations.get() > 0 || stack.waiting() > 0));
    }

    // The request is parked, neither admitted nor rejected, and counted in its group's WAITING depth.
    private static void assertParked(CoordinatorStack stack, CapturingListener request) {
        assertEquals("the request must be neither admitted nor rejected, failure: " + request.failure.get(), 0, request.invocations.get());
        assertEquals("the request must be WAITING", 1, stack.waiting());
        assertEquals("nothing may be throttled", 0, stack.throttled());
    }

    // The parked request is admitted, once, by the grant the remote owner pushed after registering this coordinator, and
    // closing it frees the owner's slot.
    private void assertAdmittedByTheOwner(CoordinatorStack stack, CapturingListener parked) throws Exception {
        parked.await();
        assertNotNull("the owner's grant must admit the request, failure: " + parked.failure.get(), parked.response.get());
        assertEquals("admitted exactly once", 1, parked.invocations.get());
        assertEquals(0, stack.waiting());
        assertEquals(0, stack.throttled());
        assertEquals("the admitted request holds the owner's only slot", 1, ownerService.tracker().inFlight(stack.bucketKey));
        parked.response.get().close();
        assertBusy(() -> {
            assertEquals(0, ownerService.tracker().inFlight(stack.bucketKey));
            assertEquals("the drained coordinator's unused follow-up grant deregisters it", 0, ownerService.waiterCount(stack.bucketKey));
        });
    }

    // A transport for the owner node after a restart. It has the same persistent node id, so the ring gives it the same
    // buckets, under a new ephemeral id, so it is a new incarnation.
    private MockTransportService newRestartedOwnerTransport() {
        return new MockTransportService(
            Settings.EMPTY,
            MockTransportService.newMockTransport(Settings.EMPTY, Version.CURRENT, threadPool),
            threadPool,
            TransportService.NOOP_TRANSPORT_INTERCEPTOR,
            boundAddress -> new DiscoveryNode(
                "restarted-owner",
                ownerNode.getId(),
                boundAddress.publishAddress(),
                Collections.emptyMap(),
                ownerNode.getRoles(),
                Version.CURRENT
            ),
            null,
            Collections.emptySet(),
            NoopTracer.INSTANCE
        );
    }

    // Stubs clusterService's applied state. The state is an argument, so its own mocks are stubbed before this stubbing
    // starts (Mockito rejects stubbing nested inside another).
    private static void applyState(ClusterService clusterService, ClusterState state) {
        when(clusterService.state()).thenReturn(state);
    }

    // The owner's applied node set, which holds itself plus others.
    private DiscoveryNodes ownerView(DiscoveryNode... others) {
        DiscoveryNodes.Builder builder = DiscoveryNodes.builder().add(ownerNode).localNodeId(ownerNode.getId());
        for (DiscoveryNode other : others) {
            builder.add(other);
        }
        return builder.build();
    }

    private static boolean wasDenied(CapturingListener listener) {
        return isDenial(listener.failure.get());
    }

    // A denied acquire for remoteKey that registers this coordinator as a waiter at the owner.
    private void denyAndRegister() throws InterruptedException {
        CapturingListener denial = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, NO_SUCH_TASK, false, true, denial);
        denial.await();
        assertTrue(wasDenied(denial));
    }

    // A queueing acquire for remoteKey, as this coordinator sends it for a retained request.
    private AcquirePermitRequest queueingAcquire(String permitId, int sharedLimit) {
        return queueingAcquire(coordinatorNode, permitId, sharedLimit);
    }

    // A queueing acquire for remoteKey, as coordinator sends it for a retained request.
    private AcquirePermitRequest queueingAcquire(DiscoveryNode coordinator, String permitId, int sharedLimit) {
        return new AcquirePermitRequest(
            remoteKey,
            sharedLimit,
            permitId,
            PERMIT_TTL_NANOS,
            coordinator.getEphemeralId(),
            NO_SUCH_TASK,
            true
        );
    }

    // Holds every GRANT the owner sends to coordinator. Running a held entry delivers its GRANT, and the owner then applies
    // the reply as usual.
    private List<CheckedRunnable<Exception>> holdGrantsTo(MockTransportService coordinator) {
        final List<CheckedRunnable<Exception>> held = new CopyOnWriteArrayList<>();
        ownerTransport.addSendBehavior(coordinator, (connection, requestId, action, request, options) -> {
            if (GRANT_ACTION_NAME.equals(action)) {
                held.add(() -> connection.sendRequest(requestId, action, request, options));
                return;
            }
            connection.sendRequest(requestId, action, request, options);
        });
        return held;
    }

    // Starts a second coordinator the owner can reach, for tests where two coordinators wait on one bucket. The owner and
    // both coordinators apply one membership, remoteKey is chosen again so that every ring maps it to the owner, and the
    // owner's applied state holds the bucket's group at a shared_limit of 1. The caller closes its transport.
    private SecondCoordinator joinSecondCoordinator() {
        final MockTransportService transport = MockTransportService.createNewService(
            Settings.EMPTY,
            Version.CURRENT,
            threadPool,
            NoopTracer.INSTANCE
        );
        transport.start();
        transport.acceptIncomingRequests();
        final DiscoveryNode node = transport.getLocalDiscoNode();
        final ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.localNode()).thenReturn(node);
        final WorkloadGroupSharedThrottleService service = newService(clusterService, transport, GENEROUS_ACQUIRE_TIMEOUT);
        ownerTransport.connectToNode(node);
        transport.connectToNode(ownerNode);
        final DiscoveryNodes ownerNodes = DiscoveryNodes.builder()
            .add(ownerNode)
            .add(coordinatorNode)
            .add(node)
            .localNodeId(ownerNode.getId())
            .build();
        deliverNodes(ownerService, ownerNodes);
        deliverNodes(coordinatorService, DiscoveryNodes.builder(ownerNodes).localNodeId(coordinatorNode.getId()).build());
        deliverNodes(service, DiscoveryNodes.builder(ownerNodes).localNodeId(node.getId()).build());
        remoteKey = findKeyOwnedBy(ownerNode, ownerService, coordinatorService, service);
        applyState(ownerClusterService, stateWithGroup(ownerNodes));
        return new SecondCoordinator(transport, node, service);
    }

    private record SecondCoordinator(MockTransportService transport, DiscoveryNode node, WorkloadGroupSharedThrottleService service) {
    }

    // A non-queueing acquire for remoteKey from a coordinator that is not this test's coordinator.
    private AcquirePermitRequest otherCoordinatorAcquire(String permitId, int sharedLimit) {
        return new AcquirePermitRequest(remoteKey, sharedLimit, permitId, PERMIT_TTL_NANOS, "other-coordinator", NO_SUCH_TASK, false);
    }

    /** Takes the bucket's only shared slot on the owner so the next acquire is denied at the source. */
    private void fillOwnerToLimit() {
        fillOwnerToLimit(remoteKey);
    }

    // The owner applies the release of the permit fillOwnerToLimit took, as that holder's RELEASE would reach it.
    private void releaseHolder() {
        releaseHolder(remoteKey);
    }

    private void releaseHolder(String bucketKey) {
        ownerService.handleRelease(new ReleasePermitRequest(bucketKey, "pre"));
    }

    // A queueing acquire for remoteKey on the owner itself, which denies it and registers itself as a waiter. The local
    // owner answers inline.
    private void registerOwnerAsWaiter(int sharedLimit) {
        CapturingListener denial = new CapturingListener();
        ownerService.acquireAsync(remoteKey, sharedLimit, NO_SUCH_TASK, false, true, denial);
        assertTrue("the local owner answers inline with a denial", wasDenied(denial));
    }

    private void fillOwnerToLimit(String bucketKey) {
        assertTrue(tryAcquire(ownerService.tracker(), bucketKey, 1, "pre", PERMIT_TTL_NANOS, "other-coordinator"));
        assertEquals(1, ownerService.tracker().inFlight(bucketKey));
    }

    /** The owner applies a cluster state holding itself plus {@code others} (the coordinator, or nothing), and no group. */
    private void ownerSees(DiscoveryNode... others) {
        ownerApplies(clusterState(ownerView(others), Map.of()));
    }

    /**
     * As {@link #ownerSees}, but the state also holds the bucket's workload group so the owner can resolve
     * {@code shared_limit} from its own state. The release path needs it, since it drives owner-push only for a
     * resolvable limit.
     */
    private void ownerSeesWithGroup(DiscoveryNode... others) {
        ownerApplies(stateWithGroup(ownerView(others)));
    }

    // The owner applies state as the cluster applier does. It becomes the applied state, and then the owner's listener sees
    // its membership, which is where the owner looks up the coordinator processes it registers as waiters.
    private void ownerApplies(ClusterState state) {
        applyState(ownerClusterService, state);
        deliverNodes(ownerService, state.nodes());
    }

    private ClusterState stateWithGroup(DiscoveryNodes nodes) {
        return stateWithGroup(nodes, 1);
    }

    private ClusterState stateWithGroup(DiscoveryNodes nodes, int sharedLimit) {
        return stateWithGroup(nodes, remoteKey, sharedLimit);
    }

    private static ClusterState stateWithGroup(DiscoveryNodes nodes, String bucketKey, int sharedLimit) {
        return stateWithGroup(nodes, bucketKey, sharedLimit, Settings.EMPTY);
    }

    // A state with nodes and the workload group of bucketKey at the given shared_limit and queue settings.
    private static ClusterState stateWithGroup(DiscoveryNodes nodes, String bucketKey, int sharedLimit, Settings queue) {
        final String groupId = WorkloadGroupService.groupIdOf(bucketKey);
        return clusterState(nodes, Map.of(groupId, sharedLimitGroup(groupId, sharedLimit, queue)));
    }

    private static void assertOnSearchThread(CapturingListener listener) {
        assertTrue(
            "remote outcome must be delivered on the search pool, was [" + listener.thread.get() + "]",
            listener.thread.get().contains("[" + ThreadPool.Names.SEARCH + "]")
        );
    }

    private static void assertNotOnSearchThread(CapturingListener listener) {
        assertFalse(
            "outcome must be delivered inline, not on the search pool, was [" + listener.thread.get() + "]",
            listener.thread.get().contains("[" + ThreadPool.Names.SEARCH + "]")
        );
    }

    /** Captures the outcome of an async acquire, distinguishing onResponse(null) from an unfired listener via a latch. */
    private static class CapturingListener implements ActionListener<Releasable> {
        final CountDownLatch latch = new CountDownLatch(1);
        final AtomicReference<Releasable> response = new AtomicReference<>();
        final AtomicReference<Exception> failure = new AtomicReference<>();
        final AtomicBoolean responded = new AtomicBoolean(false);
        final AtomicReference<String> thread = new AtomicReference<>();
        final AtomicInteger invocations = new AtomicInteger();

        @Override
        public void onResponse(Releasable releasable) {
            invocations.incrementAndGet();
            thread.set(Thread.currentThread().getName());
            response.set(releasable);
            responded.set(true);
            latch.countDown();
        }

        @Override
        public void onFailure(Exception e) {
            invocations.incrementAndGet();
            thread.set(Thread.currentThread().getName());
            failure.set(e);
            latch.countDown();
        }

        void await() throws InterruptedException {
            assertTrue("listener was not invoked within the timeout", latch.await(10, TimeUnit.SECONDS));
        }
    }
}
