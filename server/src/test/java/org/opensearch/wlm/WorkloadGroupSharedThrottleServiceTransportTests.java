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
import org.opensearch.action.ActionListenerResponseHandler;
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
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.core.transport.TransportResponse;
import org.opensearch.search.backpressure.trackers.NodeDuressTrackers;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.tasks.Task;
import org.opensearch.tasks.TaskCancellationService;
import org.opensearch.telemetry.tracing.noop.NoopTracer;
import org.opensearch.test.MockLogAppender;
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
import org.opensearch.transport.TransportRequestHandler;
import org.opensearch.transport.TransportRequestOptions;
import org.opensearch.transport.TransportResponseHandler;
import org.opensearch.transport.TransportService;
import org.opensearch.wlm.MutableWorkloadGroupFragment.ResiliencyMode;
import org.opensearch.wlm.SharedThrottleTestPermits.TestHolder;
import org.opensearch.wlm.SharedThrottleTracker.TicketOutcome;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.AcquirePermitRequest;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.AcquirePermitResponse;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.ReleasePermitRequest;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.TaskCheckRequest;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.Timings;
import org.opensearch.wlm.cancellation.WorkloadGroupTaskCancellationService;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

import static org.opensearch.wlm.SharedThrottleTestPermits.NOT_ADMITTED;
import static org.opensearch.wlm.SharedThrottleTestPermits.NO_SUCH_TASK;
import static org.opensearch.wlm.SharedThrottleTestPermits.clusterState;
import static org.opensearch.wlm.SharedThrottleTestPermits.groupBucketKey;
import static org.opensearch.wlm.SharedThrottleTestPermits.holdRequest;
import static org.opensearch.wlm.SharedThrottleTestPermits.race;
import static org.opensearch.wlm.SharedThrottleTestPermits.request;
import static org.opensearch.wlm.SharedThrottleTestPermits.sharedLimitGroup;
import static org.opensearch.wlm.SharedThrottleTestPermits.tryAcquire;
import static org.opensearch.wlm.SharedThrottleTestPermits.wireQueue;
import static org.opensearch.wlm.SharedThrottleTestPermits.workloadGroup;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.ACQUIRE_ACTION_NAME;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.CHECK_TASKS_ACTION_NAME;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.HOLD_REPLY_TIMEOUT;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.RELEASE_ACTION_NAME;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Exercises the cross-node (remote owner) acquire/release path of {@link WorkloadGroupSharedThrottleService} over two
 * real {@link MockTransportService}s, since {@code TransportService#sendRequest} is final and cannot be mocked.
 */
public class WorkloadGroupSharedThrottleServiceTransportTests extends OpenSearchTestCase {

    // Far above any CI stall, so the grant/deny assertions never race the production 200ms acquire timeout.
    private static final TimeValue GENEROUS_ACQUIRE_TIMEOUT = TimeValue.timeValueSeconds(30);

    private ThreadPool threadPool;
    private MockTransportService coordinatorTransport;
    private MockTransportService ownerTransport;

    private ClusterService coordinatorClusterService;
    private ClusterService ownerClusterService;

    private WorkloadGroupSharedThrottleService coordinatorService;
    private WorkloadGroupSharedThrottleService ownerService;

    private DiscoveryNode ownerNode;
    private DiscoveryNode coordinatorNode;
    private AtomicLong ownerClock;

    // A bucket key whose ring owner is the remote (owner) node, forcing the coordinator down the transport path.
    private String remoteKey;

    // The last probe's response handler a coordinator sent, captured by its transport interceptor.
    private final AtomicReference<WorkloadGroupSharedThrottleService.RemoteAcquire> sentAcquire = new AtomicReference<>();
    // Counted down once the owner has applied a CHECK_TASKS reply or failure; see expectTaskChecks.
    private final AtomicReference<CountDownLatch> checkRepliesHandled = new AtomicReference<>(new CountDownLatch(0));
    // Counted down once the setUp coordinator has applied a RELEASE's reply or failure (see expectReleaseReplies).
    private final AtomicReference<CountDownLatch> releaseRepliesHandled = new AtomicReference<>(new CountDownLatch(0));
    // Wraps the response handler of each acquire the setUp coordinator sends, probe or ticket, from the next send on.
    private final AtomicReference<UnaryOperator<TransportResponseHandler<AcquirePermitResponse>>> acquireHandlerWrapper =
        new AtomicReference<>(UnaryOperator.identity());
    // The transports of the PeerNodes a test started, closed in tearDown.
    private final List<Closeable> peerTransports = new CopyOnWriteArrayList<>();

    @Override
    public void setUp() throws Exception {
        super.setUp();
        threadPool = new TestThreadPool(getClass().getName());

        // Two real transports. Default node roles include DATA at Version.CURRENT (>= WorkloadGroupThrottleSettings.MIN_SUPPORTED_VERSION),
        // so both nodes are eligible ring owners.
        coordinatorTransport = newTransport(captureAcquires());
        ownerTransport = newTransport(countOwnerReplies());
        coordinatorTransport.start();
        coordinatorTransport.acceptIncomingRequests();
        ownerTransport.start();
        ownerTransport.acceptIncomingRequests();
        // A held acquire is a cancellable task, which a closed channel cancels through this service, as Node installs it.
        coordinatorTransport.getTaskManager().setTaskCancellationService(new TaskCancellationService(coordinatorTransport));
        ownerTransport.getTaskManager().setTaskCancellationService(new TaskCancellationService(ownerTransport));
        coordinatorTransport.connectToNode(ownerTransport.getLocalDiscoNode());
        ownerTransport.connectToNode(coordinatorTransport.getLocalDiscoNode());

        coordinatorNode = coordinatorTransport.getLocalDiscoNode();
        ownerNode = ownerTransport.getLocalDiscoNode();

        coordinatorClusterService = mock(ClusterService.class);
        when(coordinatorClusterService.localNode()).thenReturn(coordinatorNode);
        ownerClusterService = mock(ClusterService.class);
        when(ownerClusterService.localNode()).thenReturn(ownerNode);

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
        DiscoveryNodes bothNodes = coordinatorView(ownerNode);
        // Each node's applied state holds both nodes and no workload group until a test applies one.
        applyState(coordinatorClusterService, clusterState(bothNodes, Map.of()));
        applyState(ownerClusterService, clusterState(DiscoveryNodes.builder(bothNodes).localNodeId(ownerNode.getId()).build(), Map.of()));
        // The ring change below schedules a pass on GENERIC that reads each node's queue when it runs, to send tickets to the
        // buckets' new owners. Wait for both here, so neither can run after a test has wired in a real queue and ticket that
        // test's parked requests.
        final CountDownLatch ringChangePassesRan = new CountDownLatch(2);
        for (WorkloadGroupSharedThrottleService service : List.of(coordinatorService, ownerService)) {
            final WorkloadGroupQueueService standIn = wireQueue(service, (bucketKey, permit) -> NOT_ADMITTED);
            when(standIn.bucketKeysWithWaiting()).thenAnswer(invocation -> {
                ringChangePassesRan.countDown();
                return Set.of();
            });
        }
        deliverNodes(coordinatorService, bothNodes);
        deliverNodes(ownerService, bothNodes);
        assertTrue("the ring changes' passes must run before the test", ringChangePassesRan.await(10, TimeUnit.SECONDS));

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

    // Records each probe's response handler (the service's RemoteAcquire, passed through unwrapped) as it is sent, wraps
    // every acquire's handler with acquireHandlerWrapper, and counts down releaseRepliesHandled after a RELEASE's reply.
    private TransportInterceptor captureAcquires() {
        final TransportInterceptor releaseReplies = afterRepliesTo(
            Map.of(RELEASE_ACTION_NAME, () -> releaseRepliesHandled.get().countDown())
        );
        return new TransportInterceptor() {
            @Override
            public AsyncSender interceptSender(AsyncSender delegate) {
                final AsyncSender sender = releaseReplies.interceptSender(delegate);
                return new AsyncSender() {
                    @Override
                    public <T extends TransportResponse> void sendRequest(
                        Transport.Connection connection,
                        String action,
                        TransportRequest request,
                        TransportRequestOptions options,
                        TransportResponseHandler<T> handler
                    ) {
                        if (WorkloadGroupSharedThrottleService.ACQUIRE_ACTION_NAME.equals(action) == false) {
                            sender.sendRequest(connection, action, request, options, handler);
                            return;
                        }
                        if (handler instanceof WorkloadGroupSharedThrottleService.RemoteAcquire acquire) {
                            sentAcquire.set(acquire);
                        }
                        sender.sendRequest(connection, action, request, options, wrapAcquireHandler(handler));
                    }
                };
            }
        };
    }

    // An acquire's handler handles AcquirePermitResponse, whatever type the transport's generic signature names.
    @SuppressWarnings("unchecked")
    private <T extends TransportResponse> TransportResponseHandler<T> wrapAcquireHandler(TransportResponseHandler<T> handler) {
        final TransportResponseHandler<AcquirePermitResponse> acquire = (TransportResponseHandler<AcquirePermitResponse>) handler;
        return (TransportResponseHandler<T>) acquireHandlerWrapper.get().apply(acquire);
    }

    // Counts down checkRepliesHandled after the owner's CHECK_TASKS handler has applied a reply or a failure.
    private TransportInterceptor countOwnerReplies() {
        return afterRepliesTo(Map.of(CHECK_TASKS_ACTION_NAME, () -> checkRepliesHandled.get().countDown()));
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
        return groupBucketKey(findGroup("bucket-", bucketKey -> isOwnedByAll(bucketKey, owner, services)));
    }

    // As findKeyOwnedBy, for a workload group whose whole-group bucket (see groupBucketKey) every service maps to owner.
    private static String findGroupOwnedBy(DiscoveryNode owner, WorkloadGroupSharedThrottleService... services) {
        return findGroup("queued-group-", bucketKey -> isOwnedByAll(bucketKey, owner, services));
    }

    // The first group id of prefix followed by a number whose whole-group bucket key matches.
    private static String findGroup(String prefix, Predicate<String> matches) {
        for (int i = 0; i < 10000; i++) {
            if (matches.test(groupBucketKey(prefix + i))) {
                return prefix + i;
            }
        }
        throw new AssertionError("no group " + prefix + "N has a matching bucket");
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
        for (Closeable peer : peerTransports) {
            peer.close();
        }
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
            WorkloadGroupSharedThrottleService.ACQUIRE_ACTION_NAME,
            WorkloadGroupSharedThrottleService.RELEASE_ACTION_NAME,
            WorkloadGroupSharedThrottleService.CHECK_TASKS_ACTION_NAME
        )) {
            RequestHandlerRegistry<? extends TransportRequest> handler = ownerTransport.getRequestHandler(action);
            assertNotNull("handler must be registered for " + action, handler);
            assertFalse(action + " must not trip the in-flight circuit breaker", handler.canTripCircuitBreaker());
        }
        // A held acquire arrives on the same acquire handler. Its task is cancellable, so a closed channel or _tasks/_cancel
        // ends the hold, and it cancels no children. A probe's task is not cancellable.
        final Task held = holdRequest(remoteKey, 1, "held", coordinatorNode).createTask(
            1,
            "transport",
            ACQUIRE_ACTION_NAME,
            TaskId.EMPTY_TASK_ID,
            Map.of()
        );
        assertTrue(held instanceof CancellableTask);
        assertFalse(((CancellableTask) held).shouldCancelChildrenOnCancellation());
        final AcquirePermitRequest probe = request(remoteKey, 1, "probe", PERMIT_TTL_NANOS, coordinatorNode.getEphemeralId(), NO_SUCH_TASK);
        assertFalse(probe.createTask(2, "transport", ACQUIRE_ACTION_NAME, TaskId.EMPTY_TASK_ID, Map.of()) instanceof CancellableTask);
    }

    /**
     * Happy path across nodes: the coordinator asks the remote owner for a permit, the owner grants it over the wire,
     * and closing the returned {@link Releasable} sends the fire-and-forget RELEASE RPC that drains the owner's tracker.
     */
    public void testRemoteAcquireGrantedThenReleaseRoundTrips() throws Exception {
        CapturingListener listener = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, SharedThrottleTestPermits.NO_SUCH_TASK, false, listener);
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
            ownerClock.set(WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS - 1);
            ownerService.tracker().sweepExpired();
            CapturingListener overflow = new CapturingListener();
            coordinatorService.acquireAsync(remoteKey, 1, task.getId(), false, overflow);
            overflow.await();
            assertTrue(WorkloadGroupSharedThrottleService.isDenial(overflow.failure.get()));
            assertEquals("fresh permits require no liveness RPC", 0, checks.get());
            permit.close();
            assertBusy(() -> assertEquals(0, ownerService.tracker().inFlight(remoteKey)));
            ownerClock.set(WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS);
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
            ownerClock.set(WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS);
            ownerService.tracker().sweepExpired();
            awaitChecks(applied);
            assertEquals(1, checks.get());
            assertEquals(1, ownerService.tracker().inFlight(remoteKey));
            CapturingListener overflow = new CapturingListener();
            coordinatorService.acquireAsync(remoteKey, 1, task.getId(), false, overflow);
            overflow.await();
            assertTrue(
                "the active expired search still occupies its slot",
                WorkloadGroupSharedThrottleService.isDenial(overflow.failure.get())
            );

            ownerClock.set(2 * WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS - 1);
            ownerService.tracker().sweepExpired();
            assertEquals("renewal uses the original five-minute TTL", 1, checks.get());
            coordinatorTransport.getTaskManager().unregister(task);
            applied = expectTaskChecks(1);
            ownerClock.set(2 * WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS);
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
            if (WorkloadGroupSharedThrottleService.CHECK_TASKS_ACTION_NAME.equals(action)) {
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
                ownerService.handleRelease(new ReleasePermitRequest("batch-" + i, "permit-" + i));
            }
        } finally {
            coordinatorTransport.getTaskManager().unregister(task);
        }
    }

    public void testExpiredChecksSplitAtTheBatchLimit() throws Exception {
        List<Integer> sizes = new CopyOnWriteArrayList<>();
        ownerTransport.addSendBehavior(coordinatorTransport, (connection, requestId, action, request, options) -> {
            if (WorkloadGroupSharedThrottleService.CHECK_TASKS_ACTION_NAME.equals(action)) {
                sizes.add(((TaskCheckRequest) request).taskIds.length);
            }
            connection.sendRequest(requestId, action, request, options);
        });
        Task task = registerSearchTask();
        int permits = WorkloadGroupSharedThrottleService.MAX_TASKS_PER_CHECK + 1;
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
            assertEquals(List.of(1, WorkloadGroupSharedThrottleService.MAX_TASKS_PER_CHECK), sizes.stream().sorted().toList());
            assertEquals(permits, ownerService.tracker().inFlight(remoteKey));
        } finally {
            ownerService.tracker().releaseAllFrom(Set.of(coordinatorNode.getEphemeralId()), new ArrayList<>());
            coordinatorTransport.getTaskManager().unregister(task);
        }
    }

    public void testFailedCheckUsesShortTtlAndRecoveryRestoresFullTtl() throws Exception {
        AtomicBoolean failChecks = new AtomicBoolean(true);
        AtomicInteger checks = new AtomicInteger();
        ownerTransport.addSendBehavior(coordinatorTransport, (connection, requestId, action, request, options) -> {
            if (WorkloadGroupSharedThrottleService.CHECK_TASKS_ACTION_NAME.equals(action)) {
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
            long expiry = WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS;
            ownerClock.set(expiry);
            ownerService.tracker().sweepExpired();
            awaitChecks(applied);
            assertEquals(1, ownerService.tracker().inFlight(remoteKey));
            ownerClock.set(expiry + WorkloadGroupSharedThrottleService.FAILED_CHECK_TTL.nanos() - 1);
            ownerService.tracker().sweepExpired();
            assertEquals("failed checks do not trigger continuous retries", 1, checks.get());
            failChecks.set(false);
            applied = expectTaskChecks(1);
            ownerClock.set(expiry + WorkloadGroupSharedThrottleService.FAILED_CHECK_TTL.nanos());
            ownerService.tracker().sweepExpired();
            awaitChecks(applied);
            assertEquals("retry occurs after thirty seconds, not another five minutes", 2, checks.get());
            ownerClock.addAndGet(WorkloadGroupSharedThrottleService.FAILED_CHECK_TTL.nanos());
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
            ownerClock.set(WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS);
            ownerService.tracker().sweepExpired();
            assertTrue("the sweep must collect the expired permit", ownerService.tracker().pruneScanCount() > scansBefore);
            // A disconnected coordinator gets no RPC; the drain extends the permit directly, clearing its pending mark.
            assertBusy(() -> assertEquals("task checks were not applied", 0, ownerService.tracker().pendingChecks()));
            assertEquals(1, ownerService.tracker().inFlight(remoteKey));
            ownerTransport.connectToNode(coordinatorNode);
            CountDownLatch applied = expectTaskChecks(1);
            ownerClock.addAndGet(WorkloadGroupSharedThrottleService.FAILED_CHECK_TTL.nanos());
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
        coordinatorTransport.addRequestHandlingBehavior(
            WorkloadGroupSharedThrottleService.CHECK_TASKS_ACTION_NAME,
            (handler, request, channel, transportTask) -> {
                heldCheck.set(() -> handler.messageReceived(request, channel, transportTask));
                received.countDown();
            }
        );
        Task task = registerSearchTask();
        Releasable permit = null;
        try {
            permit = acquireTrackedPermit(task);
            CountDownLatch applied = expectTaskChecks(1);
            ownerClock.set(WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS);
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
            ownerClock.set(WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS);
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

    public void testGrantedPermitIsReleasedToTheGrantingOwnerWhenTheCoordinatorAppliesAnOwnerChangeFirst() throws Exception {
        // A joining node takes the bucket. A ticket and a probe were granted before the coordinator applied the join, and the
        // granting owner applies it before the admitted searches end, so their releases must reach that owner as a former
        // owner, which still holds their records.
        final DiscoveryNode joining = new DiscoveryNode(
            "joining",
            "joining",
            buildNewFakeTransportAddress(),
            Map.of(),
            Set.of(DiscoveryNodeRole.DATA_ROLE),
            Version.CURRENT
        );
        final DiscoveryNodes beforeJoin = coordinatorView(ownerNode);
        final DiscoveryNodes afterJoin = DiscoveryNodes.builder(beforeJoin).add(joining).build();
        final String groupId = findGroupMovingTo(joining, afterJoin);
        final CoordinatorStack stack = new CoordinatorStack(coordinatorService, coordinatorClusterService, beforeJoin, groupId);
        applyState(ownerClusterService, stateWithGroup(ownerView(coordinatorNode), stack.bucketKey, 1, Settings.EMPTY));
        final CapturingListener parked = stack.parkBehindTheHolder();
        releaseHolder(stack.bucketKey);
        final Releasable admitted = parked.awaitGranted();
        final Releasable probe = probe(coordinatorService, stack.bucketKey, 2).awaitGranted();
        assertEquals(2, ownerService.tracker().inFlight(stack.bucketKey));

        deliverNodes(coordinatorService, beforeJoin, afterJoin);
        assertEquals(joining, coordinatorService.ring().ownerFor(stack.bucketKey).orElseThrow());
        deliverNodes(ownerService, viewOf(afterJoin, ownerNode));
        assertBusy(() -> assertEquals(joining, ownerService.ring().ownerFor(stack.bucketKey).orElseThrow()));
        assertEquals(
            "the granting owner no longer owns the bucket but still counts the admitted searches",
            2,
            ownerService.tracker().inFlight(stack.bucketKey)
        );

        admitted.close();
        probe.close();
        assertBusy(() -> assertEquals("both releases reached the former owner", 0, ownerService.tracker().inFlight(stack.bucketKey)));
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
            if (WorkloadGroupSharedThrottleService.CHECK_TASKS_ACTION_NAME.equals(action)) {
                checks.incrementAndGet();
            }
            connection.sendRequest(requestId, action, request, options);
        });
        return checks;
    }

    // Expects count RELEASE round trips (reply or failure) to be applied by the setUp coordinator.
    private CountDownLatch expectReleaseReplies(int count) {
        CountDownLatch applied = new CountDownLatch(count);
        releaseRepliesHandled.set(applied);
        return applied;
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

    /**
     * A coordinator that leaves the cluster never releases what it holds; the owner purges its permits on the node
     * removal instead of pinning the slots until the TTL.
     */
    public void testOwnerPurgesPermitsOfDepartedCoordinator() throws Exception {
        CapturingListener listener = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, SharedThrottleTestPermits.NO_SUCH_TASK, false, listener);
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
        assertTrue(
            tryAcquire(
                ownerService.tracker(),
                remoteKey,
                1,
                "pre",
                WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS,
                "filler-coordinator"
            )
        );
        assertEquals(1, ownerService.tracker().inFlight(remoteKey));

        CapturingListener listener = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, SharedThrottleTestPermits.NO_SUCH_TASK, false, listener);
        listener.await();

        assertFalse("denied acquire must not invoke onResponse", listener.responded.get());
        assertTrue("must be the shared-limit denial marker", WorkloadGroupSharedThrottleService.isDenial(listener.failure.get()));
        assertNotOnSearchThread(listener);
        assertTrue(
            "denial must be an OpenSearchRejectedExecutionException (429), was: " + listener.failure.get(),
            listener.failure.get() instanceof OpenSearchRejectedExecutionException
        );
        assertEquals("a probe is never held", 0, ownerService.heldTickets(remoteKey));
    }

    /** A caller that proceeds on denial (MONITOR) continues the search from the callback, so it gets it on the search pool. */
    public void testRemoteDenialForCallerThatProceedsIsDeliveredOnSearch() throws Exception {
        assertTrue(
            tryAcquire(
                ownerService.tracker(),
                remoteKey,
                1,
                "pre",
                WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS,
                "filler-coordinator"
            )
        );

        CapturingListener listener = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, SharedThrottleTestPermits.NO_SUCH_TASK, true, listener);
        listener.await();

        assertTrue("must be the shared-limit denial marker", WorkloadGroupSharedThrottleService.isDenial(listener.failure.get()));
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
        coordinatorService.acquireAsync(remoteKey, 1, SharedThrottleTestPermits.NO_SUCH_TASK, false, listener);
        listener.await();

        assertFalse("a not_owner reply must not admit", listener.responded.get());
        assertTrue(
            "a not_owner reply must report the shared tier unavailable, was: " + listener.failure.get(),
            WorkloadGroupSharedThrottleService.isUnavailable(listener.failure.get())
        );
        assertEquals("the former owner must not have recorded a permit", 0, ownerService.tracker().inFlight(remoteKey));
        assertNotOnSearchThread(listener);
    }

    /**
     * An acquire that fails at send time fails closed through {@code handleException} (the owner stays connected, so the
     * {@code nodeConnected} pre-check passes). No release is sent or deferred, since this coordinator has not yet seen the
     * owner keep tombstones.
     */
    public void testUnavailableWhenOwnerTransportFails() throws Exception {
        assertTrue(
            "precondition: owner must be connected so we exercise the send path, not the pre-check",
            coordinatorTransport.nodeConnected(ownerNode)
        );
        AtomicInteger releasesSent = new AtomicInteger();
        coordinatorTransport.addSendBehavior(ownerTransport, (connection, requestId, action, request, options) -> {
            if (WorkloadGroupSharedThrottleService.ACQUIRE_ACTION_NAME.equals(action)) {
                // Simulate the send blowing up; TransportService routes this to the handler's handleException.
                throw new ConnectTransportException(connection.getNode(), "simulated acquire send failure");
            }
            if (WorkloadGroupSharedThrottleService.RELEASE_ACTION_NAME.equals(action)) {
                releasesSent.incrementAndGet();
            }
            connection.sendRequest(requestId, action, request, options);
        });

        CapturingListener listener = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, SharedThrottleTestPermits.NO_SUCH_TASK, false, listener);
        listener.await();

        assertFalse("a transport error must not admit the request", listener.responded.get());
        assertTrue(
            "a transport error must report the shared tier unavailable, was: " + listener.failure.get(),
            WorkloadGroupSharedThrottleService.isUnavailable(listener.failure.get())
        );
        assertEquals("listener must be notified exactly once", 1, listener.invocations.get());
        // handleException decides on any release before it notifies the listener, so this is already final.
        assertEquals("no release goes to an owner not yet known to keep tombstones", 0, releasesSent.get());
        assertEquals("nor is one deferred", 0, coordinatorService.pendingReleaseCount());
        assertEquals(0, ownerService.tracker().inFlight(remoteKey));
    }

    /**
     * The owner records the grant but answers with an error, so the coordinator gets a {@code RemoteTransportException}.
     * The owner provably processed the acquire, so the coordinator reports the shared tier unavailable once and releases
     * the permit (ordered after the grant) instead of leaving it to the TTL.
     */
    public void testRemoteErrorAfterOwnerGrantedReleasesThePermit() throws Exception {
        AtomicReference<TransportResponse> recordedReply = new AtomicReference<>();
        ownerTransport.addRequestHandlingBehavior(
            WorkloadGroupSharedThrottleService.ACQUIRE_ACTION_NAME,
            (handler, request, channel, task) -> {
                handler.messageReceived(
                    request,
                    new TestTransportChannel(ActionListener.wrap(recordedReply::set, e -> fail("the owner handler must not fail: " + e))),
                    task
                );
                channel.sendResponse(new IllegalStateException("simulated failure after the grant was recorded"));
            }
        );

        CapturingListener listener = new CapturingListener();
        coordinatorService.acquireAsync(remoteKey, 1, SharedThrottleTestPermits.NO_SUCH_TASK, false, listener);
        listener.await();

        assertTrue(
            "the owner must have granted (and recorded) the acquire",
            ((WorkloadGroupSharedThrottleService.AcquirePermitResponse) recordedReply.get()).granted
        );
        assertFalse("a remote error must not admit the request", listener.responded.get());
        assertTrue(
            "a remote error must report the shared tier unavailable, was: " + listener.failure.get(),
            WorkloadGroupSharedThrottleService.isUnavailable(listener.failure.get())
        );
        assertBusy(() -> assertEquals("the recorded grant must be released", 0, ownerService.tracker().inFlight(remoteKey)));
        assertEquals("listener must be notified exactly once", 1, listener.invocations.get());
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
                if (WorkloadGroupSharedThrottleService.ACQUIRE_ACTION_NAME.equals(action)) {
                    acquireSwallowed.set(true); // never delivered, never answered
                    return;
                }
                if (WorkloadGroupSharedThrottleService.RELEASE_ACTION_NAME.equals(action)) {
                    releasesSent.incrementAndGet();
                }
                connection.sendRequest(requestId, action, request, options);
            });

            CapturingListener listener = new CapturingListener();
            service.acquireAsync(key, 1, SharedThrottleTestPermits.NO_SUCH_TASK, false, listener);
            listener.await();

            assertTrue("the ACQUIRE must have been sent (and swallowed)", acquireSwallowed.get());
            assertFalse("a timeout must not admit the request", listener.responded.get());
            assertTrue(
                "a timeout must report the shared tier unavailable, was: " + listener.failure.get(),
                WorkloadGroupSharedThrottleService.isUnavailable(listener.failure.get())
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
            ownerTransport.addRequestHandlingBehavior(
                WorkloadGroupSharedThrottleService.ACQUIRE_ACTION_NAME,
                (handler, request, channel, task) -> {
                    heldAcquire.set(() -> {
                        handler.messageReceived(request, channel, task);
                        acquireProcessed.set(true);
                    });
                    acquireArrived.countDown();
                }
            );
            ownerTransport.addRequestHandlingBehavior(
                WorkloadGroupSharedThrottleService.RELEASE_ACTION_NAME,
                (handler, request, channel, task) -> {
                    if (acquireProcessed.get() == false) {
                        releasesBeforeAcquire.incrementAndGet();
                    }
                    handler.messageReceived(request, channel, task);
                }
            );

            CapturingListener listener = new CapturingListener();
            service.acquireAsync(key, 1, SharedThrottleTestPermits.NO_SUCH_TASK, false, listener);
            listener.await();
            assertTrue(
                "the timer must report the shared tier unavailable, was: " + listener.failure.get(),
                WorkloadGroupSharedThrottleService.isUnavailable(listener.failure.get())
            );
            assertTrue("the acquire must have reached the owner", acquireArrived.await(10, TimeUnit.SECONDS));
            // The handler stays registered for the late reply, but must no longer pin the answered request's listener.
            WorkloadGroupSharedThrottleService.RemoteAcquire acquire = sentAcquire.get();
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
        coordinatorService.acquireAsync(remoteKey, 1, SharedThrottleTestPermits.NO_SUCH_TASK, false, listener);
        listener.await();
        assertNotNull("a prompt grant must be delivered, failure: " + listener.failure.get(), listener.response.get());

        WorkloadGroupSharedThrottleService.RemoteAcquire acquire = sentAcquire.get();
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
            service.acquireAsync(key, 1, SharedThrottleTestPermits.NO_SUCH_TASK, false, listener);
            listener.await();

            assertFalse("a rejected hand-off must not admit the request", listener.responded.get());
            assertTrue(
                "the pool's rejection must surface, was: " + listener.failure.get(),
                listener.failure.get() instanceof OpenSearchRejectedExecutionException
            );
            assertFalse(
                "a pool rejection is not a shared-limit denial",
                WorkloadGroupSharedThrottleService.isDenial(listener.failure.get())
            );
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
            service.acquireAsync(key, 1, SharedThrottleTestPermits.NO_SUCH_TASK, true, listener);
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
            assertTrue(
                tryAcquire(ownerService.tracker(), key, 1, "pre", WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS, "filler-coordinator")
            );
            CapturingListener listener = new CapturingListener();
            service.acquireAsync(key, 1, SharedThrottleTestPermits.NO_SUCH_TASK, true, listener);
            listener.await();

            assertTrue(
                "the denial must survive the pool rejection, was: " + listener.failure.get(),
                WorkloadGroupSharedThrottleService.isDenial(listener.failure.get())
            );
            assertNotOnSearchThread(listener);
        });
    }

    /** With the search pool saturated, a denial for a caller that rejects on denial is still the denial marker. */
    public void testSaturatedSearchPoolDoesNotMaskDenial() throws Exception {
        withSaturatedSearchPool((service, key) -> {
            assertTrue(
                tryAcquire(ownerService.tracker(), key, 1, "pre", WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS, "filler-coordinator")
            );
            CapturingListener listener = new CapturingListener();
            service.acquireAsync(key, 1, SharedThrottleTestPermits.NO_SUCH_TASK, false, listener);
            listener.await();

            assertTrue(
                "a denial must not become a pool rejection, was: " + listener.failure.get(),
                WorkloadGroupSharedThrottleService.isDenial(listener.failure.get())
            );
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
        assertTrue(WorkloadGroupSharedThrottleService.isDenial(listener.failure.get()));
        assertOnSearchThread(listener);
        listener.assertSawCallerContext();
    }

    /** An ENFORCED denial is delivered inline on the response (network) thread, still with the caller's context. */
    public void testInlineDenialKeepsCallersThreadContext() throws Exception {
        fillOwner(remoteKey);
        ContextCapturingListener listener = acquireWithCallerContext(coordinatorService, remoteKey, false);
        assertTrue(WorkloadGroupSharedThrottleService.isDenial(listener.failure.get()));
        assertNotOnSearchThread(listener);
        listener.assertSawCallerContext();
    }

    /** A timed-out acquire is reported from the GENERIC timer thread, still with the caller's context. */
    public void testTimeoutKeepsCallersThreadContext() throws Exception {
        withShortTimeoutCoordinator((transport, service, key) -> {
            transport.addSendBehavior(ownerTransport, (connection, requestId, action, request, options) -> {
                if (WorkloadGroupSharedThrottleService.ACQUIRE_ACTION_NAME.equals(action) == false) {
                    connection.sendRequest(requestId, action, request, options);
                } // the ACQUIRE is swallowed so the timer decides
            });
            ContextCapturingListener listener = acquireWithCallerContext(service, key, false);
            assertTrue(WorkloadGroupSharedThrottleService.isUnavailable(listener.failure.get()));
            listener.assertSawCallerContext();
        });
    }

    private void fillOwner(String key) {
        assertTrue(
            tryAcquire(ownerService.tracker(), key, 1, "pre", WorkloadGroupSharedThrottleService.PERMIT_TTL_NANOS, "filler-coordinator")
        );
    }

    // Fills the owner's bucket with `permits` permits pre-0, pre-1 and so on, for a shared_limit of `permits`.
    private void fillOwner(String key, int permits) {
        for (int i = 0; i < permits; i++) {
            assertTrue(tryAcquire(ownerService.tracker(), key, permits, "pre-" + i, PERMIT_TTL_NANOS, "filler-coordinator"));
        }
    }

    // Calls acquireAsync under a caller context carrying a header and a transient, then restores the test thread's own
    // context before waiting, so anything the listener sees must have come from the captured caller context.
    private ContextCapturingListener acquireWithCallerContext(WorkloadGroupSharedThrottleService service, String key, boolean proceeds)
        throws InterruptedException {
        ContextCapturingListener listener = new ContextCapturingListener(threadPool.getThreadContext());
        try (ThreadContext.StoredContext ignored = threadPool.getThreadContext().stashContext()) {
            threadPool.getThreadContext().putHeader(TEST_HEADER, "caller");
            threadPool.getThreadContext().putTransient(TEST_TRANSIENT, "caller-transient");
            service.acquireAsync(key, 1, SharedThrottleTestPermits.NO_SUCH_TASK, proceeds, listener);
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

    public void testParkedRequestStaysWaitingWhenARestartedOwnerAnswersItsHoldAtOnce() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        final CapturingListener parked = stack.parkBehindTheHolder();

        // It has applied no cluster state yet, so its ring is empty, as before it applies its first state.
        final PeerNode restarted = new PeerNode("restarted-owner", ownerNode.getId(), ownerNode.getRoles(), defaultTimings());
        assertEquals("a restart keeps the persistent node id", ownerNode.getId(), restarted.node.getId());
        assertNotEquals("but is a new incarnation", ownerNode, restarted.node);
        assertTrue(tryAcquire(restarted.service.tracker(), stack.bucketKey, 1, "pre", PERMIT_TTL_NANOS, "filler-coordinator"));
        final HeldAnswers holds = countHeldAnswers(restarted.transport);

        // The old process goes away, and with it its connection.
        coordinatorTransport.disconnectFromNode(ownerNode);
        assertBusy(() -> {
            ownerService.maintain();
            assertEquals("the closed channel cancels the held ticket, which a pass removes", 0, ownerService.heldTickets(stack.bucketKey));
            assertEquals("the failed ticket's release waits for that incarnation", 1, coordinatorService.pendingReleaseCount());
        });
        assertParked(stack, parked);

        final DiscoveryNodes rejoined = coordinatorView(restarted.node);
        applyState(coordinatorClusterService, stateWithGroup(rejoined, stack.groupId, 1, queueOf(5)));
        deliverNodes(coordinatorService, rejoined);
        assertEquals(restarted.node, coordinatorService.ring().ownerFor(stack.bucketKey).orElseThrow());
        assertEquals("a departed incarnation's deferred release waits for the next pass", 1, coordinatorService.pendingReleaseCount());
        assertBusy(() -> {
            assertEquals("the ring change's ticket to the new incarnation was denied at once", 1, holds.count(TicketOutcome.DENIED));
            assertEquals("so the window backs off", 0, coordinatorService.outstandingTickets(stack.bucketKey));
        });
        coordinatorService.maintain();
        assertEquals("which drops it, since that incarnation left", 0, coordinatorService.pendingReleaseCount());
        assertEquals("an owner without its first cluster state holds nothing", 0, restarted.service.heldTickets(stack.bucketKey));
        assertParked(stack, parked);

        applyState(restarted.clusterService, stateWithGroup(rejoined, stack.bucketKey, 1, Settings.EMPTY));
        deliverNodes(restarted.service, rejoined);
        assertBusy(() -> {
            stack.topUp();
            assertEquals("after the backoff the top-up's ticket waits there", 1, restarted.service.heldTickets(stack.bucketKey));
        });
        restarted.service.handleRelease(new ReleasePermitRequest(stack.bucketKey, "pre"));
        assertAdmittedBy(restarted.service, stack, parked);
    }

    // A new request whose owner is not connected parks instead of getting the unavailable 429. A pass while disconnected
    // sends nothing, and the first pass after the connection is back tickets the request, which the owner grants at once.
    public void testNewRequestParksWhileItsOwnerIsNotConnected() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        coordinatorTransport.disconnectFromNode(ownerNode);

        final CapturingListener parked = stack.admit(); // refused inline, since there is no connection to ask the owner on
        assertParked(stack, parked);
        assertEquals("nothing reached the owner", 0, ownerService.tracker().inFlight(stack.bucketKey));

        stack.topUp();
        assertParked(stack, parked);
        assertEquals(0, stack.sharedService.outstandingTickets(stack.bucketKey));

        coordinatorTransport.connectToNode(ownerNode);
        stack.topUp();
        assertAdmittedByTheOwner(stack, parked);
    }

    // The owner grants the probe but its reply is lost, so the request parks while that grant holds the only slot. No answer
    // came, and this coordinator has not yet seen that the owner keeps tombstones, so no release follows. The request's
    // ticket then waits behind the lost grant. Its task is WAITING, so the grant's expiry check reports it inactive, and the
    // freed slot pops the ticket.
    public void testParkedRequestDoesNotKeepItsLostGrantAlive() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        final CountDownLatch grantedUnanswered = new CountDownLatch(1);
        final AtomicReference<TransportChannel> unanswered = new AtomicReference<>();
        final AtomicReference<TransportResponse> grant = new AtomicReference<>();
        ownerTransport.addRequestHandlingBehavior(ACQUIRE_ACTION_NAME, (handler, request, channel, transportTask) -> {
            handler.messageReceived(
                request,
                new TestTransportChannel(ActionListener.wrap(grant::set, e -> fail(e.toString()))),
                transportTask
            );
            unanswered.set(channel);
            grantedUnanswered.countDown();
        });
        final WorkloadGroupTask task = (WorkloadGroupTask) registerSearchTask();
        try {
            final CapturingListener parked = stack.admit(task);
            assertTrue("the acquire must reach the owner", grantedUnanswered.await(10, TimeUnit.SECONDS));
            assertTrue("the owner granted it", ((AcquirePermitResponse) grant.get()).granted);
            assertEquals("and counts it", 1, ownerService.tracker().inFlight(stack.bucketKey));

            coordinatorTransport.disconnectFromNode(ownerNode);
            awaitAcquireOutcome(stack, parked);
            assertParked(stack, parked);
            assertEquals("no release goes to an owner not yet known to keep tombstones", 0, coordinatorService.pendingReleaseCount());
            unanswered.get().sendResponse(grant.get()); // lost, since the coordinator no longer waits for it
            ownerTransport.clearAllRules();
            coordinatorTransport.connectToNode(ownerNode);

            stack.topUp();
            assertBusy(() -> assertEquals(1, ownerService.heldTickets(stack.bucketKey)));
            assertParked(stack, parked);
            assertEquals(1, ownerService.tracker().inFlight(stack.bucketKey));

            final CountDownLatch checked = expectTaskChecks(1);
            ownerClock.set(PERMIT_TTL_NANOS);
            ownerService.tracker().sweepExpired();
            awaitChecks(checked);
            assertAdmittedByTheOwner(stack, parked);
        } finally {
            coordinatorTransport.getTaskManager().unregister(task);
        }
    }

    // A ticket serves no single search, so it is sent without the parked request's headers, not even the X-Opaque-Id a stash
    // keeps, and the owner's held task carries none. That holds for the refill that the first ticket's answer sends too. The
    // probe before it keeps the caller's context, as any acquire does. The owner answers a held ticket in an empty context,
    // so the answer carries nothing of the request whose release freed the slot, not even its X-Opaque-Id. The ticket's
    // grant admits the parked search on a transport thread, but the search resumes in its submitter's context, with its own
    // headers and transients such as an authenticated user.
    public void testTicketsAreSentWithoutRequestHeadersAndAdmitInTheSubmittersContext() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        fillOwner(stack.bucketKey);
        final ThreadContext threadContext = threadPool.getThreadContext();
        final AtomicReference<String> probeHeader = new AtomicReference<>();
        final AtomicReference<String> probeOpaqueId = new AtomicReference<>();
        final List<String> ticketHeaders = new CopyOnWriteArrayList<>();
        final List<String> ticketOpaqueIds = new CopyOnWriteArrayList<>();
        final List<String> answerHeaders = new CopyOnWriteArrayList<>();
        final List<String> answerOpaqueIds = new CopyOnWriteArrayList<>();
        final List<Map<String, List<String>>> answerResponseHeaders = new CopyOnWriteArrayList<>();
        ownerTransport.addRequestHandlingBehavior(ACQUIRE_ACTION_NAME, (handler, request, channel, task) -> {
            if (((AcquirePermitRequest) request).hold == false) {
                probeHeader.set(threadContext.getHeader(TEST_HEADER));
                probeOpaqueId.set(threadContext.getHeader(Task.X_OPAQUE_ID));
                handler.messageReceived(request, channel, task);
                return;
            }
            ticketHeaders.add(String.valueOf(threadContext.getHeader(TEST_HEADER)));
            ticketOpaqueIds.add(String.valueOf(threadContext.getHeader(Task.X_OPAQUE_ID)));
            // The context the held answer is sent in, which the wire carries to the coordinator.
            handler.messageReceived(request, new DelegatingChannel(channel) {
                @Override
                public void sendResponse(TransportResponse response) throws IOException {
                    answerHeaders.add(String.valueOf(threadContext.getHeader(TEST_HEADER)));
                    answerOpaqueIds.add(String.valueOf(threadContext.getHeader(Task.X_OPAQUE_ID)));
                    answerResponseHeaders.add(threadContext.getResponseHeaders());
                    super.sendResponse(response);
                }
            }, task);
        });
        final ContextCapturingListener parked = new ContextCapturingListener(threadContext);
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader(TEST_HEADER, "caller");
            threadContext.putHeader(Task.X_OPAQUE_ID, "caller-opaque-id");
            threadContext.putTransient(TEST_TRANSIENT, "caller-transient");
            stack.admit(stack.newSearchTask(), parked);
        }
        awaitAcquireOutcome(stack, parked);
        assertParked(stack, parked);
        assertBusy(() -> assertEquals(1, ownerService.heldTickets(stack.bucketKey)));
        assertEquals("the probe carries the caller's headers", "caller", probeHeader.get());
        assertEquals("caller-opaque-id", probeOpaqueId.get());
        // A second request joins behind the first without a ticket of its own, from its own submitter's context.
        awaitTicketed(stack, 1);
        final ContextCapturingListener second = new ContextCapturingListener(threadContext);
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader(TEST_HEADER, "caller");
            threadContext.putTransient(TEST_TRANSIENT, "caller-transient");
            stack.admit(stack.newSearchTask(), second);
        }
        assertEquals(2, stack.waiting());

        // The holder's release reaches the owner in another request's context, and its pop answers the ticket.
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader(TEST_HEADER, "owner");
            threadContext.putHeader(Task.X_OPAQUE_ID, "freeing-opaque-id");
            threadContext.putTransient(TEST_TRANSIENT, "owner-transient");
            threadContext.addResponseHeader("test-response", "owner");
            releaseHolder(stack.bucketKey);
        }
        assertEquals("the answer carries no header of the freeing request", List.of("null"), answerHeaders);
        assertEquals("not even its X-Opaque-Id", List.of("null"), answerOpaqueIds);
        assertEquals("and none of its response headers", List.of(Map.of()), answerResponseHeaders);
        parked.await();
        assertNotNull("the ticket's grant must admit the request, failure: " + parked.failure.get(), parked.response.get());
        parked.assertSawCallerContext();
        // The grant's refill came from the first ticket's answer, for the second request.
        assertBusy(() -> assertEquals(2, ticketOpaqueIds.size()));
        assertEquals("neither ticket carries a request header", List.of("null", "null"), ticketHeaders);
        assertEquals("nor the first request's X-Opaque-Id", List.of("null", "null"), ticketOpaqueIds);

        parked.response.get().close();
        second.await();
        assertNotNull("the refill admits the second request, failure: " + second.failure.get(), second.response.get());
        second.assertSawCallerContext();
        second.response.get().close();
        assertBusy(() -> {
            assertEquals(0, ownerService.tracker().inFlight(stack.bucketKey));
            assertEquals(0, stack.sharedService.outstandingTickets(stack.bucketKey));
        });
    }

    // The owner answers a held ticket expired once its hold deadline passes, and keeps its place in the FIFO for the
    // re-attach grace. The coordinator sends it again with the same permit id, and it re-attaches in place, ahead of a ticket
    // that arrived after it, although this owner handles the re-send late, within the grace.
    public void testHeldAcquireExpiresAndTheReattachKeepsItsPlace() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        final HeldAnswers answers = new HeldAnswers();
        final Set<String> seen = ConcurrentHashMap.newKeySet();
        final BlockingQueue<CheckedRunnable<Exception>> resends = new LinkedBlockingQueue<>();
        onHeldAcquires(ownerTransport, (handler, hold, channel, task) -> {
            final TransportChannel recorded = answers.record(channel);
            if (seen.add(hold.permitId)) {
                handler.messageReceived(hold, recorded, task);
            } else {
                // A re-send, which this slow owner handles only when the test lets it.
                resends.add(() -> handler.messageReceived(hold, recorded, task));
            }
        });
        final CapturingListener parked = stack.parkBehindTheHolder();
        final String ticket = ownerService.tracker().fifoOrder(stack.bucketKey).get(0);
        // A ticket of another coordinator, which the owner node plays, arrives after it. It never expires.
        final TestHolder later = TestHolder.local("later");
        ownerService.handleHold(holdRequest(stack.bucketKey, 1, "later", ownerNode), later);
        assertEquals(List.of(ticket, "later"), ownerService.tracker().fifoOrder(stack.bucketKey));

        // The ticket arrived at owner time 0, so its deadline has passed at HOLD_DEADLINE.
        ownerClock.set(WorkloadGroupSharedThrottleService.HOLD_DEADLINE.nanos());
        ownerService.maintain();
        assertEquals("the ticket expired", 1, answers.count(TicketOutcome.EXPIRED));
        assertEquals(1, ownerService.heldTickets(stack.bucketKey));
        assertEquals("but keeps its place", List.of(ticket, "later"), ownerService.tracker().fifoOrder(stack.bucketKey));
        assertBusy(() -> assertEquals("the coordinator sent it again", 1, resends.size()));

        // The owner handles the re-send only after another pass, still within the grace.
        ownerClock.addAndGet(WorkloadGroupSharedThrottleService.REATTACH_GRACE.nanos() - 1);
        ownerService.maintain();
        resends.take().run();
        assertEquals("it re-attached in place", List.of(ticket, "later"), ownerService.tracker().fifoOrder(stack.bucketKey));
        assertEquals(2, ownerService.heldTickets(stack.bucketKey));
        assertParked(stack, parked);

        releaseHolder(stack.bucketKey);
        parked.await();
        assertNotNull("the re-attached ticket is popped first, failure: " + parked.failure.get(), parked.response.get());
        assertEquals("the later ticket still waits", List.of(), later.outcomes);
        assertEquals(1, answers.count(TicketOutcome.GRANTED));
        parked.response.get().close();
        assertBusy(() -> assertEquals(List.of(TicketOutcome.GRANTED), later.outcomes));
        answers.assertEveryHoldAnsweredOnce();
    }

    // A closed connection cancels the held acquires that came on it, and the next maintenance pass removes their tickets and
    // answers them, so their tasks unregister. The coordinator sees its tickets fail, keeps their releases for later and
    // keeps its requests waiting. A held acquire whose task is cancelled before the owner holds it waits for that pass too.
    public void testClosedConnectionDropsHeldTicketsAndUnregistersTheirTasks() throws Exception {
        final PeerNode peer = new PeerNode("coordinator-with-a-clock", Set.of(), defaultTimings());
        final CoordinatorStack stack = peerStackOnTheRemoteOwner(peer, 8, 5);
        fillOwner(stack.bucketKey, 8);
        final CapturingListener first = stack.admit();
        awaitAcquireOutcome(stack, first);
        final CapturingListener second = stack.admit();
        assertBusy(() -> {
            assertEquals(2, stack.waiting());
            assertEquals("k is 2 for a shared_limit of 8", 2, ownerService.heldTickets(stack.bucketKey));
            assertEquals(2, heldAcquireTasks(ownerTransport).size());
        });

        peer.transport.disconnectFromNode(ownerNode);
        assertBusy(() -> assertEquals("the coordinator keeps both releases for later", 2, peer.service.pendingReleaseCount()));
        assertBusy(() -> {
            ownerService.maintain();
            assertEquals("the pass removed both cancelled tickets", 0, ownerService.heldTickets(stack.bucketKey));
            assertEquals("and their tasks unregistered", List.of(), heldAcquireTasks(ownerTransport));
        });
        assertEquals(2, stack.waiting());
        assertEquals(0, first.invocations.get() + second.invocations.get());

        // The task of each next held acquire is cancelled before the owner sees it.
        final HeldAnswers answers = new HeldAnswers();
        onHeldAcquires(ownerTransport, (handler, hold, channel, task) -> {
            ((CancellableTask) task).cancel("cancelled before the owner holds it");
            handler.messageReceived(hold, answers.record(channel), task);
        });
        peer.transport.connectToNode(ownerNode);
        peer.clock.addAndGet(Timings.DEFAULT.retryBackoffCap().nanos());
        stack.topUp(); // sends the kept releases and, with the backoff over, two new tickets
        assertEquals(0, peer.service.pendingReleaseCount());
        assertBusy(() -> assertEquals("both wait unanswered", 2, ownerService.heldTickets(stack.bucketKey)));
        assertEquals(2, answers.held());
        assertEquals(0, answers.answered());
        ownerService.maintain();
        assertEquals("the pass answered each cancelled", 2, answers.count(TicketOutcome.CANCELLED));
        assertEquals(0, ownerService.heldTickets(stack.bucketKey));
        assertBusy(() -> {
            assertEquals(0, peer.service.outstandingTickets(stack.bucketKey));
            assertEquals(List.of(), heldAcquireTasks(ownerTransport));
        });
        answers.assertEveryHoldAnsweredOnce();
        assertEquals(2, stack.waiting());
    }

    // A node joins and takes the bucket. The former owner applies the join first and answers its held ticket not_owner. Once
    // the coordinator applies the join too, it sends a fresh ticket to the new owner, whose free slot admits the request.
    public void testOwnershipLossAnswersHeldTicketsNotOwnerAndTheCoordinatorResends() throws Exception {
        final MovingBucket move = movingBucket();
        final PeerNode newOwner = move.newOwner();
        final CoordinatorStack stack = new CoordinatorStack(coordinatorService, coordinatorClusterService, move.before(), move.groupId());
        applyState(ownerClusterService, stateWithGroup(ownerView(coordinatorNode), stack.bucketKey, 1, Settings.EMPTY));
        final HeldAnswers answers = countHeldAnswers();
        final CapturingListener parked = stack.parkBehindTheHolder();

        final DiscoveryNodes newOwnerView = viewOf(move.after(), newOwner.node);
        nodeApplies(newOwner.service, newOwner.clusterService, stateWithGroup(newOwnerView, stack.bucketKey, 1, Settings.EMPTY));
        ownerApplies(stateWithGroup(viewOf(move.after(), ownerNode), stack.bucketKey, 1, Settings.EMPTY));
        assertBusy(() -> assertEquals(1, answers.count(TicketOutcome.NOT_OWNER)));
        assertEquals(0, ownerService.heldTickets(stack.bucketKey));
        assertBusy(() -> assertEquals(0, coordinatorService.outstandingTickets(stack.bucketKey)));
        assertParked(stack, parked);

        // The coordinator applies the join, and its ticket to the new owner is granted at once.
        applyState(coordinatorClusterService, stateWithGroup(move.after(), move.groupId(), 1, queueOf(5)));
        deliverNodes(coordinatorService, move.before(), move.after());
        assertAdmittedBy(newOwner.service, stack, parked);
        assertEquals("the former owner keeps only its own record", 1, ownerService.tracker().inFlight(stack.bucketKey));
        answers.assertEveryHoldAnsweredOnce();
    }

    // An operator cancels a held acquire on the owner, as _tasks/_cancel does. Its task names the group and the coordinator.
    // The ticket stays held, and its task listed, until the next maintenance pass answers it cancelled. The coordinator then
    // backs off and sends a new ticket, and its request keeps waiting until a slot frees.
    public void testCancellingAHeldAcquireOnTheOwnerMakesTheCoordinatorResend() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        final HeldAnswers answers = countHeldAnswers();
        final CapturingListener parked = stack.parkBehindTheHolder();
        final CancellableTask held = heldAcquireTasks(ownerTransport).get(0);
        assertEquals(
            "held shared throttle acquire for workload group ["
                + stack.groupId
                + "] from coordinator with ephemeral id ["
                + coordinatorNode.getEphemeralId()
                + "]",
            held.getDescription()
        );

        final CountDownLatch cancelled = new CountDownLatch(1);
        ownerTransport.getTaskManager().cancelTaskAndDescendants(held, "by user request", false, ActionListener.wrap(cancelled::countDown));
        assertTrue(cancelled.await(10, TimeUnit.SECONDS));
        assertEquals("the cancelled ticket stays held until the next pass", 1, ownerService.heldTickets(stack.bucketKey));
        assertEquals("and its task is still listed", List.of(held), heldAcquireTasks(ownerTransport));
        assertEquals(0, answers.answered());

        ownerService.maintain();
        assertEquals("the pass answered it cancelled", 1, answers.count(TicketOutcome.CANCELLED));
        assertEquals(0, ownerService.heldTickets(stack.bucketKey));
        assertEquals("which unregistered its task", List.of(), heldAcquireTasks(ownerTransport));
        assertBusy(
            () -> assertEquals("the coordinator dropped the cancelled ticket", 0, coordinatorService.outstandingTickets(stack.bucketKey))
        );
        assertParked(stack, parked);

        assertBusy(() -> {
            stack.topUp();
            assertEquals("after the backoff the coordinator sends a new ticket", 1, ownerService.heldTickets(stack.bucketKey));
        });
        assertEquals(2, answers.held());
        releaseHolder(stack.bucketKey);
        assertAdmittedByTheOwner(stack, parked);
        answers.assertEveryHoldAnsweredOnce();
    }

    // Two coordinators each keep one ticket for a bucket with a shared_limit of 1, and each has two requests waiting. A
    // grant's refill joins the back of the owner's FIFO, behind the other coordinator's ticket, so freed slots alternate
    // between the coordinators.
    public void testHeldTicketsAlternateFreedSlotsAcrossCoordinators() throws Exception {
        final PeerNode peer = new PeerNode("second-coordinator", Set.of(), defaultTimings());
        final CoordinatorStack second = peerStackOnTheRemoteOwner(peer, 1, 5);
        final DiscoveryNodes bothNodes = coordinatorView(ownerNode);
        final CoordinatorStack first = new CoordinatorStack(coordinatorService, coordinatorClusterService, bothNodes, second.groupId);
        fillOwner(first.bucketKey);
        final CapturingListener firstOldest = first.admit();
        assertBusy(() -> assertEquals(1, ownerService.heldTickets(first.bucketKey)));
        final CapturingListener firstNewest = first.admit();
        assertBusy(() -> assertEquals(2, first.waiting()));
        final CapturingListener secondOldest = second.admit();
        assertBusy(() -> assertEquals(2, ownerService.heldTickets(first.bucketKey)));
        final CapturingListener secondNewest = second.admit();
        assertBusy(() -> assertEquals(2, second.waiting()));

        releaseHolder(first.bucketKey);
        awaitAdmittedWhileOthersWait(firstOldest, firstNewest, secondOldest, secondNewest);
        assertBusy(
            () -> assertEquals(
                "the first coordinator's refill waits behind the second's ticket",
                2,
                ownerService.heldTickets(first.bucketKey)
            )
        );
        firstOldest.response.get().close();
        awaitAdmittedWhileOthersWait(secondOldest, firstNewest, secondNewest);
        assertBusy(() -> assertEquals(2, ownerService.heldTickets(first.bucketKey)));
        secondOldest.response.get().close();
        awaitAdmittedWhileOthersWait(firstNewest, secondNewest);
        firstNewest.response.get().close();
        awaitAdmittedWhileOthersWait(secondNewest);
        secondNewest.response.get().close();
        assertBusy(() -> {
            assertEquals(0, ownerService.tracker().inFlight(first.bucketKey));
            assertEquals(0, ownerService.heldTickets(first.bucketKey));
        });
    }

    // Waits until admitted is admitted, and asserts that the others still wait.
    private static void awaitAdmittedWhileOthersWait(CapturingListener admitted, CapturingListener... waiting) throws Exception {
        admitted.await();
        assertNotNull("admitted, failure: " + admitted.failure.get(), admitted.response.get());
        for (CapturingListener request : waiting) {
            assertEquals("another request is admitted first", 0, request.invocations.get());
        }
    }

    // The owner pops a ticket as the coordinator's connection closes, so the grant never reaches the coordinator. The permit
    // stays counted, so the bucket admits no one else, until the coordinator, which saw its ticket fail, releases the id once
    // it is connected again.
    public void testGrantedAnswerThatCannotBeSentKeepsThePermitCountedUntilReleased() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        onHeldAcquires(ownerTransport, (handler, hold, channel, task) -> handler.messageReceived(hold, new DelegatingChannel(channel) {
            @Override
            public void sendResponse(TransportResponse response) throws IOException {
                if (((AcquirePermitResponse) response).granted) {
                    coordinatorTransport.disconnectFromNode(ownerNode); // the connection closes as the pop answers
                }
                super.sendResponse(response);
            }
        }, task));
        final CapturingListener parked = stack.parkBehindTheHolder();

        releaseHolder(stack.bucketKey);
        assertEquals("the popped ticket's permit is counted", 1, ownerService.tracker().inFlight(stack.bucketKey));
        final String popped = ownerService.tracker().bucketState(stack.bucketKey).permits().keySet().iterator().next();
        assertBusy(() -> assertEquals("the coordinator keeps the ticket's release for later", 1, coordinatorService.pendingReleaseCount()));
        assertParked(stack, parked);
        final AcquirePermitRequest otherProbe = request(stack.bucketKey, 1, "other", PERMIT_TTL_NANOS, "other-coordinator", NO_SUCH_TASK);
        assertFalse("the bucket admits no one else", ownerService.handleAcquire(otherProbe).granted);
        assertEquals(1, ownerService.tracker().inFlight(stack.bucketKey));

        ownerTransport.clearAllRules();
        coordinatorTransport.connectToNode(ownerNode);
        stack.topUp();
        // A ticket that the same pass sends once the backoff ended can take the freed slot at once, so this checks the id.
        assertBusy(() -> {
            final SharedThrottleTracker.BucketState state = ownerService.tracker().bucketState(stack.bucketKey);
            assertFalse("the kept release freed the popped permit", state != null && state.permits().containsKey(popped));
        });
        // After the backoff the request is ticketed again, and the free slot admits it.
        assertBusy(() -> {
            stack.topUp();
            assertEquals(1, parked.invocations.get());
        });
        assertAdmittedByTheOwner(stack, parked);
    }

    // The owner pops a ticket, but its answer reaches the coordinator only after the ticket's transport timeout, as from a
    // stalled owner. The coordinator deferred the release of the id at the timeout, and its next pass sends it, which frees
    // the popped permit. The transport drops the late answer, so it admits nothing. The request keeps waiting, and a fresh
    // ticket admits it.
    public void testTicketTimeoutReleasesThePermitAndDropsTheLateAnswer() throws Exception {
        final PeerNode peer = new PeerNode("short-timeout-coordinator", Set.of(), shortTicketTimeout());
        final CoordinatorStack stack = peerStackOnTheRemoteOwner(peer, 1, 5);
        final AtomicReference<CheckedRunnable<IOException>> lateGrant = new AtomicReference<>();
        final AtomicBoolean firstHold = new AtomicBoolean(true);
        onHeldAcquires(ownerTransport, (handler, hold, channel, task) -> {
            if (firstHold.compareAndSet(true, false) == false) {
                handler.messageReceived(hold, channel, task);
                return;
            }
            handler.messageReceived(hold, holdingBackGrant(channel, lateGrant), task);
            // The slot frees as soon as the owner holds the ticket, well within the ticket's timeout, and the pop answers it.
            releaseHolder(stack.bucketKey);
        });
        fillOwner(stack.bucketKey);
        final CapturingListener parked = stack.admit();
        assertBusy(() -> assertNotNull("the owner popped the ticket and holds its grant back", lateGrant.get()));
        assertBusy(() -> {
            assertEquals("the timed-out ticket's release waits for the next pass", 1, peer.service.pendingReleaseCount());
            assertEquals("and the window backs off", 0, peer.service.outstandingTickets(stack.bucketKey));
        });
        assertEquals("so the popped permit is still counted", 1, ownerService.tracker().inFlight(stack.bucketKey));
        peer.service.maintain();
        assertBusy(() -> assertEquals("the pass's release freed the popped permit", 0, ownerService.tracker().inFlight(stack.bucketKey)));
        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(TransportService.class))) {
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation(
                    "late answer",
                    TransportService.class.getCanonicalName(),
                    Level.WARN,
                    "Received response for a request that has timed out*"
                )
            );
            lateGrant.get().run();
            assertBusy(appender::assertAllExpectationsMatched);
        }
        assertParked(stack, parked);

        // A fresh ticket's grant races the short ticket timeout too, so the top-up repeats until a grant is applied.
        assertBusy(() -> {
            peer.clock.addAndGet(Timings.DEFAULT.retryBackoffCap().nanos());
            stack.topUp();
            assertEquals(1, parked.invocations.get());
        });
        assertAdmittedByTheOwner(stack, parked);
    }

    // Every way a held acquire can end races on one ticket. They are the pop of a freed slot, its hold deadline, a release
    // of its id, the cancellation of its task with the pass that applies it, the purge of its coordinator and the owner's loss
    // of the bucket. Whichever takes the ticket answers it, so each held acquire is answered exactly once and its task
    // unregisters. Each iteration races one pair or runs it in one order or the other, the second after the first was
    // answered, so the second always finds the ticket taken. The pairs cycle through every pair but the purge with the loss,
    // which the cluster applier never runs at once. A second answer would trip the holder's exactly-once assertion on the
    // thread that delivers it.
    public void testEveryHeldAcquireIsAnsweredOnceWhenRemovalsRace() throws Exception {
        ownerSeesWithGroup(coordinatorNode);
        final HeldAnswers answers = new HeldAnswers();
        final Map<String, CancellableTask> heldTasks = new ConcurrentHashMap<>();
        ownerTransport.addRequestHandlingBehavior(ACQUIRE_ACTION_NAME, (handler, request, channel, task) -> {
            heldTasks.put(((AcquirePermitRequest) request).permitId, (CancellableTask) task);
            handler.messageReceived(request, answers.record(channel), task);
        });
        final DiscoveryNodes bothNodes = ownerView(coordinatorNode);
        final DiscoveryNodes withoutCoordinator = ownerView();
        final DiscoveryNodes withoutOwner = DiscoveryNodes.builder().add(coordinatorNode).localNodeId(ownerNode.getId()).build();
        final List<String> removals = List.of("pop", "deadline", "release", "cancel", "purge", "loss");
        final List<List<String>> pairs = new ArrayList<>();
        for (int i = 0; i < removals.size(); i++) {
            for (int j = i + 1; j < removals.size(); j++) {
                if (removals.get(i).equals("purge") == false || removals.get(j).equals("loss") == false) {
                    pairs.add(List.of(removals.get(i), removals.get(j)));
                }
            }
        }
        for (int iteration = 0; iteration < 200; iteration++) {
            final List<String> pair = pairs.get(iteration % pairs.size());
            final String filler = "filler-" + iteration;
            final String ticket = "ticket-" + iteration;
            assertTrue(tryAcquire(ownerService.tracker(), remoteKey, 1, filler, PERMIT_TTL_NANOS, "filler-coordinator"));
            final CountDownLatch answered = new CountDownLatch(1);
            coordinatorTransport.sendRequest(
                ownerNode,
                ACQUIRE_ACTION_NAME,
                holdRequest(remoteKey, 1, ticket, coordinatorNode),
                TransportRequestOptions.builder().withTimeout(WorkloadGroupSharedThrottleService.HOLD_REPLY_TIMEOUT).build(),
                new ActionListenerResponseHandler<>(ActionListener.wrap(answered::countDown), AcquirePermitResponse::new)
            );
            assertBusy(() -> assertEquals(1, ownerService.heldTickets(remoteKey)));
            final CancellableTask task = heldTasks.get(ticket);
            final Map<String, Runnable> removal = Map.of("pop", () -> releaseHolder(remoteKey, filler), "deadline", () -> {
                ownerClock.addAndGet(WorkloadGroupSharedThrottleService.HOLD_DEADLINE.nanos());
                ownerService.maintain();
            }, "release", () -> releaseHolder(remoteKey, ticket), "cancel", () -> {
                ownerTransport.getTaskManager().cancel(task, "cancelled by the race", () -> {});
                ownerService.maintain();
            },
                "purge",
                () -> deliverNodes(ownerService, bothNodes, withoutCoordinator),
                "loss",
                () -> deliverNodes(ownerService, bothNodes, withoutOwner)
            );
            final int order = (iteration / pairs.size()) % 3;
            final Runnable first = removal.get(pair.get(order == 2 ? 1 : 0));
            final Runnable second = removal.get(pair.get(order == 2 ? 0 : 1));
            if (order == 0) {
                race(iteration, first, second);
            } else {
                first.run();
                assertTrue("the ticket of iteration " + iteration + " " + pair + " is answered", answered.await(10, TimeUnit.SECONDS));
                second.run();
            }
            assertTrue("the ticket of iteration " + iteration + " " + pair + " is answered", answered.await(10, TimeUnit.SECONDS));
            assertBusy(() -> assertEquals("its task unregistered", List.of(), heldAcquireTasks(ownerTransport)));

            // Back to a bucket this owner owns, with the coordinator a member, and nothing left of this iteration.
            if (pair.contains("purge")) {
                deliverNodes(ownerService, withoutCoordinator, bothNodes);
            }
            if (pair.contains("loss")) {
                deliverNodes(ownerService, withoutOwner, bothNodes);
            }
            releaseHolder(remoteKey, ticket);
            releaseHolder(remoteKey, filler);
            assertBusy(() -> {
                assertEquals(0, ownerService.tracker().inFlight(remoteKey));
                assertEquals(List.of(), ownerService.tracker().fifoOrder(remoteKey));
            });
        }
        answers.assertEveryHoldAnsweredOnce();
    }

    // While the connection is down a search's release fails without the owner's answer, and the owner grants a probe whose
    // reply is lost with the connection. The coordinator has seen this owner keep tombstones, so it keeps both releases and
    // sends them once the owner is connected again, within one maintenance pass, rather than leaving the slots to the expiry
    // check. A release the owner answered with an error is never sent again, since the owner processed it.
    public void testFailedReleaseIsRetriedOnceTheOwnerIsConnectedAgain() throws Exception {
        final List<TransportRequest> releasesSent = sentToOwner(RELEASE_ACTION_NAME, request -> true);
        final Releasable granted = probe(coordinatorService, remoteKey, 2).awaitGranted();
        final CountDownLatch decided = new CountDownLatch(1);
        final AtomicReference<CheckedRunnable<IOException>> lostReply = new AtomicReference<>();
        ownerTransport.addRequestHandlingBehavior(ACQUIRE_ACTION_NAME, (handler, request, channel, task) -> {
            final AtomicReference<TransportResponse> verdict = new AtomicReference<>();
            handler.messageReceived(request, new TestTransportChannel(ActionListener.wrap(verdict::set, e -> fail(e.toString()))), task);
            lostReply.set(() -> channel.sendResponse(verdict.get()));
            decided.countDown();
        });
        final CapturingListener lost = probe(coordinatorService, remoteKey, 2);
        assertTrue(decided.await(10, TimeUnit.SECONDS));
        assertEquals("the owner granted both", 2, ownerService.tracker().inFlight(remoteKey));

        coordinatorTransport.disconnectFromNode(ownerNode);
        lost.await();
        assertTrue(
            "no answer came, so the shared tier was unavailable",
            WorkloadGroupSharedThrottleService.isUnavailable(lost.failure.get())
        );
        granted.close();
        assertBusy(() -> assertEquals("both releases wait for the owner", 2, coordinatorService.pendingReleaseCount()));
        lostReply.get().run(); // into the closed channel, so it is lost
        ownerTransport.clearAllRules();
        coordinatorService.maintain();
        assertEquals("nothing is sent while the owner is unreachable", 2, coordinatorService.pendingReleaseCount());
        assertEquals(0, releasesSent.size());
        assertEquals(2, ownerService.tracker().inFlight(remoteKey));

        coordinatorTransport.connectToNode(ownerNode);
        // Counts the replies of the retried releases and of the next one, so a late reply of a retried one cannot stand in
        // for the last one's.
        final CountDownLatch repliesApplied = expectReleaseReplies(3);
        coordinatorService.maintain();
        assertEquals(0, coordinatorService.pendingReleaseCount());
        assertEquals(2, releasesSent.size());
        assertBusy(() -> assertEquals("the retried releases freed both slots", 0, ownerService.tracker().inFlight(remoteKey)));

        // The owner answers the next release with an error.
        final CountDownLatch failed = new CountDownLatch(1);
        ownerTransport.addRequestHandlingBehavior(RELEASE_ACTION_NAME, (handler, request, channel, task) -> {
            channel.sendResponse(new IllegalStateException("simulated release failure"));
            failed.countDown();
        });
        probe(coordinatorService, remoteKey, 2).awaitGranted().close();
        assertTrue(failed.await(10, TimeUnit.SECONDS));
        assertTrue("the coordinator applied the owner's failure", repliesApplied.await(10, TimeUnit.SECONDS));
        assertEquals(3, releasesSent.size());
        coordinatorService.maintain();
        assertEquals("an answered failure is not kept", 0, coordinatorService.pendingReleaseCount());
        assertEquals("nor sent again", 3, releasesSent.size());
        assertEquals("the expiry check reclaims that permit", 1, ownerService.tracker().inFlight(remoteKey));
        ownerTransport.clearAllRules();
        ownerService.tracker().releaseAllFrom(Set.of(coordinatorNode.getEphemeralId()), new ArrayList<>());
    }

    // A kept release older than the tombstone TTL is dropped rather than sent, whether its owner is still unreachable or
    // connected again, since the owner no longer refuses a stale acquire with that id. One whose send fails again without an
    // answer is kept again with its first deferral time, so it is sent once per pass while its owner is connected until
    // then. The owner's expiry check reclaims such a permit once its search ended.
    public void testDeferredReleaseOlderThanTheTombstoneTtlIsDropped() throws Exception {
        final PeerNode peer = new PeerNode("coordinator-with-a-clock", Set.of(), defaultTimings());
        final CoordinatorStack stack = peerStackOnTheRemoteOwner(peer, 2, 5);
        final List<Releasable> permits = List.of(
            probe(peer.service, stack.bucketKey, 2).awaitGranted(),
            probe(peer.service, stack.bucketKey, 2).awaitGranted()
        );
        assertEquals(2, ownerService.tracker().inFlight(stack.bucketKey));

        peer.transport.disconnectFromNode(ownerNode);
        permits.get(0).close();
        assertBusy(() -> assertEquals(1, peer.service.pendingReleaseCount()));
        peer.clock.addAndGet(WorkloadGroupSharedThrottleService.TOMBSTONE_TTL.nanos());
        peer.service.maintain();
        assertEquals("dropped while the owner is unreachable", 0, peer.service.pendingReleaseCount());

        permits.get(1).close();
        assertBusy(() -> assertEquals(1, peer.service.pendingReleaseCount()));
        // Half the TTL later the owner is connected again, but every release to it fails without an answer.
        peer.clock.addAndGet(WorkloadGroupSharedThrottleService.TOMBSTONE_TTL.nanos() / 2);
        peer.transport.connectToNode(ownerNode);
        final AtomicInteger releasesSent = new AtomicInteger();
        peer.transport.addSendBehavior(ownerTransport, (connection, requestId, action, request, options) -> {
            if (RELEASE_ACTION_NAME.equals(action)) {
                releasesSent.incrementAndGet();
                throw new ConnectTransportException(connection.getNode(), "simulated release send failure");
            }
            connection.sendRequest(requestId, action, request, options);
        });
        peer.service.maintain();
        assertBusy(() -> assertEquals("the release is kept again", 1, peer.service.pendingReleaseCount()));
        assertEquals(1, releasesSent.get());
        peer.clock.addAndGet(WorkloadGroupSharedThrottleService.TOMBSTONE_TTL.nanos() / 2);
        peer.service.maintain();
        assertEquals("and dropped at the TTL, though the owner is connected", 0, peer.service.pendingReleaseCount());
        assertEquals("not sent again", 1, releasesSent.get());
        assertEquals(2, ownerService.tracker().inFlight(stack.bucketKey));
        ownerService.tracker().releaseAllFrom(Set.of(peer.node.getEphemeralId()), new ArrayList<>());
    }

    // While the owner grants this coordinator's tickets at once, it has room, so arrivals ask it themselves and are admitted at
    // once, instead of waiting behind the coordinator's backlog for its tickets, whose round trips are slow here. Joining
    // behind would have filled the bucket's room and refused the rest with a queue-full 429. Once a ticket is granted from
    // the owner's FIFO, the owner is full again, and arrivals wait behind the backlog without asking it.
    public void testArrivalsAskTheOwnerWhileItGrantsTicketsAtOnceAndWaitBehindOnceItQueuesThem() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner(8, 3); // k = 2
        final ImmediateGrantBacklog setup = backlogAfterAnImmediateGrant(stack);
        final List<TransportRequest> probes = setup.probes();
        final BlockingQueue<CheckedRunnable<Exception>> slowTickets = setup.slowTickets();
        final List<CapturingListener> backlog = setup.backlog();
        assertEquals(2, stack.waiting());
        assertEquals("none was refused", 0, stack.queueRejections());
        assertEquals(0, stack.throttled());

        // The owner is full again, so both tickets wait in its FIFO, and the next freed slot pops one.
        for (int i = 0; i < 4; i++) {
            assertTrue(tryAcquire(ownerService.tracker(), stack.bucketKey, 8, "full-" + i, PERMIT_TTL_NANOS, "filler-coordinator"));
        }
        slowTickets.take().run();
        slowTickets.take().run();
        assertEquals(2, ownerService.heldTickets(stack.bucketKey));
        releaseHolder(stack.bucketKey, "full-0");
        backlog.get(1).await();
        assertNotNull(backlog.get(1).response.get());

        // After that grant from the FIFO, an arrival waits behind the backlog without asking the owner.
        final CapturingListener behind = stack.admit();
        assertEquals(2, stack.waiting());
        assertEquals(0, behind.invocations.get());
        assertEquals("it did not ask the owner", 4, probes.size());
    }

    // A denied probe shows the owner is full again, as a grant from its FIFO does. So once the owner fills while it was
    // granting tickets at once, the first arrival asks it and waits, and the next joins behind without asking.
    public void testDeniedProbeMakesArrivalsWaitBehindTheBacklogAgain() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner(8, 5); // k = 2
        final List<TransportRequest> probes = backlogAfterAnImmediateGrant(stack).probes();

        // The owner is full again, so the next arrival's probe is denied and it waits. The one after joins behind.
        for (int i = 0; i < 4; i++) {
            assertTrue(tryAcquire(ownerService.tracker(), stack.bucketKey, 8, "full-" + i, PERMIT_TTL_NANOS, "filler-coordinator"));
        }
        stack.admit();
        assertEquals(5, probes.size());
        assertBusy(() -> assertEquals(3, stack.waiting()));
        final CapturingListener behind = stack.admit();
        assertEquals("the denied probe made the next arrival join behind", 5, probes.size());
        assertEquals(4, stack.waiting());
        assertEquals(0, behind.invocations.get());
    }

    // The setUp owner, slow to handle tickets, holds k = 2 tickets for the stack's three waiting requests. Then it frees its
    // 8 slots and grants the first ticket at once, which admits the oldest request, and while the refill is on its way
    // three arrivals ask the owner and are admitted at once.
    private ImmediateGrantBacklog backlogAfterAnImmediateGrant(CoordinatorStack stack) throws Exception {
        final List<TransportRequest> probes = sentToOwner(ACQUIRE_ACTION_NAME, request -> isHold(request) == false);
        // The owner handles each ticket only when the test lets it, which stands in for a slow round trip.
        final BlockingQueue<CheckedRunnable<Exception>> slowTickets = new LinkedBlockingQueue<>();
        ownerTransport.addRequestHandlingBehavior(ACQUIRE_ACTION_NAME, (handler, request, channel, task) -> {
            if (((AcquirePermitRequest) request).hold) {
                slowTickets.add(() -> handler.messageReceived(request, channel, task));
            } else {
                handler.messageReceived(request, channel, task);
            }
        });
        fillOwner(stack.bucketKey, 8);
        final List<CapturingListener> backlog = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            final CapturingListener request = stack.admit();
            awaitTicketed(stack, Math.min(2, i + 1));
            backlog.add(request);
        }
        assertBusy(() -> assertEquals("k tickets are on their way", 2, slowTickets.size()));
        assertEquals("only the first request asked the owner", 1, probes.size());
        assertEquals(3, stack.waiting());

        // The owner frees every slot, so the first ticket it handles is granted at once and admits the oldest request.
        for (int i = 0; i < 8; i++) {
            releaseHolder(stack.bucketKey, "pre-" + i);
        }
        slowTickets.take().run();
        backlog.get(0).await();
        assertNotNull(backlog.get(0).response.get());
        assertBusy(() -> assertEquals("the grant's refill is on its way too", 2, slowTickets.size()));
        assertEquals(2, stack.waiting());

        // Arrivals now ask the owner and are admitted at once, though two requests still wait and their tickets are slow.
        for (int i = 0; i < 3; i++) {
            stack.admit().awaitGranted();
        }
        assertEquals(4, probes.size());
        return new ImmediateGrantBacklog(probes, slowTickets, backlog);
    }

    private record ImmediateGrantBacklog(List<TransportRequest> probes, BlockingQueue<CheckedRunnable<Exception>> slowTickets, List<
        CapturingListener> backlog) {
    }

    // A node joins and takes the bucket while this coordinator's request waits with a ticket held at the former owner, whose
    // applier lags and has not applied the join. On its own ring change the coordinator releases that ticket there, which
    // cancels it, and sends a fresh one to the new owner, whose free slot admits the request. It never waits for the former
    // owner's hold deadline.
    public void testWaitingRequestMovesToTheNewOwnerWhileTheFormerOwnerAppliesTheJoinLate() throws Exception {
        final MovingBucket move = movingBucket();
        final PeerNode newOwner = move.newOwner();
        final CoordinatorStack stack = new CoordinatorStack(coordinatorService, coordinatorClusterService, move.before(), move.groupId());
        applyState(ownerClusterService, stateWithGroup(ownerView(coordinatorNode), stack.bucketKey, 1, Settings.EMPTY));
        final HeldAnswers answers = countHeldAnswers();
        final CapturingListener parked = stack.parkBehindTheHolder();

        final DiscoveryNodes newOwnerView = viewOf(move.after(), newOwner.node);
        nodeApplies(newOwner.service, newOwner.clusterService, stateWithGroup(newOwnerView, stack.bucketKey, 1, Settings.EMPTY));
        applyState(coordinatorClusterService, stateWithGroup(move.after(), move.groupId(), 1, queueOf(5)));
        deliverNodes(coordinatorService, move.before(), move.after());

        assertAdmittedBy(newOwner.service, stack, parked);
        assertBusy(() -> assertEquals("the release cancelled the ticket at the former owner", 1, answers.count(TicketOutcome.CANCELLED)));
        assertEquals(0, ownerService.heldTickets(stack.bucketKey));
        assertEquals("the former owner never applied the join", ownerNode, ownerService.ring().ownerFor(stack.bucketKey).orElseThrow());
        assertEquals("and its clock never reached the hold deadline", 0, ownerClock.get());
        assertEquals(1, ownerService.tracker().inFlight(stack.bucketKey));
        answers.assertEveryHoldAnsweredOnce();
    }

    // The former owner pops this coordinator's ticket, and its grant is still on its way when the coordinator applies the
    // join that moved the bucket. The coordinator has seen that owner keep tombstones, so the re-home releases the ticket
    // there, which frees the popped permit. The grant that crossed the release then admits nothing, since no owner counts
    // it, and the request waits for the fresh ticket at the new owner.
    public void testGrantThatCrossesAReleasingRehomeAdmitsNothing() throws Exception {
        final MovingBucket move = movingBucket();
        final PeerNode newOwner = move.newOwner();
        final CoordinatorStack stack = new CoordinatorStack(coordinatorService, coordinatorClusterService, move.before(), move.groupId());
        applyState(ownerClusterService, stateWithGroup(ownerView(coordinatorNode), stack.bucketKey, 1, Settings.EMPTY));
        final AtomicReference<Runnable> crossingGrant = new AtomicReference<>();
        final CountDownLatch grantDelayed = new CountDownLatch(1);
        delayFirstGrantedAnswer(crossingGrant, grantDelayed);
        final CapturingListener parked = stack.parkBehindTheHolder();
        releaseHolder(stack.bucketKey);
        assertTrue("the former owner popped the ticket", grantDelayed.await(10, TimeUnit.SECONDS));
        assertEquals(1, ownerService.tracker().inFlight(stack.bucketKey));

        // The new owner's bucket is full too, so the fresh ticket waits there.
        final DiscoveryNodes newOwnerView = viewOf(move.after(), newOwner.node);
        nodeApplies(newOwner.service, newOwner.clusterService, stateWithGroup(newOwnerView, stack.bucketKey, 1, Settings.EMPTY));
        assertTrue(tryAcquire(newOwner.service.tracker(), stack.bucketKey, 1, "new-pre", PERMIT_TTL_NANOS, "filler-coordinator"));
        applyState(coordinatorClusterService, stateWithGroup(move.after(), move.groupId(), 1, queueOf(5)));
        deliverNodes(coordinatorService, move.before(), move.after());
        assertBusy(() -> {
            assertEquals("the re-home's release freed the popped permit", 0, ownerService.tracker().inFlight(stack.bucketKey));
            assertEquals("a fresh ticket waits at the new owner", 1, newOwner.service.heldTickets(stack.bucketKey));
        });

        crossingGrant.get().run();
        assertParked(stack, parked);
        assertEquals("nothing is counted at the former owner", 0, ownerService.tracker().inFlight(stack.bucketKey));
        newOwner.service.handleRelease(new ReleasePermitRequest(stack.bucketKey, "new-pre"));
        assertAdmittedBy(newOwner.service, stack, parked);
    }

    // As above, but this coordinator has seen no answer from the former owner when the re-home runs. A release could then
    // overtake the acquire at an owner without tombstones, so none is sent. The grant that crossed the re-home admits the
    // waiting request with a permit the former owner still counts, and the admitted search's release frees it there.
    public void testGrantThatCrossesARehomeWithoutAReleaseAdmitsTheWaitingRequest() throws Exception {
        final MovingBucket move = movingBucket();
        final PeerNode newOwner = move.newOwner();
        final String bucket = groupBucketKey(move.groupId());
        applyState(ownerClusterService, stateWithGroup(ownerView(coordinatorNode), bucket, 1, Settings.EMPTY));
        applyState(coordinatorClusterService, stateWithGroup(move.before(), bucket, 1, Settings.EMPTY));
        fillOwner(bucket);
        final List<TransportRequest> releasesToFormerOwner = sentToOwner(RELEASE_ACTION_NAME, request -> true);
        final AtomicReference<Runnable> crossingGrant = new AtomicReference<>();
        final CountDownLatch grantDelayed = new CountDownLatch(1);
        delayFirstGrantedAnswer(crossingGrant, grantDelayed);
        // A waiting request whose ticket is this coordinator's first message to the owner.
        final AtomicReference<Releasable> admitted = new AtomicReference<>();
        final AtomicInteger waiting = new AtomicInteger(1);
        final WorkloadGroupQueueService queue = wireQueue(coordinatorService, (key, permit) -> {
            if (admitted.compareAndSet(null, permit)) {
                waiting.set(0);
                return OptionalLong.of(42);
            }
            return NOT_ADMITTED;
        });
        when(queue.waitingCount(bucket)).thenAnswer(invocation -> waiting.get());
        coordinatorService.ensureTickets(bucket);
        assertBusy(() -> assertEquals(1, ownerService.heldTickets(bucket)));
        releaseHolder(bucket);
        assertTrue("the former owner popped the ticket", grantDelayed.await(10, TimeUnit.SECONDS));

        final DiscoveryNodes newOwnerView = viewOf(move.after(), newOwner.node);
        nodeApplies(newOwner.service, newOwner.clusterService, stateWithGroup(newOwnerView, bucket, 1, Settings.EMPTY));
        assertTrue(tryAcquire(newOwner.service.tracker(), bucket, 1, "new-pre", PERMIT_TTL_NANOS, "filler-coordinator"));
        applyState(coordinatorClusterService, stateWithGroup(move.after(), bucket, 1, Settings.EMPTY));
        deliverNodes(coordinatorService, move.before(), move.after());
        assertBusy(() -> assertEquals("a fresh ticket waits at the new owner", 1, newOwner.service.heldTickets(bucket)));
        assertEquals("the re-home sent the former owner no release", 0, releasesToFormerOwner.size());
        assertEquals("which still counts the popped permit", 1, ownerService.tracker().inFlight(bucket));

        crossingGrant.get().run();
        assertNotNull("the crossing grant admits the waiting request", admitted.get());
        assertEquals("with the permit the former owner counts", 1, ownerService.tracker().inFlight(bucket));
        admitted.get().close();
        assertBusy(() -> assertEquals("its release frees it there", 0, ownerService.tracker().inFlight(bucket)));
        assertEquals(1, releasesToFormerOwner.size());
    }

    // A bucket's owner leaves and the survivor takes it. A coordinator that applies the removal before the survivor does
    // re-homes its window at once, and the survivor, whose ring still names the leaving owner, answers the fresh ticket
    // not_owner. The window backs off once, which the survivor's later apply does not end, so the waiting request is
    // ticketed again only once the backoff has passed.
    public void testRehomedTicketThatTheNewOwnerRefusesBacksTheWindowOff() throws Exception {
        final PeerNode coordinator = new PeerNode("coordinating-only", Set.of(), defaultTimings());
        final PeerNode survivor = new PeerNode("survivor", Set.of(DiscoveryNodeRole.DATA_ROLE), defaultTimings());
        coordinator.transport.connectToNode(survivor.node);
        survivor.transport.connectToNode(coordinator.node);
        final DiscoveryNodes before = DiscoveryNodes.builder()
            .add(coordinator.node)
            .add(ownerNode)
            .add(survivor.node)
            .localNodeId(coordinator.node.getId())
            .build();
        final DiscoveryNodes after = DiscoveryNodes.builder(before).remove(ownerNode).build();
        final ThrottleOwnerSelector beforeRing = ThrottleOwnerSelector.fromDiscoveryNodes(before);
        int candidate = 0;
        while (ownerNode.equals(beforeRing.ownerFor(groupBucketKey("leaving-owner-" + candidate)).orElse(null)) == false) {
            candidate++;
        }
        final String groupId = "leaving-owner-" + candidate;
        final String bucket = groupBucketKey(groupId);
        nodeApplies(survivor.service, survivor.clusterService, stateWithGroup(viewOf(before, survivor.node), bucket, 2, Settings.EMPTY));
        ownerApplies(stateWithGroup(viewOf(before, ownerNode), bucket, 2, Settings.EMPTY));
        deliverNodes(coordinator.service, before);
        final CoordinatorStack stack = new CoordinatorStack(coordinator.service, coordinator.clusterService, before, groupId, 2, 5);
        final HeldAnswers survivorAnswers = countHeldAnswers(survivor.transport);
        fillOwner(bucket, 2);
        final CapturingListener parked = stack.admit();
        awaitAcquireOutcome(stack, parked);
        assertBusy(() -> assertEquals(1, ownerService.heldTickets(bucket)));

        applyState(coordinator.clusterService, stateWithGroup(after, groupId, 2, queueOf(5)));
        deliverNodes(coordinator.service, before, after);
        assertBusy(() -> {
            assertEquals("the survivor refused the re-homed ticket", 1, survivorAnswers.count(TicketOutcome.NOT_OWNER));
            assertEquals("and the window backs off", 0, coordinator.service.outstandingTickets(bucket));
        });
        assertParked(stack, parked);

        nodeApplies(survivor.service, survivor.clusterService, stateWithGroup(viewOf(after, survivor.node), bucket, 2, Settings.EMPTY));
        coordinator.clock.set(Timings.DEFAULT.retryBackoffBase().nanos() / 2 - 1);
        stack.topUp();
        assertParked(stack, parked);
        assertEquals("the survivor's apply does not end the backoff", 1, survivorAnswers.held());

        coordinator.clock.set(Timings.DEFAULT.retryBackoffBase().nanos());
        stack.topUp();
        parked.await();
        assertNotNull("the survivor's grant admits the request, failure: " + parked.failure.get(), parked.response.get());
        assertEquals(1, survivor.service.tracker().inFlight(bucket));
        parked.response.get().close();
        assertBusy(() -> assertEquals(0, survivor.service.tracker().inFlight(bucket)));
        survivorAnswers.assertEveryHoldAnsweredOnce();
    }

    // Delays the first granted answer the setUp coordinator receives until the test runs it, and passes every other answer
    // through.
    private void delayFirstGrantedAnswer(AtomicReference<Runnable> delayedGrant, CountDownLatch delayed) {
        wrapAcquireHandlers((response, forward) -> {
            if (response.granted && delayedGrant.compareAndSet(null, forward)) {
                delayed.countDown();
            } else {
                forward.run();
            }
        }, exp -> {});
    }

    // A latch the setUp coordinator counts down once it applied each of count expired answers.
    private CountDownLatch expectExpiries(int count) {
        final CountDownLatch expiries = new CountDownLatch(count);
        wrapAcquireHandlers((response, forward) -> {
            forward.run();
            if (response.expired) {
                expiries.countDown();
            }
        }, exp -> {});
        return expiries;
    }

    // Sees a response of an acquire the setUp coordinator sent, and passes it on with forward, or delays it.
    @FunctionalInterface
    private interface ResponseHook {
        void onResponse(AcquirePermitResponse response, Runnable forward);
    }

    // Wraps the handler of every acquire the setUp coordinator sends from now on. The hook sees each response, and
    // onException sees each failure after the handler applied it.
    private void wrapAcquireHandlers(ResponseHook hook, Consumer<TransportException> onException) {
        acquireHandlerWrapper.set(handler -> new TransportResponseHandler<>() {
            @Override
            public AcquirePermitResponse read(StreamInput in) throws IOException {
                return handler.read(in);
            }

            @Override
            public void handleResponse(AcquirePermitResponse response) {
                hook.onResponse(response, () -> handler.handleResponse(response));
            }

            @Override
            public void handleException(TransportException exp) {
                handler.handleException(exp);
                onException.accept(exp);
            }

            @Override
            public String executor() {
                return handler.executor();
            }
        });
    }

    // A window that shrank keeps its oldest tickets. A patient request's ticket heads the owner's FIFO, another
    // coordinator's waits behind it, and a later arrival's ticket waits at the tail. The arrival leaves, so the window has a
    // ticket too many when the head ticket expires. The head ticket is the one sent again, and it keeps its place, so the
    // next freed slot admits the patient request rather than going to the other coordinator.
    public void testExpiryThatTrimsAWindowKeepsItsOldestTicket() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner(8, 5); // k = 2
        fillOwner(stack.bucketKey, 8);
        final CapturingListener patient = stack.admit();
        awaitTicketed(stack, 1);
        assertBusy(() -> assertEquals(1, ownerService.heldTickets(stack.bucketKey)));
        final String head = ownerService.tracker().fifoOrder(stack.bucketKey).get(0);
        // A ticket of another coordinator, which the owner node plays. It never expires.
        final TestHolder other = TestHolder.local("other");
        ownerService.handleHold(holdRequest(stack.bucketKey, 8, "other", ownerNode), other);

        ownerClock.set(TimeValue.timeValueSeconds(10).nanos());
        final WorkloadGroupTask leavingTask = stack.newSearchTask();
        final CapturingListener leaving = stack.admit(leavingTask);
        assertBusy(() -> assertEquals(3, ownerService.heldTickets(stack.bucketKey)));
        final List<String> fifo = ownerService.tracker().fifoOrder(stack.bucketKey);
        assertEquals(List.of(head, "other"), fifo.subList(0, 2));
        leavingTask.cancel("client gone");
        leaving.await();
        assertEquals(1, stack.waiting());
        assertEquals(2, coordinatorService.outstandingTickets(stack.bucketKey));

        // Only the head ticket's deadline has passed.
        ownerClock.set(WorkloadGroupSharedThrottleService.HOLD_DEADLINE.nanos());
        ownerService.maintain();
        assertBusy(() -> {
            final SharedThrottleTracker.TicketState first = ownerService.tracker().bucketState(stack.bucketKey).fifo().get(0);
            assertEquals("the head ticket keeps its place", head, first.permitId());
            assertTrue("and is attached again", first.attached());
        });
        assertEquals(fifo, ownerService.tracker().fifoOrder(stack.bucketKey));
        releaseHolder(stack.bucketKey, "pre-0");
        patient.await();
        assertNotNull("the freed slot admits the patient request, failure: " + patient.failure.get(), patient.response.get());
        assertEquals("the other coordinator's ticket still waits", List.of(), other.outcomes);
    }

    // Four tickets wait for four requests, two of the requests leave, and all four tickets expire together. The window then
    // wants two, so exactly the two oldest are sent again and re-attach, and the window keeps two outstanding.
    public void testExpiryTrimsAWindowToTheTicketsItsWaitingRequestsWant() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner(16, 10); // k = 4
        fillOwner(stack.bucketKey, 16);
        final CountDownLatch expiries = expectExpiries(4);
        final List<String> holdSends = new CopyOnWriteArrayList<>();
        final Set<TimeValue> ticketTimeouts = ConcurrentHashMap.newKeySet();
        coordinatorTransport.addSendBehavior(ownerTransport, (connection, requestId, action, request, options) -> {
            if (ACQUIRE_ACTION_NAME.equals(action) && isHold(request)) {
                holdSends.add(((AcquirePermitRequest) request).permitId);
                ticketTimeouts.add(options.timeout());
            }
            connection.sendRequest(requestId, action, request, options);
        });
        final List<WorkloadGroupTask> tasks = new ArrayList<>();
        final List<CapturingListener> requests = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            final int held = i + 1;
            tasks.add(stack.newSearchTask());
            requests.add(stack.admit(tasks.get(i)));
            awaitTicketed(stack, held);
            // A refill sends its ticket after it leaves the window's monitor, so the owner holds each before the next is created.
            assertBusy(() -> assertEquals(held, ownerService.heldTickets(stack.bucketKey)));
        }
        for (int i = 2; i < 4; i++) {
            tasks.get(i).cancel("client gone");
            requests.get(i).await();
        }
        assertEquals(2, stack.waiting());

        ownerClock.set(WorkloadGroupSharedThrottleService.HOLD_DEADLINE.nanos());
        ownerService.maintain();
        assertTrue("the coordinator applied the four expiries", expiries.await(10, TimeUnit.SECONDS));
        assertBusy(() -> {
            assertEquals("two tickets are held again", 2, ownerService.heldTickets(stack.bucketKey));
            assertEquals("and two are outstanding", 2, coordinatorService.outstandingTickets(stack.bucketKey));
        });
        assertEquals("four tickets, then two re-sends", 6, holdSends.size());
        final List<String> created = holdSends.subList(0, 4);
        assertEquals(4, Set.copyOf(created).size());
        assertEquals("the two oldest were sent again", Set.copyOf(created.subList(0, 2)), Set.copyOf(holdSends.subList(4, 6)));
        assertEquals("a ticket's transport timeout is the hold reply timeout", Set.of(HOLD_REPLY_TIMEOUT), ticketTimeouts);
    }

    // The owner pops a ticket, but its grant never reaches the coordinator, as on a link that drops the owner's replies. A
    // ticket's permit is first checked by permit id a minute after the grant, well before its TTL. The coordinator admitted
    // nothing with it, so it reports the id unknown, and the slot frees then.
    public void testPoppedPermitWhoseGrantNeverArrivedIsFreedAtItsFirstCheck() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        final AtomicReference<CheckedRunnable<IOException>> lostGrant = new AtomicReference<>();
        onHeldAcquires(
            ownerTransport,
            (handler, hold, channel, task) -> handler.messageReceived(hold, holdingBackGrant(channel, lostGrant), task)
        );
        final List<TransportRequest> checks = recordSends(ownerTransport, coordinatorTransport, CHECK_TASKS_ACTION_NAME, request -> true);
        final CapturingListener parked = stack.parkBehindTheHolder();
        releaseHolder(stack.bucketKey);
        assertNotNull("the owner popped the ticket, and its grant is lost", lostGrant.get());
        assertEquals(1, ownerService.tracker().inFlight(stack.bucketKey));
        assertParked(stack, parked);

        ownerClock.set(WorkloadGroupSharedThrottleService.TICKET_FIRST_CHECK.nanos() - 1);
        ownerService.tracker().sweepExpired();
        assertEquals("not checked before its first check", List.of(), checks);
        final CountDownLatch applied = expectTaskChecks(1);
        ownerClock.set(WorkloadGroupSharedThrottleService.TICKET_FIRST_CHECK.nanos());
        ownerService.tracker().sweepExpired();
        awaitChecks(applied);
        assertEquals(1, checks.size());
        final String[] permitIds = ((TaskCheckRequest) checks.get(0)).permitIds;
        assertEquals("checked by permit id", 1, Arrays.stream(permitIds).filter(id -> id.isEmpty() == false).count());
        assertEquals("the undelivered grant's slot is free", 0, ownerService.tracker().inFlight(stack.bucketKey));
    }

    // A response handler can fail after it applied its answer, and the transport then reports that failure to it as a remote
    // error. A ticket's grant has then admitted a search, and a probe's grant has reached its caller, so neither handler
    // releases its permit on that error, and both permits stay counted until their searches release them.
    public void testHandlerThatFailsAfterApplyingAGrantNeverReleasesItsPermit() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        final List<TransportRequest> releasesSent = sentToOwner(RELEASE_ACTION_NAME, request -> true);
        final BlockingQueue<TransportException> reported = new LinkedBlockingQueue<>();
        wrapAcquireHandlers((response, forward) -> {
            forward.run();
            if (response.granted) {
                throw new IllegalStateException("simulated failure after the grant was applied");
            }
        }, reported::add);
        final CapturingListener parked = stack.parkBehindTheHolder();
        releaseHolder(stack.bucketKey);
        parked.await();
        assertNotNull("the ticket's grant admitted the request, failure: " + parked.failure.get(), parked.response.get());
        assertNotNull("the transport reported the failure to the ticket's handler", reported.poll(10, TimeUnit.SECONDS));
        assertEquals("which released nothing", 0, releasesSent.size());
        assertEquals(0, coordinatorService.pendingReleaseCount());
        assertEquals("so the admitted search keeps its slot", 1, ownerService.tracker().inFlight(stack.bucketKey));
        parked.response.get().close();
        assertBusy(() -> assertEquals(0, ownerService.tracker().inFlight(stack.bucketKey)));
        assertEquals(1, releasesSent.size());

        final Releasable probe = probe(coordinatorService, stack.bucketKey, 1).awaitGranted();
        assertNotNull("the transport reported the failure to the probe's handler", reported.poll(10, TimeUnit.SECONDS));
        assertEquals("which released nothing either", 1, releasesSent.size());
        assertEquals(0, coordinatorService.pendingReleaseCount());
        assertEquals(1, ownerService.tracker().inFlight(stack.bucketKey));
        probe.close();
        assertBusy(() -> assertEquals(0, ownerService.tracker().inFlight(stack.bucketKey)));
    }

    // An answer this coordinator cannot decode, here one with two outcomes, still means the owner processed the ticket. The
    // coordinator releases the ticket's id at once, which frees the grant the owner recorded, and backs off. The request keeps
    // waiting.
    public void testUndecodableTicketAnswerIsReleasedAtOnce() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        onHeldAcquires(ownerTransport, (handler, hold, channel, task) -> {
            // The slot frees just before the ticket arrives, so the owner grants it at once, but its answer is malformed.
            releaseHolder(stack.bucketKey);
            final AtomicReference<TransportResponse> verdict = new AtomicReference<>();
            handler.messageReceived(hold, new TestTransportChannel(ActionListener.wrap(verdict::set, e -> fail(e.toString()))), task);
            assertTrue(((AcquirePermitResponse) verdict.get()).granted);
            channel.sendResponse(
                new RawAcquireResponse(
                    Map.of(
                        AcquirePermitResponse.KEY_GRANTED,
                        true,
                        AcquirePermitResponse.KEY_NOT_OWNER,
                        false,
                        AcquirePermitResponse.KEY_EXPIRED,
                        true,
                        AcquirePermitResponse.KEY_CANCELLED,
                        false,
                        AcquirePermitResponse.KEY_QUEUED,
                        false
                    )
                )
            );
        });
        fillOwner(stack.bucketKey);
        final CapturingListener parked = stack.admit();
        awaitAcquireOutcome(stack, parked);
        assertBusy(() -> assertEquals("the recorded grant is released", 0, ownerService.tracker().inFlight(stack.bucketKey)));
        assertEquals("at once, not kept for later", 0, coordinatorService.pendingReleaseCount());
        assertBusy(() -> assertEquals(0, coordinatorService.outstandingTickets(stack.bucketKey)));
        assertParked(stack, parked);
    }

    // An owner that ignores hold decides a ticket as a probe, and its answer lacks the expired key that every owner holding
    // tickets writes. The coordinator then treats that owner incarnation as one that predates tickets. Such an owner checks
    // the permit by its task id, which names no search, so the grant admits nothing and is released at once, and the owner
    // gets no more tickets. The request keeps waiting, which fails closed.
    public void testOwnerThatIgnoresHoldGetsNoMoreTicketsAndItsGrantAdmitsNothing() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        final AtomicInteger holds = new AtomicInteger();
        onHeldAcquires(ownerTransport, (handler, hold, channel, task) -> {
            holds.incrementAndGet();
            // The slot is free when the ticket arrives, and the owner grants it as a probe and answers with the 3.10 keys only.
            releaseHolder(stack.bucketKey);
            final AcquirePermitResponse verdict = ownerService.handleAcquire(
                request(hold.bucketKey, hold.sharedLimit, hold.permitId, PERMIT_TTL_NANOS, hold.coordinatorId, hold.coordinatorTaskId)
            );
            channel.sendResponse(
                new RawAcquireResponse(
                    Map.of(AcquirePermitResponse.KEY_GRANTED, verdict.granted, AcquirePermitResponse.KEY_NOT_OWNER, verdict.notOwner)
                )
            );
        });
        fillOwner(stack.bucketKey);
        final CapturingListener parked = stack.admit();
        awaitAcquireOutcome(stack, parked);
        assertBusy(() -> assertEquals(1, holds.get()));
        assertBusy(() -> assertEquals("its grant is released at once", 0, ownerService.tracker().inFlight(stack.bucketKey)));
        assertBusy(() -> assertEquals(0, coordinatorService.outstandingTickets(stack.bucketKey)));
        assertParked(stack, parked);

        stack.topUp();
        stack.topUp();
        assertBusy(() -> assertEquals(0, coordinatorService.outstandingTickets(stack.bucketKey)));
        assertEquals("that owner gets no more tickets", 1, holds.get());
        assertParked(stack, parked);
    }

    // A request that would join its bucket's ticketed waiting requests, which fill the bucket's room, gets the queue-full 429
    // without asking the owner. Here the window's tickets failed when the connection dropped, and after the reconnect the
    // owner holds fresh ones it has not answered yet. The ticket failures before the reconnect do not change the 429, which
    // still says the queue is full.
    public void testArrivalBehindTicketedWaitersWithAFullBucketGetsTheQueueFull429AfterAReconnect() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner(8, 3); // k = 2
        final List<TransportRequest> probes = sentToOwner(ACQUIRE_ACTION_NAME, request -> isHold(request) == false);
        fillOwner(stack.bucketKey, 8);
        final CapturingListener first = stack.admit();
        awaitTicketed(stack, 1);
        final CapturingListener second = stack.admit();
        assertBusy(() -> {
            assertEquals(2, stack.waiting());
            assertEquals(2, ownerService.heldTickets(stack.bucketKey));
        });

        coordinatorTransport.disconnectFromNode(ownerNode);
        assertBusy(() -> assertEquals("both tickets failed", 0, coordinatorService.outstandingTickets(stack.bucketKey)));
        assertBusy(() -> {
            ownerService.maintain();
            assertEquals("the owner dropped the closed channel's tickets", 0, ownerService.heldTickets(stack.bucketKey));
        });
        coordinatorTransport.connectToNode(ownerNode);
        assertBusy(() -> {
            stack.topUp();
            assertEquals("after the backoff the owner holds fresh tickets", 2, ownerService.heldTickets(stack.bucketKey));
        });
        assertEquals(2, coordinatorService.outstandingTickets(stack.bucketKey));

        final CapturingListener joined = stack.admit();
        assertEquals("an arrival joins behind", 3, stack.waiting());
        final CapturingListener refused = stack.admit();
        refused.await();
        assertTrue(refused.failure.get() instanceof OpenSearchRejectedExecutionException);
        assertEquals(
            "Request throttled: workload group ["
                + stack.groupId
                + "-name] reached its shared limit of 8 concurrent requests, and its request queue is full.",
            refused.failure.get().getMessage()
        );
        assertEquals("only the first request asked the owner", 1, probes.size());
        assertEquals(1, stack.queueRejections());
        assertEquals(1, stack.throttled());
        assertEquals(3, stack.waiting());
        assertEquals(0, first.invocations.get() + second.invocations.get() + joined.invocations.get());

        for (int i = 0; i < 8; i++) {
            releaseHolder(stack.bucketKey, "pre-" + i);
        }
        for (CapturingListener request : List.of(first, second, joined)) {
            request.await();
            assertNotNull("admitted, failure: " + request.failure.get(), request.response.get());
            request.response.get().close();
        }
        assertBusy(() -> {
            assertEquals(0, ownerService.tracker().inFlight(stack.bucketKey));
            assertEquals(0, ownerService.heldTickets(stack.bucketKey));
        });
    }

    // A data node that is about to join, the setUp coordinator's nodes before and after it joins, and a group whose bucket the
    // setUp owner owns before and the new node after.
    private record MovingBucket(PeerNode newOwner, DiscoveryNodes before, DiscoveryNodes after, String groupId) {
    }

    private MovingBucket movingBucket() {
        final PeerNode newOwner = new PeerNode("new-owner", Set.of(DiscoveryNodeRole.DATA_ROLE), defaultTimings());
        final DiscoveryNodes before = coordinatorView(ownerNode);
        final DiscoveryNodes after = DiscoveryNodes.builder(before).add(newOwner.node).build();
        return new MovingBucket(newOwner, before, after, findGroupMovingTo(newOwner.node, after));
    }

    // A group whose whole-group bucket the remote owner owns in the setUp rings, and newOwner owns once it joins as in after.
    private String findGroupMovingTo(DiscoveryNode newOwner, DiscoveryNodes after) {
        final ThrottleOwnerSelector afterRing = ThrottleOwnerSelector.fromDiscoveryNodes(after);
        return findGroup(
            "moving-group-",
            bucketKey -> isOwnedByAll(bucketKey, ownerNode, coordinatorService, ownerService)
                && newOwner.equals(afterRing.ownerFor(bucketKey).orElse(null))
        );
    }

    // The nodes as the given node applies them, with itself as the local node.
    private static DiscoveryNodes viewOf(DiscoveryNodes nodes, DiscoveryNode local) {
        return DiscoveryNodes.builder(nodes).localNodeId(local.getId()).build();
    }

    // A node applies state as the cluster applier does. It becomes the applied state, and then the node's listener sees its
    // membership.
    private void nodeApplies(WorkloadGroupSharedThrottleService service, ClusterService clusterService, ClusterState state) {
        applyState(clusterService, state);
        deliverNodes(service, state.nodes());
    }

    // A node joins and takes the bucket while this coordinator's ticket waits at the former owner. The coordinator applies the
    // join first and stops counting that ticket, and the former owner answers it expired before the coordinator's release of
    // it arrives. The coordinator does not send it there again, its fresh ticket waits at the new owner and admits the
    // request, and the release then drops the former owner's detached ticket.
    public void testExpiryFromTheFormerOwnerAfterARingChangeIsNotSentAgain() throws Exception {
        final MovingBucket move = movingBucket();
        final PeerNode newOwner = move.newOwner();
        final CoordinatorStack stack = new CoordinatorStack(coordinatorService, coordinatorClusterService, move.before(), move.groupId());
        applyState(ownerClusterService, stateWithGroup(ownerView(coordinatorNode), stack.bucketKey, 1, Settings.EMPTY));
        final CountDownLatch expiryApplied = expectExpiries(1);
        final HeldAnswers answers = countHeldAnswers();
        final CapturingListener parked = stack.parkBehindTheHolder();

        // From here the coordinator's releases to the former owner wait, and its tickets to it are counted.
        final List<CheckedRunnable<IOException>> heldReleases = new CopyOnWriteArrayList<>();
        final AtomicInteger ticketsToFormerOwner = new AtomicInteger();
        coordinatorTransport.addSendBehavior(ownerTransport, (connection, requestId, action, request, options) -> {
            if (RELEASE_ACTION_NAME.equals(action)) {
                heldReleases.add(() -> connection.sendRequest(requestId, action, request, options));
                return;
            }
            if (ACQUIRE_ACTION_NAME.equals(action) && ((AcquirePermitRequest) request).hold) {
                ticketsToFormerOwner.incrementAndGet();
            }
            connection.sendRequest(requestId, action, request, options);
        });
        // The new owner applied the join, and its bucket is full too, so the fresh ticket waits there.
        final DiscoveryNodes newOwnerView = viewOf(move.after(), newOwner.node);
        nodeApplies(newOwner.service, newOwner.clusterService, stateWithGroup(newOwnerView, stack.bucketKey, 1, Settings.EMPTY));
        assertTrue(tryAcquire(newOwner.service.tracker(), stack.bucketKey, 1, "new-pre", PERMIT_TTL_NANOS, "filler-coordinator"));
        applyState(coordinatorClusterService, stateWithGroup(move.after(), move.groupId(), 1, queueOf(5)));
        deliverNodes(coordinatorService, move.before(), move.after());
        assertBusy(() -> {
            assertEquals("the release of the former owner's ticket waits", 1, heldReleases.size());
            assertEquals("a fresh ticket waits at the new owner", 1, newOwner.service.heldTickets(stack.bucketKey));
        });

        ownerClock.set(WorkloadGroupSharedThrottleService.HOLD_DEADLINE.nanos());
        ownerService.maintain();
        assertEquals(1, answers.count(TicketOutcome.EXPIRED));
        assertTrue("the coordinator applied the expiry", expiryApplied.await(10, TimeUnit.SECONDS));
        assertEquals("and sent the ticket nowhere again", 0, ticketsToFormerOwner.get());
        assertEquals(1, coordinatorService.outstandingTickets(stack.bucketKey));
        assertParked(stack, parked);

        heldReleases.get(0).run();
        assertBusy(
            () -> assertEquals("the release dropped the detached ticket", List.of(), ownerService.tracker().fifoOrder(stack.bucketKey))
        );
        newOwner.service.handleRelease(new ReleasePermitRequest(stack.bucketKey, "new-pre"));
        assertAdmittedBy(newOwner.service, stack, parked);
        answers.assertEveryHoldAnsweredOnce();
    }

    // A ticket expires after this coordinator stopped ticketing its owner for the bucket, here because the coordinator's
    // applied group lost its shared tier, which it has not released its waiting request for yet. The coordinator drops the
    // ticket rather than send it again, and sends no other.
    public void testExpiredTicketIsNotSentAgainOnceTheCoordinatorStopsTicketingItsOwner() throws Exception {
        final CoordinatorStack stack = coordinatorStackOnTheRemoteOwner();
        final HeldAnswers answers = countHeldAnswers();
        final CapturingListener parked = stack.parkBehindTheHolder();
        final List<TransportRequest> ticketsSent = sentToOwner(
            ACQUIRE_ACTION_NAME,
            WorkloadGroupSharedThrottleServiceTransportTests::isHold
        );
        final DiscoveryNodes bothNodes = coordinatorView(ownerNode);
        final Settings nodeOnly = Settings.builder().put("node_limit", 1).build();
        applyState(
            coordinatorClusterService,
            clusterState(bothNodes, Map.of(stack.groupId, workloadGroup(stack.groupId, ResiliencyMode.ENFORCED, nodeOnly, queueOf(5))))
        );

        ownerClock.set(WorkloadGroupSharedThrottleService.HOLD_DEADLINE.nanos());
        ownerService.maintain();
        assertEquals(1, answers.count(TicketOutcome.EXPIRED));
        assertBusy(() -> assertEquals("the coordinator dropped the ticket", 0, coordinatorService.outstandingTickets(stack.bucketKey)));
        assertEquals("and sent none again", 0, ticketsSent.size());
        stack.topUp();
        assertEquals(0, ticketsSent.size());
        assertEquals(1, stack.waiting());
    }

    // --- held acquires, peer nodes and raw answers --------------------------------------------------------------------

    // Counts the answers an owner sends its held acquires, per hold and by outcome.
    private static final class HeldAnswers {
        private final Map<TicketOutcome, AtomicInteger> byOutcome = new ConcurrentHashMap<>();
        private final List<AtomicInteger> answersPerHold = new CopyOnWriteArrayList<>();

        TransportChannel record(TransportChannel channel) {
            final AtomicInteger answers = new AtomicInteger();
            answersPerHold.add(answers);
            return new DelegatingChannel(channel) {
                @Override
                public void sendResponse(TransportResponse response) throws IOException {
                    answers.incrementAndGet();
                    final TicketOutcome outcome = ((AcquirePermitResponse) response).outcome();
                    byOutcome.computeIfAbsent(outcome, ignored -> new AtomicInteger()).incrementAndGet();
                    super.sendResponse(response);
                }

                @Override
                public void sendResponse(Exception exception) throws IOException {
                    answers.incrementAndGet();
                    super.sendResponse(exception);
                }
            };
        }

        // The held acquires received.
        int held() {
            return answersPerHold.size();
        }

        int count(TicketOutcome outcome) {
            final AtomicInteger count = byOutcome.get(outcome);
            return count == null ? 0 : count.get();
        }

        int answered() {
            return answersPerHold.stream().mapToInt(AtomicInteger::get).sum();
        }

        void assertEveryHoldAnsweredOnce() {
            for (int i = 0; i < answersPerHold.size(); i++) {
                assertEquals("held acquire " + i + " is answered exactly once", 1, answersPerHold.get(i).get());
            }
        }
    }

    // Makes HeldAnswers the owner's acquire handling, so it counts every answer to a held acquire. A test that needs other
    // handling of acquires records its holds itself.
    private HeldAnswers countHeldAnswers() {
        return countHeldAnswers(ownerTransport);
    }

    // As countHeldAnswers(), for the owner on the given transport.
    private static HeldAnswers countHeldAnswers(MockTransportService transport) {
        final HeldAnswers answers = new HeldAnswers();
        onHeldAcquires(transport, (handler, hold, channel, task) -> handler.messageReceived(hold, answers.record(channel), task));
        return answers;
    }

    // How an owner handles an acquire that holds, in place of its handler.
    @FunctionalInterface
    private interface HoldHandling {
        void handle(TransportRequestHandler<TransportRequest> handler, AcquirePermitRequest hold, TransportChannel channel, Task task)
            throws Exception;
    }

    // Passes the owner's probes through and hands each acquire that holds to handling.
    private static void onHeldAcquires(MockTransportService transport, HoldHandling handling) {
        transport.addRequestHandlingBehavior(ACQUIRE_ACTION_NAME, (handler, request, channel, task) -> {
            final AcquirePermitRequest acquire = (AcquirePermitRequest) request;
            if (acquire.hold) {
                handling.handle(handler, acquire, channel, task);
            } else {
                handler.messageReceived(request, channel, task);
            }
        });
    }

    // A channel that keeps a granted answer for heldGrant to send later, and sends every other answer.
    private static TransportChannel holdingBackGrant(TransportChannel channel, AtomicReference<CheckedRunnable<IOException>> heldGrant) {
        return new DelegatingChannel(channel) {
            @Override
            public void sendResponse(TransportResponse response) throws IOException {
                if (((AcquirePermitResponse) response).granted) {
                    heldGrant.set(() -> delegate.sendResponse(response));
                } else {
                    super.sendResponse(response);
                }
            }
        };
    }

    // Records the requests of action that from sends to, if they match. A transport keeps one send behavior per address pair,
    // as addSendBehavior replaces an earlier one, so a test records one action per pair.
    private static List<TransportRequest> recordSends(
        MockTransportService from,
        MockTransportService to,
        String action,
        Predicate<TransportRequest> matching
    ) {
        final List<TransportRequest> sent = new CopyOnWriteArrayList<>();
        from.addSendBehavior(to, (connection, requestId, sentAction, request, options) -> {
            if (action.equals(sentAction) && matching.test(request)) {
                sent.add(request);
            }
            connection.sendRequest(requestId, sentAction, request, options);
        });
        return sent;
    }

    // As recordSends, for what the setUp coordinator sends the owner.
    private List<TransportRequest> sentToOwner(String action, Predicate<TransportRequest> matching) {
        return recordSends(coordinatorTransport, ownerTransport, action, matching);
    }

    private static boolean isHold(TransportRequest request) {
        return ((AcquirePermitRequest) request).hold;
    }

    // A channel that passes everything to another, so a test can observe or change what an owner answers.
    private static class DelegatingChannel implements TransportChannel {
        final TransportChannel delegate;

        DelegatingChannel(TransportChannel delegate) {
            this.delegate = delegate;
        }

        @Override
        public String getProfileName() {
            return delegate.getProfileName();
        }

        @Override
        public String getChannelType() {
            return delegate.getChannelType();
        }

        @Override
        public void sendResponse(TransportResponse response) throws IOException {
            delegate.sendResponse(response);
        }

        @Override
        public void sendResponse(Exception exception) throws IOException {
            delegate.sendResponse(exception);
        }

    }

    // The held acquires a node's task manager lists, as _tasks would.
    private static List<CancellableTask> heldAcquireTasks(MockTransportService transport) {
        return transport.getTaskManager()
            .getCancellableTasks()
            .values()
            .stream()
            .filter(task -> ACQUIRE_ACTION_NAME.equals(task.getAction()))
            .toList();
    }

    // An acquire answer written with exactly these keys, such as one from an owner that predates tickets, or a malformed one.
    private static final class RawAcquireResponse extends TransportResponse {
        private final Map<String, Object> body;

        RawAcquireResponse(Map<String, Object> body) {
            this.body = body;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeMap(body, StreamOutput::writeString, StreamOutput::writeGenericValue);
        }
    }

    // The default timings, with the given hold deadline, ticket timeout and tombstone TTL, and ring-change re-sends at once.
    private static Timings timings(TimeValue holdDeadline, TimeValue holdReplyTimeout, TimeValue tombstoneTtl) {
        final Timings defaults = Timings.DEFAULT;
        return new Timings(
            GENEROUS_ACQUIRE_TIMEOUT,
            holdDeadline,
            holdReplyTimeout,
            defaults.reattachGrace(),
            tombstoneTtl,
            defaults.maintenanceInterval(),
            defaults.retryBackoffBase(),
            defaults.retryBackoffCap(),
            TimeValue.ZERO
        );
    }

    // Timings whose tickets time out after half a second, so a test can wait the timeout out. The default tombstone TTL keeps
    // a deferred release from aging out while a test moves the clock past backoffs.
    private static Timings shortTicketTimeout() {
        return timings(TimeValue.timeValueMillis(250), TimeValue.timeValueMillis(500), Timings.DEFAULT.tombstoneTtl());
    }

    // The default timings, with ring-change re-sends at once.
    private static Timings defaultTimings() {
        final Timings defaults = Timings.DEFAULT;
        return timings(defaults.holdDeadline(), defaults.holdReplyTimeout(), defaults.tombstoneTtl());
    }

    // Another node on its own transport, connected both ways to the setUp nodes, with its own shared throttle service on an
    // injected clock that starts at 0. A data node can own buckets, and a coordinating-only node (no roles) cannot. It joins
    // no node's membership until a test delivers it.
    private final class PeerNode {
        final MockTransportService transport;
        final DiscoveryNode node;
        final ClusterService clusterService = mock(ClusterService.class);
        final AtomicLong clock = new AtomicLong();
        final WorkloadGroupSharedThrottleService service;

        PeerNode(String name, Set<DiscoveryNodeRole> roles, Timings timings) {
            this(name, name, roles, timings);
        }

        // A node with the given persistent id, such as a restarted node's, which keeps it under a new ephemeral id.
        PeerNode(String name, String nodeId, Set<DiscoveryNodeRole> roles, Timings timings) {
            transport = new MockTransportService(
                Settings.EMPTY,
                MockTransportService.newMockTransport(Settings.EMPTY, Version.CURRENT, threadPool),
                threadPool,
                TransportService.NOOP_TRANSPORT_INTERCEPTOR,
                boundAddress -> new DiscoveryNode(
                    name,
                    nodeId,
                    boundAddress.publishAddress(),
                    Collections.emptyMap(),
                    roles,
                    Version.CURRENT
                ),
                null,
                Collections.emptySet(),
                NoopTracer.INSTANCE
            );
            peerTransports.add(transport);
            transport.start();
            transport.acceptIncomingRequests();
            transport.getTaskManager().setTaskCancellationService(new TaskCancellationService(transport));
            node = transport.getLocalDiscoNode();
            for (MockTransportService other : List.of(coordinatorTransport, ownerTransport)) {
                transport.connectToNode(other.getLocalDiscoNode());
                other.connectToNode(node);
            }
            when(clusterService.localNode()).thenReturn(node);
            service = new WorkloadGroupSharedThrottleService(
                clusterService,
                threadPool,
                transport,
                timings,
                clock::get,
                new Random(random().nextLong())
            );
            wireQueue(service, (bucketKey, permit) -> NOT_ADMITTED);
        }
    }

    // --- a coordinator's admission stack over the shared tier ----------------------------------------------------------

    // Ids for the stack's searches. They count down from NO_SUCH_TASK, so none is the id of a task a test registers with the
    // coordinator's task manager, whose ids count up from 1.
    private static final AtomicLong STACK_TASK_IDS = new AtomicLong(NO_SUCH_TASK);

    // A coordinator's WLM admission wired as in Node, a real WorkloadGroupService and queue service over its shared throttle
    // service, for one queueing group, by default with shared_limit=1 and room for 5 waiting requests. Executor hops run
    // inline, on the thread that decides.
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
            this(sharedService, clusterService, nodes, groupId, 1, 5);
        }

        CoordinatorStack(
            WorkloadGroupSharedThrottleService sharedService,
            ClusterService clusterService,
            DiscoveryNodes nodes,
            String groupId,
            int sharedLimit,
            int sizePerBucket
        ) {
            this.groupId = groupId;
            this.bucketKey = groupBucketKey(groupId);
            this.sharedService = sharedService;
            applyState(clusterService, stateWithGroup(nodes, groupId, sharedLimit, queueOf(sizePerBucket)));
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

        CapturingListener admit(WorkloadGroupTask task) {
            return admit(task, new CapturingListener());
        }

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

        // Fills the setUp owner's bucket with the holder's permit and submits a search, which waits with its ticket held there.
        CapturingListener parkBehindTheHolder() throws Exception {
            fillOwner(bucketKey);
            final CapturingListener parked = admit();
            awaitAcquireOutcome(this, parked);
            assertBusy(() -> assertEquals(1, ownerService.heldTickets(bucketKey)));
            return parked;
        }

        // One maintenance pass (WorkloadGroupSharedThrottleService#maintain), which tickets every bucket holding WAITING
        // requests and retries deferred releases.
        void topUp() {
            sharedService.maintain();
        }

        int waiting() {
            return queueService.waitingDepth(groupId);
        }

        long throttled() {
            return stateAccessor.getWorkloadGroupState(groupId).getTotalThrottled();
        }

        long queueRejections() {
            return stateAccessor.getWorkloadGroupState(groupId).getQueueRejections();
        }
    }

    // The setUp coordinator's stack, for a group whose bucket the remote owner owns. The owner's applied state holds both
    // nodes and the group.
    private CoordinatorStack coordinatorStackOnTheRemoteOwner() {
        return coordinatorStackOnTheRemoteOwner(1, 5);
    }

    // As above, for a group with the given shared_limit and room for sizePerBucket waiting requests.
    private CoordinatorStack coordinatorStackOnTheRemoteOwner(int sharedLimit, int sizePerBucket) {
        final DiscoveryNodes bothNodes = coordinatorView(ownerNode);
        final CoordinatorStack stack = new CoordinatorStack(
            coordinatorService,
            coordinatorClusterService,
            bothNodes,
            findGroupOwnedBy(ownerNode, coordinatorService, ownerService),
            sharedLimit,
            sizePerBucket
        );
        applyState(ownerClusterService, stateWithGroup(ownerView(coordinatorNode), stack.bucketKey, sharedLimit, Settings.EMPTY));
        return stack;
    }

    // A stack on a coordinating-only peer, for a group whose bucket the remote owner owns. The peer joins every node's
    // membership, which leaves the ring as it is, and the owner's applied state holds the group.
    private CoordinatorStack peerStackOnTheRemoteOwner(PeerNode peer, int sharedLimit, int sizePerBucket) {
        final DiscoveryNodes withPeer = viewOf(coordinatorView(ownerNode, peer.node), peer.node);
        deliverNodes(peer.service, withPeer);
        final String groupId = findGroupOwnedBy(ownerNode, coordinatorService, ownerService, peer.service);
        final CoordinatorStack stack = new CoordinatorStack(
            peer.service,
            peer.clusterService,
            withPeer,
            groupId,
            sharedLimit,
            sizePerBucket
        );
        ownerApplies(stateWithGroup(ownerView(coordinatorNode, peer.node), stack.bucketKey, sharedLimit, Settings.EMPTY));
        return stack;
    }

    // Waits until the request's acquire outcome was applied on the coordinator, so that it parked or completed.
    private static void awaitAcquireOutcome(CoordinatorStack stack, CapturingListener request) throws Exception {
        assertBusy(() -> assertTrue("no acquire outcome applied yet", request.invocations.get() > 0 || stack.waiting() > 0));
    }

    // Waits until the stack's window counts this many tickets, so that the next arrival sees them. A request is WAITING just
    // before the call that tickets it.
    private static void awaitTicketed(CoordinatorStack stack, int outstanding) throws Exception {
        assertBusy(() -> assertEquals(outstanding, stack.sharedService.outstandingTickets(stack.bucketKey)));
    }

    private static void assertParked(CoordinatorStack stack, CapturingListener request) {
        assertEquals("the request must be neither admitted nor rejected, failure: " + request.failure.get(), 0, request.invocations.get());
        assertEquals("the request must be WAITING", 1, stack.waiting());
        assertEquals("nothing may be throttled", 0, stack.throttled());
    }

    private void assertAdmittedByTheOwner(CoordinatorStack stack, CapturingListener parked) throws Exception {
        assertAdmittedBy(ownerService, stack, parked);
    }

    // The parked request is admitted, once, by its ticket's grant from owner, and closing it frees the owner's slot. Nothing
    // waits then, so no ticket is left on either side.
    private static void assertAdmittedBy(WorkloadGroupSharedThrottleService owner, CoordinatorStack stack, CapturingListener parked)
        throws Exception {
        parked.await();
        assertNotNull("the ticket's grant must admit the request, failure: " + parked.failure.get(), parked.response.get());
        assertEquals("admitted exactly once", 1, parked.invocations.get());
        assertEquals(0, stack.waiting());
        assertEquals(0, stack.throttled());
        assertEquals("the admitted request holds the owner's only slot", 1, owner.tracker().inFlight(stack.bucketKey));
        parked.response.get().close();
        assertBusy(() -> {
            assertEquals(0, owner.tracker().inFlight(stack.bucketKey));
            assertEquals(0, owner.heldTickets(stack.bucketKey));
            assertEquals(0, stack.sharedService.outstandingTickets(stack.bucketKey));
        });
    }

    // Stubs clusterService's applied state. The state is an argument, so its own mocks are stubbed before this stubbing
    // starts (Mockito rejects stubbing nested inside another).
    private static void applyState(ClusterService clusterService, ClusterState state) {
        when(clusterService.state()).thenReturn(state);
    }

    private DiscoveryNodes coordinatorView(DiscoveryNode... others) {
        DiscoveryNodes.Builder builder = DiscoveryNodes.builder().add(coordinatorNode).localNodeId(coordinatorNode.getId());
        for (DiscoveryNode other : others) {
            builder.add(other);
        }
        return builder.build();
    }

    private DiscoveryNodes ownerView(DiscoveryNode... others) {
        DiscoveryNodes.Builder builder = DiscoveryNodes.builder().add(ownerNode).localNodeId(ownerNode.getId());
        for (DiscoveryNode other : others) {
            builder.add(other);
        }
        return builder.build();
    }

    // The owner applies the release of the permit fillOwner took, as that holder's RELEASE would reach it.
    private void releaseHolder(String bucketKey) {
        releaseHolder(bucketKey, "pre");
    }

    private void releaseHolder(String bucketKey, String permitId) {
        ownerService.handleRelease(new ReleasePermitRequest(bucketKey, permitId));
    }

    // The owner applies a cluster state holding itself, others and the bucket's workload group, since the owner reads the
    // group's shared_limit from its own state to hold and pop tickets.
    private void ownerSeesWithGroup(DiscoveryNode... others) {
        ownerApplies(stateWithGroup(ownerView(others), 1));
    }

    // The owner applies state as the cluster applier does. It becomes the applied state, and then the owner's listener sees
    // its membership, which is where the owner checks that a ticket's coordinator is a member and finds a permit's
    // coordinator for its task check.
    private void ownerApplies(ClusterState state) {
        applyState(ownerClusterService, state);
        deliverNodes(ownerService, state.nodes());
    }

    private ClusterState stateWithGroup(DiscoveryNodes nodes, int sharedLimit) {
        return stateWithGroup(nodes, remoteKey, sharedLimit, Settings.EMPTY);
    }

    private static Settings queueOf(int sizePerBucket) {
        return Settings.builder().put("size_per_bucket", sizePerBucket).build();
    }

    private static ClusterState stateWithGroup(DiscoveryNodes nodes, String bucketKey, int sharedLimit, Settings queue) {
        final String groupId = WorkloadGroupService.groupIdOf(bucketKey);
        return clusterState(nodes, Map.of(groupId, sharedLimitGroup(groupId, sharedLimit, queue)));
    }

    // A probe that service sends for the bucket.
    private static CapturingListener probe(WorkloadGroupSharedThrottleService service, String bucketKey, int sharedLimit) {
        final CapturingListener probe = new CapturingListener();
        service.acquireAsync(bucketKey, sharedLimit, NO_SUCH_TASK, false, probe);
        return probe;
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

        Releasable awaitGranted() throws InterruptedException {
            await();
            assertNotNull("granted, failure: " + failure.get(), response.get());
            return response.get();
        }
    }
}
