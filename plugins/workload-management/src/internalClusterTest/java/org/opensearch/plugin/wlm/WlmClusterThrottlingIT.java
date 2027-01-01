/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.wlm;

import org.opensearch.ExceptionsHelper;
import org.opensearch.action.admin.cluster.wlm.WlmStatsAction;
import org.opensearch.action.admin.cluster.wlm.WlmStatsRequest;
import org.opensearch.action.admin.cluster.wlm.WlmStatsResponse;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.common.action.ActionFuture;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.transport.TransportResponse;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.plugin.wlm.rule.WorkloadGroupFeatureType;
import org.opensearch.plugins.Plugin;
import org.opensearch.rule.autotagging.AutoTaggingRegistry;
import org.opensearch.rule.autotagging.FeatureType;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.test.InternalTestCluster;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.transport.TransportChannel;
import org.opensearch.transport.TransportService;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService;
import org.opensearch.wlm.WorkloadGroupThrottleSettings;
import org.opensearch.wlm.stats.WlmStats;
import org.opensearch.wlm.stats.WorkloadGroupStats.WorkloadGroupStatsHolder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.ToLongFunction;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;

/**
 * End-to-end tests of cluster-level ({@code shared_limit}) WLM throttling, where one owner node enforces a bucket's
 * cluster-wide in-flight count whichever coordinator a request lands on. Every request admitted against
 * {@code shared_limit} consults the owner, through both the local short-circuit and the remote acquire RPC.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 3, numClientNodes = 0, supportsDedicatedMasters = false)
public class WlmClusterThrottlingIT extends WlmThrottlingIntegTestCase {

    // The action names of WorkloadGroupSharedThrottleService's acquire and release, which are package-private. A stale copy
    // fails the test, since MockTransportService rejects a handling behavior for an action with no registered handler.
    private static final String ACQUIRE_ACTION = "internal:wlm/throttle/shared/acquire";
    private static final String RELEASE_ACTION = "internal:wlm/throttle/shared/release";

    @Override
    protected Settings nodeSettings(int nodeOrdinal) {
        Settings.Builder settings = Settings.builder()
            .put(super.nodeSettings(nodeOrdinal))
            // Blocked fills occupy SEARCH threads on the shard's node, and remote grants continue on the coordinator's
            // SEARCH pool. With a randomized node.processors=1 (2 threads) a grant would queue behind the fills and
            // deadlock the round, so leave headroom.
            .put("thread_pool.search.size", 4)
            // Wide acquire timeout so a CI stall is not reported as "cluster-wide throttle unavailable" mid-assertion.
            .put(SharedThrottleTimingsPlugin.SHARED_ACQUIRE_TIMEOUT.getKey(), TIMEOUT);
        final String testName = String.valueOf(getTestName());
        if (testName.startsWith("testSharedTierQueuesAndDrainsViaHeldAcquire")) {
            // The maintenance pass also pops tickets into free slots. With a pass only every 20 s, a ticket that the release
            // failed to pop would wait up to 20 s more, so the test's 200 ms bound shows the release itself popped it. The
            // ticket's deadline, 2 x 20 s + 1 s before its 60 s timeout, is then 17 to 19 s, still longer than it waits.
            settings.put(SharedThrottleTimingsPlugin.SHARED_MAINTENANCE_INTERVAL.getKey(), TimeValue.timeValueSeconds(20));
        }
        return settings.build();
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(SharedThrottleTimingsPlugin.class);
        plugins.add(MockTransportService.TestPlugin.class);
        return plugins;
    }

    public void testClusterWideCeilingHoldsAcrossCoordinators() throws Exception {
        String indexName = "shared_throttle_index";
        setWlmMode("enabled");

        // shared_limit = 2, node_limit unset: a cluster-wide ceiling of 2 in-flight, whichever coordinator is used.
        SharedGroup group = setUpSharedOnlyGroup("shared_test_group", "wlm_shared_throttle_group", indexName, indexName, 2);

        List<String> coordinators = List.of(internalCluster().getNodeNames());
        assertEquals("test requires three distinct coordinators", 3, coordinators.size());
        String thirdCoordinator = coordinators.get(2);

        List<ScriptedBlockPlugin> plugins = initBlockFactory();
        ActionFuture<SearchResponse> fill1 = null;
        ActionFuture<SearchResponse> fill2 = null;
        try {
            fill1 = holdSharedPermit(coordinators.get(0), indexName, plugins);
            fill2 = holdSharedPermit(coordinators.get(1), indexName, plugins);
            assertEquals("each admitted fill must hold a shared permit", 2, sharedInFlight(group.bucketKey));

            long throttledBefore = getThrottled(group.id);
            // Bounded: a wrongly admitted third search would park in the armed script, so detect that at once.
            ActionFuture<SearchResponse> third = blockingSearch(thirdCoordinator, indexName).execute();
            assertBusy(
                () -> assertTrue("third search neither rejected nor admitted yet", third.isDone() || blockedCount(plugins) > 2),
                30,
                TimeUnit.SECONDS
            );
            assertFalse("third search was admitted past shared_limit=" + group.limit, blockedCount(plugins) > 2);
            Throwable failure = expectThrows(Throwable.class, () -> third.actionGet(TIMEOUT));
            assertSharedLimitRejection(failure, group);
            assertEquals("total_throttled should increment by exactly one", throttledBefore + 1, getThrottled(group.id));
        } finally {
            disableBlocks(plugins);
        }
        assertNotNull(fill1.actionGet(TIMEOUT));
        assertNotNull(fill2.actionGet(TIMEOUT));

        // Asserting the owner's count returns to zero (rather than "one more search is admitted") catches a leaked permit.
        awaitDrained(group);
        assertNotNull(client(thirdCoordinator).prepareSearch(indexName).setQuery(QueryBuilders.matchAllQuery()).get(TIMEOUT));
    }

    /**
     * A search that is admitted to the shared tier and then fails (index resolution of a missing index, tagged into the
     * group by the rule's index pattern) must still give its permit back, through every coordinator so both the local
     * and the remote release run.
     */
    public void testSharedPermitReleasedWhenSearchFailsAfterAdmission() throws Exception {
        String indexName = "shared_release_index";
        String missingIndex = "shared_release_missing";
        setWlmMode("enabled");
        SharedGroup group = setUpSharedOnlyGroup("shared_release_group", "wlm_shared_release_group", "shared_release_*", indexName, 1);
        List<String> coordinators = List.of(internalCluster().getNodeNames());

        // Prove the missing-index search is charged before it fails, or the drain checks below would pass vacuously.
        List<ScriptedBlockPlugin> plugins = initBlockFactory();
        ActionFuture<SearchResponse> holder = null;
        try {
            holder = holdSharedPermit(coordinators.get(0), indexName, plugins);
            Exception failure = expectThrows(
                Exception.class,
                () -> client(coordinators.get(1)).prepareSearch(missingIndex).execute().actionGet(TIMEOUT)
            );
            assertSharedLimitRejection(failure, group);
        } finally {
            disableBlocks(plugins);
        }
        assertNotNull(holder.actionGet(TIMEOUT));
        awaitDrained(group);

        for (String node : coordinators) {
            Exception failure = expectThrows(Exception.class, () -> client(node).prepareSearch(missingIndex).execute().actionGet(TIMEOUT));
            assertNotNull(
                "expected index_not_found after admission via [" + node + "] but was: " + failure,
                ExceptionsHelper.unwrap(failure, IndexNotFoundException.class)
            );
            awaitDrained(group);
        }
    }

    /**
     * Scroll continuations are admitted against the shared tier too: one is rejected at the shared limit while another
     * search holds the only permit, and each admitted scroll page gives its permit back.
     */
    public void testScrollContinuationIsSharedThrottled() throws Exception {
        String indexName = "shared_scroll_index";
        setWlmMode("enabled");
        SharedGroup group = setUpSharedOnlyGroup("shared_scroll_group", "wlm_shared_scroll_group", indexName, indexName, 1);
        List<String> coordinators = List.of(internalCluster().getNodeNames());

        // A cheap query, so the initial search releases its permit immediately.
        String scrollId = client(coordinators.get(0)).prepareSearch(indexName)
            .setQuery(QueryBuilders.matchAllQuery())
            .setSize(1)
            .setScroll(TIMEOUT)
            .get(TIMEOUT)
            .getScrollId();
        try {
            awaitDrained(group);

            List<ScriptedBlockPlugin> plugins = initBlockFactory();
            ActionFuture<SearchResponse> holder = null;
            try {
                holder = holdSharedPermit(coordinators.get(0), indexName, plugins);
                Exception failure = expectThrows(
                    Exception.class,
                    () -> client(coordinators.get(1)).prepareSearchScroll(scrollId).setScroll(TIMEOUT).execute().actionGet(TIMEOUT)
                );
                assertSharedLimitRejection(failure, group);
            } finally {
                disableBlocks(plugins);
            }
            assertNotNull(holder.actionGet(TIMEOUT));
            awaitDrained(group);

            // Proves the rejection was the throttle, not a broken scroll context, and that admitted pages release
            // through every coordinator.
            for (String node : coordinators) {
                assertNotNull(client(node).prepareSearchScroll(scrollId).setScroll(TIMEOUT).get(TIMEOUT));
                awaitDrained(group);
            }
        } finally {
            client().prepareClearScroll().addScrollId(scrollId).get();
        }
    }

    // A request denied at the shared limit parks on a coordinator that does not own the bucket, and its ticket waits at the
    // owner. The holder's release pops that ticket on the owner in the same step, and the owner answers it granted, which
    // admits the parked search. The maintenance pass, which also pops tickets into free slots, runs only every 20 s here, so
    // a grant within 200 ms of the release comes from the release's own pop. The owner receives exactly one held acquire and
    // answers it granted.
    public void testSharedTierQueuesAndDrainsViaHeldAcquire() throws Exception {
        String indexName = "shared_queue_index";
        setWlmMode("enabled");

        // With shared_limit=1 and no node_limit, one request runs cluster-wide and the rest wait for a ticket's grant.
        SharedGroup group = setUpSharedOnlyGroup("shared_queue_test_group", "wlm_shared_queue_group", indexName, indexName, 1, 5);
        String owner = findBucketOwner(group, indexName);
        String firstCoordinator = nodeOtherThan(owner);
        String coordinator = nodeOtherThan(owner, firstCoordinator);

        // The owner records the held acquires it receives, whether each answer granted, and when the grant was sent and the
        // holder's release arrived. A held acquire is a cancellable task, and a probe is not.
        MockTransportService ownerTransport = (MockTransportService) internalCluster().getInstance(TransportService.class, owner);
        AtomicInteger heldAcquires = new AtomicInteger();
        List<String> heldAnswers = new CopyOnWriteArrayList<>();
        AtomicLong grantSentNanos = new AtomicLong();
        AtomicLong releaseArrivedNanos = new AtomicLong();
        ownerTransport.addRequestHandlingBehavior(ACQUIRE_ACTION, (handler, request, channel, task) -> {
            if (task instanceof CancellableTask == false) {
                handler.messageReceived(request, channel, task);
                return;
            }
            heldAcquires.incrementAndGet();
            handler.messageReceived(request, answerRecordingChannel(channel, answer -> {
                if (answer.equals("granted")) {
                    grantSentNanos.compareAndSet(0, System.nanoTime());
                }
                heldAnswers.add(answer);
            }), task);
        });
        ownerTransport.addRequestHandlingBehavior(RELEASE_ACTION, (handler, request, channel, task) -> {
            releaseArrivedNanos.compareAndSet(0, System.nanoTime());
            handler.messageReceived(request, channel, task);
        });

        List<ScriptedBlockPlugin> plugins = initBlockFactory();
        ActionFuture<SearchResponse> first;
        ActionFuture<SearchResponse> second;
        long completedBefore;
        try {
            // The first search fills the single cluster-wide shared slot and blocks in flight.
            first = holdSharedPermit(firstCoordinator, indexName, plugins);
            long throttledBefore = getThrottled(group.id);
            completedBefore = getQueueCompletions(group.id);

            // The second search, on another coordinator, parks instead of getting a 429, and its ticket waits at the owner.
            ActionFuture<SearchResponse> secondSearch = blockingSearch(coordinator, indexName).execute();
            second = secondSearch;
            assertBusy(
                () -> assertTrue(
                    "the second search should wait with its ticket held at the owner",
                    (getQueueCurrent(group.id) == 1 && ownedHeldTickets(owner, group.bucketKey) == 1) || secondSearch.isDone()
                ),
                30,
                TimeUnit.SECONDS
            );
            assertFalse("a request denied at the shared limit must park, not complete", secondSearch.isDone());
            assertEquals("a parked request must not be counted as throttled", throttledBefore, getThrottled(group.id));
            assertEquals("the parked request's wait has not ended", completedBefore, getQueueCompletions(group.id));
            assertEquals(List.of(), heldAnswers);
        } finally {
            // The first search frees the shared slot, and with no node tier only the held ticket's grant can admit the second.
            disableBlocks(plugins);
        }
        assertNotNull("the first (blocking) search must complete", first.actionGet(TIMEOUT));
        assertNotNull("the parked second search must be admitted by its ticket's grant and complete", second.actionGet(TIMEOUT));
        assertEquals("the owner received one held acquire", 1, heldAcquires.get());
        assertEquals("and answered it once, granted", List.of("granted"), heldAnswers);
        long grantDelayNanos = grantSentNanos.get() - releaseArrivedNanos.get();
        assertTrue(
            "the release popped the ticket, granted " + TimeValue.timeValueNanos(grantDelayNanos) + " after the release arrived",
            grantDelayNanos >= 0 && grantDelayNanos < TimeValue.timeValueMillis(200).nanos()
        );

        assertBusy(() -> assertEquals("queue must drain to empty", 0, getQueueCurrent(group.id)), 30, TimeUnit.SECONDS);
        final long expectedCompleted = completedBefore + 1;
        assertBusy(
            () -> assertEquals("the ticket's admission ends the parked wait once", expectedCompleted, getQueueCompletions(group.id)),
            30,
            TimeUnit.SECONDS
        );
        awaitDrained(group);
        assertEquals("no ticket is left at the owner", 0, ownedHeldTickets(owner, group.bucketKey));
    }

    // A search parked by node_limit stays queued when its group switches to shared_limit. The next maintenance pass tickets
    // its bucket at the owner, a remote node, and the ticket's grant for the free shared slot admits it.
    public void testThrottleTierSwitchKeepsQueuedSearchForTheSharedTier() throws Exception {
        String name = "tier_switch_keep_group";
        String groupId = "wlm_tier_switch_keep_group";
        String indexName = "tier_switch_keep_index";
        setWlmMode("enabled");

        // Find the bucket's owner under the shared config first, so the search can park on another coordinator. The owner
        // depends only on the cluster's nodes, so it stays the same through the config changes below.
        SharedGroup group = setUpSharedOnlyGroup(name, groupId, indexName, indexName, 1, 5);
        String coordinator = nodeOtherThan(findBucketOwner(group, indexName));

        // node_limit=1 with a queue, so a second search through the same coordinator parks on the node tier.
        Settings nodeOnly = Settings.builder().put(WorkloadGroupThrottleSettings.NODE_LIMIT.getKey(), 1).build();
        updateWorkloadGroupInClusterState(PUT, createThrottledGroup(name, groupId, nodeOnly, 5));

        List<ScriptedBlockPlugin> plugins = initBlockFactory();
        ActionFuture<SearchResponse> first;
        ActionFuture<SearchResponse> second;
        try {
            // The first search holds the coordinator's only node permit.
            first = blockingSearch(coordinator, indexName).execute();
            assertBusy(
                () -> assertTrue("the first search should reach the blocking script", blockedCount(plugins) >= 1),
                30,
                TimeUnit.SECONDS
            );

            long throttledBefore = getThrottled(groupId);
            long completedBefore = getQueueCompletions(groupId);
            second = blockingSearch(coordinator, indexName).execute();
            assertBusy(
                () -> assertEquals("the second search should park on the node tier", 1, getQueueCurrent(groupId)),
                30,
                TimeUnit.SECONDS
            );

            Settings sharedOnly = Settings.builder().put(WorkloadGroupThrottleSettings.SHARED_LIMIT.getKey(), group.limit).build();
            updateWorkloadGroupInClusterState(PUT, createThrottledGroup(name, groupId, sharedOnly, 5));

            // The first search holds its node permit and the new config has no node tier, so a second blocked script means the
            // parked search was admitted, and the shared permit it holds shows that the shared tier admitted it.
            assertBusy(() -> assertTrue("the parked search should be admitted", blockedCount(plugins) >= 2), 30, TimeUnit.SECONDS);
            assertEquals("the shared tier admitted the parked search", 1, sharedInFlight(group.bucketKey));
            assertEquals("the queue is empty", 0, getQueueCurrent(groupId));
            assertEquals("the parked wait ended once", completedBefore + 1, getQueueCompletions(groupId));
            assertEquals("a parked search is not throttled", throttledBefore, getThrottled(groupId));
        } finally {
            disableBlocks(plugins);
        }
        assertNotNull(first.actionGet(TIMEOUT));
        assertNotNull(second.actionGet(TIMEOUT));
        awaitDrained(group);
    }

    // A search parks on a coordinator while its ticket waits at the owner, and the owner then leaves the cluster. Its held
    // ticket ends (answered not_owner as the owner stops, or failed with the connection), and once the coordinator applies
    // the new ring it sends a fresh ticket to the bucket's new owner. That owner never counted the permit of the search that
    // still runs, so it grants the ticket at once, which is the accepted rebalance effect of an owner that leaves, and the
    // parked search is admitted through it.
    public void testParkedSearchFollowsItsBucketWhenTheOwnerLeaves() throws Exception {
        String indexName = "owner_leaves_index";
        setWlmMode("enabled");
        SharedGroup group = setUpSharedOnlyGroup("owner_leaves_group", "wlm_owner_leaves_group", indexName, indexName, 1, 5);
        String owner = findBucketOwner(group, indexName);
        String firstCoordinator = nodeOtherThan(owner);
        String coordinator = nodeOtherThan(owner, firstCoordinator);
        List<String> survivors = List.of(firstCoordinator, coordinator);
        // Stopping the owner then fails no shard of any search.
        moveShardsOff(owner);

        List<ScriptedBlockPlugin> plugins = initBlockFactory();
        ActionFuture<SearchResponse> first;
        ActionFuture<SearchResponse> second;
        try {
            first = holdSharedPermit(firstCoordinator, indexName, plugins);
            // Counted on the two coordinators only, since the owner's own counts leave with it.
            long throttledBefore = groupStatOn(survivors, group.id, WorkloadGroupStatsHolder::getThrottled);
            long completedBefore = groupStatOn(survivors, group.id, WorkloadGroupStatsHolder::getQueueCompletions);
            long rejectedBefore = groupStatOn(survivors, group.id, WorkloadGroupStatsHolder::getQueueRejections);

            ActionFuture<SearchResponse> secondSearch = blockingSearch(coordinator, indexName).execute();
            second = secondSearch;
            assertBusy(
                () -> assertTrue(
                    "the second search should wait with its ticket held at the owner",
                    (getQueueCurrent(group.id) == 1 && ownedHeldTickets(owner, group.bucketKey) == 1) || secondSearch.isDone()
                ),
                30,
                TimeUnit.SECONDS
            );
            assertFalse("a request denied at the shared limit must park, not complete", secondSearch.isDone());

            internalCluster().stopRandomNode(InternalTestCluster.nameFilter(owner));
            ensureStableCluster(2);

            // The first search still holds its script, so a second blocked script means the parked search was admitted.
            assertBusy(
                () -> assertTrue("the parked search should be admitted through the new owner", blockedCount(plugins) >= 2),
                30,
                TimeUnit.SECONDS
            );
            String newOwner = bucketOwner(group);
            assertEquals("the new owner counts only the search its ticket admitted", 1, sharedInFlight(group.bucketKey));
            assertEquals("and holds no ticket", 0, ownedHeldTickets(newOwner, group.bucketKey));
            assertEquals("the queue is empty", 0, getQueueCurrent(group.id));
            assertEquals(
                "the parked wait ended once",
                completedBefore + 1,
                groupStatOn(survivors, group.id, WorkloadGroupStatsHolder::getQueueCompletions)
            );
            assertEquals(
                "a parked search is not throttled",
                throttledBefore,
                groupStatOn(survivors, group.id, WorkloadGroupStatsHolder::getThrottled)
            );
            assertEquals(
                "nor rejected from the queue",
                rejectedBefore,
                groupStatOn(survivors, group.id, WorkloadGroupStatsHolder::getQueueRejections)
            );
        } finally {
            disableBlocks(plugins);
        }
        assertNotNull(first.actionGet(TIMEOUT));
        assertNotNull(second.actionGet(TIMEOUT));
        awaitDrained(group);
    }

    // Helpers

    /**
     * Creates a group throttled only by {@code shared_limit} (so every admitted request consults the bucket owner), a rule
     * tagging {@code rulePattern} into it, and {@code indexName} with one document; then waits until a search through every
     * coordinator is tagged and the probes' permits have drained.
     */
    private SharedGroup setUpSharedOnlyGroup(String name, String groupId, String rulePattern, String indexName, int sharedLimit)
        throws Exception {
        return setUpSharedOnlyGroup(name, groupId, rulePattern, indexName, sharedLimit, 0);
    }

    // As above, with queue.size_per_bucket (0 = no queue).
    private SharedGroup setUpSharedOnlyGroup(
        String name,
        String groupId,
        String rulePattern,
        String indexName,
        int sharedLimit,
        int queueSizePerBucket
    ) throws Exception {
        SharedGroup group = new SharedGroup(groupId, sharedLimit);
        Settings throttling = Settings.builder().put(WorkloadGroupThrottleSettings.SHARED_LIMIT.getKey(), sharedLimit).build();
        updateWorkloadGroupInClusterState(PUT, createThrottledGroup(name, groupId, throttling, queueSizePerBucket));
        assertBusy(() -> {
            boolean present = client().admin().cluster().prepareState().get().getState().metadata().workloadGroups().containsKey(groupId);
            assertTrue("workload group not yet applied in cluster state", present);
        }, 30, TimeUnit.SECONDS);

        FeatureType featureType = AutoTaggingRegistry.getFeatureType(WorkloadGroupFeatureType.NAME);
        createRule(groupId + "_rule", name + " rule", rulePattern, featureType, groupId);
        indexDocument(indexName);

        // Rule refresh is asynchronous per node, and an untagged search bypasses throttling: poll every coordinator until a
        // search through it is tagged to the group (its completions advance).
        for (String node : internalCluster().getNodeNames()) {
            assertBusy(() -> {
                long before = getCompletions(groupId);
                try {
                    client(node).prepareSearch(indexName).setQuery(QueryBuilders.matchAllQuery()).get();
                } catch (Exception e) {
                    // Remote releases are fire-and-forget, so the previous probe's permit may still be held and throttle
                    // this one. assertBusy only retries on AssertionError, so convert that 429; anything else is real.
                    Throwable rejection = ExceptionsHelper.unwrap(e, OpenSearchRejectedExecutionException.class);
                    assertNull("transient throttle during propagation probe — retry: " + e, rejection);
                    throw e;
                }
                long after = getCompletions(groupId);
                assertTrue("search via [" + node + "] not yet tagged to the throttled workload group", after > before);
            }, 30, TimeUnit.SECONDS);
        }

        // Wait for the probes' asynchronous releases so they can't occupy a slot the test needs.
        awaitDrained(group);
        return group;
    }

    /** Starts a blocking search through {@code node} and returns it once it holds a shared permit (reached the script). */
    private ActionFuture<SearchResponse> holdSharedPermit(String node, String indexName, List<ScriptedBlockPlugin> plugins)
        throws Exception {
        int blockedBefore = blockedCount(plugins);
        ActionFuture<SearchResponse> search = blockingSearch(node, indexName).execute();
        assertBusy(
            () -> assertTrue("search neither blocked nor completed yet", search.isDone() || blockedCount(plugins) > blockedBefore),
            30,
            TimeUnit.SECONDS
        );
        assertFalse("search completed before reaching the blocking script", search.isDone());
        return search;
    }

    // The owner of the group's bucket, found while a search holds one of the bucket's shared permits. That search then completes.
    private String findBucketOwner(SharedGroup group, String indexName) throws Exception {
        List<ScriptedBlockPlugin> plugins = initBlockFactory();
        ActionFuture<SearchResponse> holder;
        String owner;
        try {
            holder = holdSharedPermit(internalCluster().getNodeNames()[0], indexName, plugins);
            owner = bucketOwner(group);
        } finally {
            disableBlocks(plugins);
        }
        assertNotNull(holder.actionGet(TIMEOUT));
        awaitDrained(group);
        return owner;
    }

    // The node holding the bucket's permit records. Only the owner holds any, so a search must hold a permit when this runs.
    private String bucketOwner(SharedGroup group) {
        List<String> owners = new ArrayList<>();
        for (String node : internalCluster().getNodeNames()) {
            if (internalCluster().getInstance(WorkloadGroupSharedThrottleService.class, node).ownedInFlight(group.bucketKey) > 0) {
                owners.add(node);
            }
        }
        assertEquals("exactly one node should hold the bucket's permits", 1, owners.size());
        return owners.get(0);
    }

    // The first node that is none of the given ones.
    private String nodeOtherThan(String... nodes) {
        List<String> excluded = List.of(nodes);
        return Arrays.stream(internalCluster().getNodeNames()).filter(name -> excluded.contains(name) == false).findFirst().orElseThrow();
    }

    private static void assertSharedLimitRejection(Throwable failure, SharedGroup group) {
        Throwable rejection = ExceptionsHelper.unwrap(failure, OpenSearchRejectedExecutionException.class);
        assertNotNull("expected a throttle rejection but was: " + failure, rejection);
        assertTrue(rejection.getMessage(), rejection.getMessage().contains("reached its shared limit of " + group.limit));
    }

    // Permit records for a bucket summed over every node; only the owner holds any, since these tests never move it.
    private int sharedInFlight(String bucketKey) {
        int total = 0;
        for (String node : internalCluster().getNodeNames()) {
            total += internalCluster().getInstance(WorkloadGroupSharedThrottleService.class, node).ownedInFlight(bucketKey);
        }
        return total;
    }

    /** A shared-only test group and its bucket. */
    private static final class SharedGroup {
        final String id;
        final String bucketKey;
        final int limit;

        SharedGroup(String id, int limit) {
            this.id = id;
            this.bucketKey = id + ":" + WorkloadGroupThrottleSettings.GROUP_SCOPE + ":" + WorkloadGroupThrottleSettings.GROUP_SCOPE;
            this.limit = limit;
        }
    }

    // The tickets the node holds attached for the bucket, whoever sent them.
    private int ownedHeldTickets(String node, String bucketKey) {
        return internalCluster().getInstance(WorkloadGroupSharedThrottleService.class, node).ownedHeldTickets(bucketKey);
    }

    // The keys an acquire answer carries, read from its wire form, since its class is not visible here.
    private static Map<String, Object> answerBody(TransportResponse response) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            response.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                return in.readMap(StreamInput::readString, StreamInput::readGenericValue);
            }
        }
    }

    // Wraps a held acquire's channel so its answer is passed to answers as its outcome, "granted", "expired", "not_owner",
    // "cancelled" or "denied", or "failed" for an exception.
    private static TransportChannel answerRecordingChannel(TransportChannel channel, Consumer<String> answers) {
        return new TransportChannel() {
            @Override
            public String getProfileName() {
                return channel.getProfileName();
            }

            @Override
            public String getChannelType() {
                return channel.getChannelType();
            }

            @Override
            public void sendResponse(TransportResponse response) throws IOException {
                final Map<String, Object> body = answerBody(response);
                final String outcome = List.of("granted", "expired", "not_owner", "cancelled")
                    .stream()
                    .filter(key -> Boolean.TRUE.equals(body.get(key)))
                    .findFirst()
                    .orElse("denied");
                answers.accept(outcome);
                channel.sendResponse(response);
            }

            @Override
            public void sendResponse(Exception exception) throws IOException {
                answers.accept("failed");
                channel.sendResponse(exception);
            }
        };
    }

    // Excludes the node from shard allocation and waits until it holds no shard copy.
    private void moveShardsOff(String node) throws Exception {
        assertAcked(
            client().admin()
                .cluster()
                .prepareUpdateSettings()
                .setPersistentSettings(Settings.builder().put("cluster.routing.allocation.exclude._name", node))
                .get()
        );
        String nodeId = internalCluster().clusterService(node).localNode().getId();
        assertBusy(() -> {
            for (ShardRouting shard : client().admin().cluster().prepareState().get().getState().routingTable().allShards()) {
                assertNotEquals("a shard copy is still on [" + node + "]: " + shard, nodeId, shard.currentNodeId());
            }
        }, 30, TimeUnit.SECONDS);
        ensureGreen();
    }

    // A group stat summed over the named nodes only.
    private long groupStatOn(List<String> nodeNames, String groupId, ToLongFunction<WorkloadGroupStatsHolder> stat) throws Exception {
        String[] nodeIds = nodeNames.stream()
            .map(name -> internalCluster().clusterService(name).localNode().getId())
            .toArray(String[]::new);
        WlmStatsResponse response = client().execute(WlmStatsAction.INSTANCE, new WlmStatsRequest(nodeIds, Set.of(groupId), null)).get();
        assertEquals("every named node answered", nodeIds.length, response.getNodes().size());
        long total = 0;
        for (WlmStats nodeStats : response.getNodes()) {
            WorkloadGroupStatsHolder holder = nodeStats.getWorkloadGroupStats().getStats().get(groupId);
            if (holder != null) {
                total += stat.applyAsLong(holder);
            }
        }
        return total;
    }

    /** Waits until the owner holds no permit for the bucket. */
    private void awaitDrained(SharedGroup group) throws Exception {
        assertBusy(
            () -> assertEquals("shared in-flight count on the bucket owner", 0, sharedInFlight(group.bucketKey)),
            30,
            TimeUnit.SECONDS
        );
    }

    /**
     * Registers the shared tier's test timings, so the tests can change them. A node rejects these keys unless a plugin
     * registers them.
     */
    public static class SharedThrottleTimingsPlugin extends Plugin {
        // The same keys and defaults as WorkloadGroupSharedThrottleService's unregistered timing settings.
        static final Setting<TimeValue> SHARED_ACQUIRE_TIMEOUT = Setting.timeSetting(
            "wlm.workload_group.throttle.shared_acquire_timeout",
            TimeValue.timeValueMillis(200),
            Setting.Property.NodeScope
        );
        static final Setting<TimeValue> SHARED_MAINTENANCE_INTERVAL = Setting.timeSetting(
            "wlm.workload_group.throttle.shared_maintenance_interval",
            TimeValue.timeValueSeconds(1),
            Setting.Property.NodeScope
        );

        @Override
        public List<Setting<?>> getSettings() {
            return List.of(SHARED_ACQUIRE_TIMEOUT, SHARED_MAINTENANCE_INTERVAL);
        }
    }
}
