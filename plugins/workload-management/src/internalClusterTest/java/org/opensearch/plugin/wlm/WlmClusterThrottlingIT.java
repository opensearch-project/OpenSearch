/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.wlm;

import org.opensearch.ExceptionsHelper;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.cluster.metadata.WorkloadGroup;
import org.opensearch.common.action.ActionFuture;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.plugin.wlm.rule.WorkloadGroupFeatureType;
import org.opensearch.plugins.Plugin;
import org.opensearch.rule.autotagging.AutoTaggingRegistry;
import org.opensearch.rule.autotagging.FeatureType;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.transport.TransportService;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService;
import org.opensearch.wlm.WorkloadGroupThrottleSettings;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * End-to-end tests of cluster-level ({@code shared_limit}) WLM throttling, where one owner node enforces a bucket's
 * cluster-wide in-flight count whichever coordinator a request lands on. Outside the node-tier phase of the tier-switch
 * test, the groups set only {@code shared_limit}, so every admitted request consults the owner, through both the local
 * short-circuit and the remote acquire RPC.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 3, numClientNodes = 0, supportsDedicatedMasters = false)
public class WlmClusterThrottlingIT extends WlmThrottlingIntegTestCase {

    // The action name of WorkloadGroupSharedThrottleService's waiter registration, which is package-private. A stale copy
    // fails the test, since MockTransportService rejects a handling behavior for an action with no registered handler.
    private static final String REGISTER_WAITER_ACTION = "internal:wlm/throttle/shared/register_waiter";

    @Override
    protected Settings nodeSettings(int nodeOrdinal) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal))
            // Blocked fills occupy SEARCH threads on the shard's node, and remote grants continue on the coordinator's
            // SEARCH pool. With a randomized node.processors=1 (2 threads) a grant would queue behind the fills and
            // deadlock the round, so leave headroom.
            .put("thread_pool.search.size", 4)
            // Wide acquire timeout so a CI stall is not reported as "cluster-wide throttle unavailable" mid-assertion.
            .put(SharedAcquireTimeoutPlugin.SHARED_ACQUIRE_TIMEOUT.getKey(), TIMEOUT)
            .build();
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(SharedAcquireTimeoutPlugin.class);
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

    /**
     * A request denied at the shared limit of a shared-only group parks, and the owner's pushed grant is the only way it can
     * complete. The request parks on a coordinator that does not own the bucket, so the grant crosses the wire. The owner
     * refuses waiter registrations, so the coordinator's waiter reconcile cannot get the request admitted instead.
     */
    public void testSharedTierQueuesAndDrainsViaOwnerPush() throws Exception {
        String indexName = "shared_queue_index";
        setWlmMode("enabled");

        // With shared_limit=1 and no node_limit, one request runs cluster-wide and the rest park until the owner pushes a grant.
        SharedGroup group = setUpSharedOnlyGroup("shared_queue_test_group", "wlm_shared_queue_group", indexName, indexName, 1, 5);

        List<ScriptedBlockPlugin> plugins = initBlockFactory();
        ActionFuture<SearchResponse> first;
        ActionFuture<SearchResponse> second;
        long completedBefore;
        try {
            // First search fills the single cluster-wide shared slot and blocks in-flight.
            String firstCoordinator = internalCluster().getNodeNames()[0];
            first = holdSharedPermit(firstCoordinator, indexName, plugins);
            String owner = bucketOwner(group);
            String coordinator = nodeOtherThan(owner, firstCoordinator);
            // Every waiter reconcile pass, about every 5s, registers the coordinator with the owner again, and the owner then
            // offers any free slot. Refusing those registrations leaves the grant that the first search's release pushes as
            // the only way to admit the parked search.
            MockTransportService ownerTransport = (MockTransportService) internalCluster().getInstance(TransportService.class, owner);
            ownerTransport.addRequestHandlingBehavior(
                REGISTER_WAITER_ACTION,
                (handler, request, channel, task) -> channel.sendResponse(new IllegalStateException("registration refused by the test"))
            );

            long throttledBefore = getThrottled(group.id);
            completedBefore = getQueueCompletions(group.id);

            // The second search, on another coordinator, parks instead of getting a 429.
            ActionFuture<SearchResponse> secondSearch = blockingSearch(coordinator, indexName).execute();
            second = secondSearch;
            assertBusy(
                () -> assertTrue("second search should be parked in the queue", getQueueCurrent(group.id) == 1 || secondSearch.isDone()),
                30,
                TimeUnit.SECONDS
            );
            assertFalse("a request denied at the shared limit must park, not complete", secondSearch.isDone());
            assertEquals("a parked request must not be counted as throttled", throttledBefore, getThrottled(group.id));
            assertEquals("the parked request's wait has not ended", completedBefore, getQueueCompletions(group.id));
        } finally {
            // The first search frees the shared slot, and with no node tier only the owner's pushed grant can admit the second.
            disableBlocks(plugins);
        }
        assertNotNull("the first (blocking) search must complete", first.actionGet(TIMEOUT));
        assertNotNull("the parked second search must be admitted via owner-push and complete", second.actionGet(TIMEOUT));

        assertBusy(() -> assertEquals("queue must drain to empty", 0, getQueueCurrent(group.id)), 30, TimeUnit.SECONDS);
        final long expectedCompleted = completedBefore + 1;
        assertBusy(
            () -> assertEquals("the owner-push admission ends the parked wait once", expectedCompleted, getQueueCompletions(group.id)),
            30,
            TimeUnit.SECONDS
        );
        awaitDrained(group);
    }

    /**
     * A search parked by {@code node_limit} stays queued when its group switches to {@code shared_limit}, and the shared tier
     * then admits it. The bucket's owner does not know about the search, so the coordinator's backstop pass registers the
     * bucket with the owner, which then pushes the coordinator a grant for the free shared slot. The search parks on a
     * coordinator that does not own the bucket, so the registration and the grant cross the wire.
     */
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

            // The first search still holds its node permit, and the new config has no node tier. So a second blocked script
            // means the parked search was admitted, and the shared permit it holds shows the shared tier admitted it.
            // Releasing the backlog would have run it without one.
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
        setUpGroup(createThrottledGroup(name, groupId, throttling, queueSizePerBucket), rulePattern, indexName);
        // Wait for the probes' asynchronous releases so they can't occupy a slot the test needs.
        awaitDrained(group);
        return group;
    }

    /**
     * Puts {@code workloadGroup} in the cluster state, adds a rule tagging {@code rulePattern} into it, creates
     * {@code indexName} with one document, and waits until a search through every coordinator is tagged to the group.
     */
    private void setUpGroup(WorkloadGroup workloadGroup, String rulePattern, String indexName) throws Exception {
        String groupId = workloadGroup.get_id();
        updateWorkloadGroupInClusterState(PUT, workloadGroup);
        assertBusy(() -> {
            boolean present = client().admin().cluster().prepareState().get().getState().metadata().workloadGroups().containsKey(groupId);
            assertTrue("workload group not yet applied in cluster state", present);
        }, 30, TimeUnit.SECONDS);

        FeatureType featureType = AutoTaggingRegistry.getFeatureType(WorkloadGroupFeatureType.NAME);
        createRule(groupId + "_rule", workloadGroup.getName() + " rule", rulePattern, featureType, groupId);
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

    /** Waits until the owner holds no permit for the bucket. */
    private void awaitDrained(SharedGroup group) throws Exception {
        assertBusy(
            () -> assertEquals("shared in-flight count on the bucket owner", 0, sharedInFlight(group.bucketKey)),
            30,
            TimeUnit.SECONDS
        );
    }

    /**
     * Registers the shared tier's acquire-timeout setting, so the tests can widen it. A node rejects the key unless a plugin
     * registers it.
     */
    public static class SharedAcquireTimeoutPlugin extends Plugin {
        // The same key as WorkloadGroupSharedThrottleService's unregistered acquire-timeout setting.
        static final Setting<TimeValue> SHARED_ACQUIRE_TIMEOUT = Setting.timeSetting(
            "wlm.workload_group.throttle.shared_acquire_timeout",
            TimeValue.timeValueMillis(200),
            Setting.Property.NodeScope
        );

        @Override
        public List<Setting<?>> getSettings() {
            return List.of(SHARED_ACQUIRE_TIMEOUT);
        }
    }
}
