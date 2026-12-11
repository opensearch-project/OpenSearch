/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.wlm;

import org.opensearch.ExceptionsHelper;
import org.opensearch.action.DocWriteResponse;
import org.opensearch.action.admin.cluster.settings.ClusterUpdateSettingsRequest;
import org.opensearch.action.admin.cluster.wlm.WlmStatsAction;
import org.opensearch.action.admin.cluster.wlm.WlmStatsRequest;
import org.opensearch.action.admin.cluster.wlm.WlmStatsResponse;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.action.search.SearchRequestBuilder;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.cluster.metadata.WorkloadGroup;
import org.opensearch.common.action.ActionFuture;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.plugin.wlm.WlmNodeThrottlingIT.ScriptedBlockPlugin;
import org.opensearch.plugin.wlm.rule.WorkloadGroupFeatureType;
import org.opensearch.plugins.Plugin;
import org.opensearch.plugins.PluginsService;
import org.opensearch.rule.RuleAttribute;
import org.opensearch.rule.RuleFrameworkPlugin;
import org.opensearch.rule.RulePersistenceServiceRegistry;
import org.opensearch.rule.RuleRoutingServiceRegistry;
import org.opensearch.rule.action.CreateRuleAction;
import org.opensearch.rule.action.CreateRuleRequest;
import org.opensearch.rule.autotagging.AutoTaggingRegistry;
import org.opensearch.rule.autotagging.AutoTaggingRegistryTestUtils;
import org.opensearch.rule.autotagging.FeatureType;
import org.opensearch.rule.autotagging.Rule;
import org.opensearch.script.Script;
import org.opensearch.script.ScriptType;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.wlm.MutableWorkloadGroupFragment;
import org.opensearch.wlm.ResourceType;
import org.opensearch.wlm.WorkloadGroupQueueSettings;
import org.opensearch.wlm.WorkloadGroupThrottleSettings;
import org.opensearch.wlm.WorkloadManagementSettings;
import org.opensearch.wlm.stats.WlmStats;
import org.opensearch.wlm.stats.WorkloadGroupStats.WorkloadGroupStatsHolder;
import org.joda.time.Instant;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.ToLongFunction;

import static org.opensearch.index.query.QueryBuilders.scriptQuery;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

/**
 * End-to-end tests for WLM request queueing on top of node-level throttling. With {@code node_limit=1}, a second concurrent
 * search parks in the queue instead of getting a 429, and is admitted once the first search frees the permit.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class WlmQueueingIT extends OpenSearchIntegTestCase {

    private static final TimeValue TIMEOUT = new TimeValue(30, TimeUnit.SECONDS);
    private static final String PUT = "PUT";

    @Override
    protected Settings nodeSettings(int nodeOrdinal) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal))
            // Keep the WLM service loop, which also runs the queue backstop sweep on every run (WorkloadGroupService#doRun),
            // from running during a test. Otherwise the backstop admits a parked search within a second even if the primary
            // path a test names (the node-completion handoff, or a live-configuration release) were broken. The backstop has
            // unit coverage.
            .put(WorkloadManagementSettings.QUERYGROUP_SERVICE_RUN_INTERVAL_SETTING.getKey(), TimeValue.timeValueHours(1).millis())
            .build();
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(WlmAutoTaggingIT.TestWorkloadManagementPlugin.class);
        plugins.add(RuleFrameworkPlugin.class);
        plugins.add(ScriptedBlockPlugin.class);
        return plugins;
    }

    @Before
    public void registerFeatureTypeIfMissingOnAllNodes() {
        FeatureType featureType = WlmAutoTaggingIT.TestWorkloadManagementPlugin.featureType;
        AutoTaggingRegistryTestUtils.replaceFeatureType(featureType);

        for (String node : internalCluster().getNodeNames()) {
            RulePersistenceServiceRegistry persistenceRegistry = internalCluster().getInstance(RulePersistenceServiceRegistry.class, node);
            RuleRoutingServiceRegistry routingRegistry = internalCluster().getInstance(RuleRoutingServiceRegistry.class, node);
            try {
                routingRegistry.getRuleRoutingService(featureType);
            } catch (IllegalArgumentException ex) {
                persistenceRegistry.register(featureType, WlmAutoTaggingIT.TestWorkloadManagementPlugin.rulePersistenceService);
                routingRegistry.register(featureType, WlmAutoTaggingIT.TestWorkloadManagementPlugin.ruleRoutingService);
            }
        }
    }

    @After
    public void clearWlmModeSetting() throws Exception {
        Settings.Builder builder = Settings.builder().putNull(WorkloadManagementSettings.WLM_MODE_SETTING.getKey());
        assertAcked(client().admin().cluster().prepareUpdateSettings().setPersistentSettings(builder).get());
    }

    public void testSecondConcurrentSearchQueuedThenAdmitted() throws Exception {
        String workloadGroupId = "wlm_queue_group";
        String indexName = "queue_index";
        setUpQueueingGroup("queue_test_group", workloadGroupId, indexName, 5);

        List<ScriptedBlockPlugin> plugins = initBlockFactory();
        ActionFuture<SearchResponse> firstBlocked;
        ActionFuture<SearchResponse> secondQueued;
        long completedBefore;
        try {
            // First search blocks in the query phase, holding the single permit.
            firstBlocked = blockingSearch(indexName).execute();
            awaitForBlock(plugins);

            completedBefore = getQueueCompletions(workloadGroupId);
            long throttledBefore = getThrottled(workloadGroupId);

            // The second search parks instead of being rejected.
            secondQueued = blockingSearch(indexName).execute();
            assertBusy(
                () -> assertEquals("second search should be parked in the queue", 1, getQueueCurrent(workloadGroupId)),
                30,
                TimeUnit.SECONDS
            );
            // It was queued, not throttle-rejected.
            assertEquals("a queued request must not be counted as throttled", throttledBefore, getThrottled(workloadGroupId));
            // queue.completions counts a wait only when it ends, so the still-parked request is not in it yet.
            assertEquals("the parked request's wait has not ended", completedBefore, getQueueCompletions(workloadGroupId));
        } finally {
            // The first search completes and the node-completion handoff admits the parked second search.
            disableBlocks(plugins);
        }
        assertNotNull(firstBlocked.actionGet(TIMEOUT));
        assertNotNull("the queued search must be admitted and complete once a permit frees", secondQueued.actionGet(TIMEOUT));

        assertEquals("queue must drain to empty", 0, getQueueCurrent(workloadGroupId));
        // Wait-time amounts are covered by WorkloadGroupQueueServiceTests#testEveryAdmissionPathRecordsTheWaitOnce.
        assertEquals("exactly one wait ended, counted once", completedBefore + 1, getQueueCompletions(workloadGroupId));
    }

    public void testQueueFullRejectsWith429() throws Exception {
        String workloadGroupId = "wlm_queuefull_group";
        String indexName = "queuefull_index";
        // One search runs and one waits in the single queue slot, so a third is rejected.
        setUpQueueingGroup("queuefull_test_group", workloadGroupId, indexName, 1);

        List<ScriptedBlockPlugin> plugins = initBlockFactory();
        ActionFuture<SearchResponse> firstBlocked;
        ActionFuture<SearchResponse> secondQueued;
        try {
            // First search blocks, holding the permit.
            firstBlocked = blockingSearch(indexName).execute();
            awaitForBlock(plugins);

            // Second search parks (fills the single queue slot).
            secondQueued = blockingSearch(indexName).execute();
            assertBusy(() -> assertEquals("second search should be parked", 1, getQueueCurrent(workloadGroupId)), 30, TimeUnit.SECONDS);

            long queueRejectionsBefore = getQueueRejections(workloadGroupId);

            // A third concurrent search finds the permit taken and the queue full, so it gets the throttle 429 naming the full queue.
            Throwable rejection = expectThrows(Throwable.class, () -> blockingSearch(indexName).execute().actionGet(TIMEOUT));
            Throwable cause = ExceptionsHelper.unwrap(rejection, OpenSearchRejectedExecutionException.class);
            assertNotNull("Expected an OpenSearchRejectedExecutionException in the cause chain but was: " + rejection, cause);
            assertEquals(
                "Request throttled: workload group [queuefull_test_group] reached its per-node limit of 1 concurrent requests, "
                    + "and its request queue is full.",
                cause.getMessage()
            );
            assertEquals(
                "queue-full rejection should increment queue.rejections",
                queueRejectionsBefore + 1,
                getQueueRejections(workloadGroupId)
            );
        } finally {
            // The first and the queued second both complete.
            disableBlocks(plugins);
        }
        assertNotNull(firstBlocked.actionGet(TIMEOUT));
        assertNotNull(secondQueued.actionGet(TIMEOUT));
    }

    public void testCancelAfterTimeIntervalEvictsQueuedSearch() throws Exception {
        String workloadGroupId = "wlm_queue_cancel_group";
        String indexName = "queue_cancel_index";
        setUpQueueingGroup("queue_cancel_group", workloadGroupId, indexName, 5);

        List<ScriptedBlockPlugin> plugins = initBlockFactory();
        ActionFuture<SearchResponse> firstBlocked;
        try {
            firstBlocked = blockingSearch(indexName).execute();
            awaitForBlock(plugins);
            long completedBefore = getQueueCompletions(workloadGroupId);
            long throttledBefore = getThrottled(workloadGroupId);
            long rejectionsBefore = getQueueRejections(workloadGroupId);
            long waitBefore = getQueueWaitTimeMillis(workloadGroupId);

            // There is no queue timeout. cancel_after_time_interval, armed in TransportSearchAction#doExecute before
            // admission, bounds a parked request. The queue message and stats below prove it parked.
            ActionFuture<SearchResponse> parked = blockingSearch(indexName).setCancelAfterTimeInterval(TimeValue.timeValueSeconds(4))
                .execute();

            Exception failure = expectThrows(Exception.class, () -> parked.actionGet(TIMEOUT));
            Throwable cancelled = ExceptionsHelper.unwrap(failure, TaskCancelledException.class);
            assertNotNull("Expected a TaskCancelledException in the cause chain but was: " + failure, cancelled);
            assertEquals(
                "cancelled task while waiting for a WLM throttle permit, with reason: Cancellation timeout of 4s is expired",
                cancelled.getMessage()
            );
            // The first search still holds the only permit, so only the task-cancellation callback can have completed the
            // parked search (a freed permit would fail it with the same message via admit's cancellation re-check).
            assertFalse("the first search must still hold the only permit", firstBlocked.isDone());

            assertEquals("eviction removes the parked request", 0, getQueueCurrent(workloadGroupId));
            // The eviction recorded the wait, and counted it in queue.completions, before failing the request.
            assertEquals("the cancelled request's wait ended once", completedBefore + 1, getQueueCompletions(workloadGroupId));
            long waitAfter = getQueueWaitTimeMillis(workloadGroupId);
            assertThat("the eviction records how long the cancelled request waited", waitAfter, greaterThan(waitBefore));
            assertEquals("a cancelled request is not a throttle rejection", throttledBefore, getThrottled(workloadGroupId));
            assertEquals("a cancelled request is not a queue rejection", rejectionsBefore, getQueueRejections(workloadGroupId));
        } finally {
            disableBlocks(plugins);
        }
        assertNotNull(firstBlocked.actionGet(TIMEOUT));
    }

    public void testThrottleTierSwitchReleasesQueuedSearch() throws Exception {
        String workloadGroupId = "wlm_tier_switch_release_group";
        String indexName = "tier_switch_release_index";
        setUpQueueingGroup("tier_switch_release_group", workloadGroupId, indexName, 5);

        List<ScriptedBlockPlugin> plugins = initBlockFactory();
        ActionFuture<SearchResponse> firstBlocked;
        ActionFuture<SearchResponse> secondQueued;
        try {
            firstBlocked = blockingSearch(indexName).execute();
            awaitBlockedCount(plugins, 1);

            long completedBefore = getQueueCompletions(workloadGroupId);
            secondQueued = blockingSearch(indexName).execute();
            assertBusy(() -> assertEquals("second search should be parked", 1, getQueueCurrent(workloadGroupId)), 30, TimeUnit.SECONDS);

            Settings sharedOnlyThrottling = Settings.builder().put(WorkloadGroupThrottleSettings.SHARED_LIMIT.getKey(), 1).build();
            WorkloadGroup sharedOnly = createQueueingWorkloadGroup("tier_switch_release_group", workloadGroupId, sharedOnlyThrottling, 5);
            updateWorkloadGroupInClusterState(PUT, sharedOnly);

            // The first search still holds the old node permit and the backstop sweep is off (see nodeSettings), so reaching
            // two blocked scripts proves the cluster-change callback released the old backlog.
            awaitBlockedCount(plugins, 2);
            assertEquals("tier switch must empty the old queue", 0, getQueueCurrent(workloadGroupId));
            assertEquals("the release ends the parked wait once", completedBefore + 1, getQueueCompletions(workloadGroupId));
        } finally {
            disableBlocks(plugins);
        }
        assertNotNull(firstBlocked.actionGet(TIMEOUT));
        assertNotNull(secondQueued.actionGet(TIMEOUT));
    }

    public void testScrollPageQueuedThenAdmitted() throws Exception {
        String workloadGroupId = "wlm_queue_scroll_group";
        String indexName = "queue_scroll_index";
        setUpQueueingGroup("queue_scroll_group", workloadGroupId, indexName, 5);

        // Open a scroll context with a cheap query, so the initial search returns its permit at once.
        String scrollId = client().prepareSearch(indexName)
            .setQuery(QueryBuilders.matchAllQuery())
            .setSize(1)
            .setScroll(TIMEOUT)
            .get()
            .getScrollId();
        try {
            List<ScriptedBlockPlugin> plugins = initBlockFactory();
            ActionFuture<SearchResponse> firstBlocked;
            ActionFuture<SearchResponse> page;
            long completedBefore;
            try {
                // The first search blocks, holding the only permit.
                firstBlocked = blockingSearch(indexName).execute();
                awaitForBlock(plugins);
                completedBefore = getQueueCompletions(workloadGroupId);
                long throttledBefore = getThrottled(workloadGroupId);

                // A scroll page at the limit waits in the queue like any other search instead of being rejected.
                page = client().prepareSearchScroll(scrollId).setScroll(TIMEOUT).execute();
                assertBusy(
                    () -> assertEquals("the scroll page should be parked", 1, getQueueCurrent(workloadGroupId)),
                    30,
                    TimeUnit.SECONDS
                );
                assertFalse("a parked scroll page must not complete", page.isDone());
                assertEquals("a parked scroll page is not throttled", throttledBefore, getThrottled(workloadGroupId));
            } finally {
                disableBlocks(plugins);
            }
            assertNotNull(firstBlocked.actionGet(TIMEOUT));
            // The first search hands its permit to the parked page, which then reads its still-open scroll context.
            assertNotNull("the parked scroll page must be admitted once the permit frees", page.actionGet(TIMEOUT));
            assertEquals("queue must drain to empty", 0, getQueueCurrent(workloadGroupId));
            assertEquals("the scroll page waited once", completedBefore + 1, getQueueCompletions(workloadGroupId));
        } finally {
            client().prepareClearScroll().addScrollId(scrollId).get();
        }
    }

    // Helpers

    // Sums a per-group stat across all nodes using the typed WlmStats response (no brittle string parsing).
    private long sumAcrossNodes(String groupId, ToLongFunction<WorkloadGroupStatsHolder> extractor) throws Exception {
        WlmStatsRequest request = new WlmStatsRequest(null, new HashSet<>(Collections.singletonList(groupId)), null);
        WlmStatsResponse response = client().execute(WlmStatsAction.INSTANCE, request).get();
        long total = 0;
        for (WlmStats nodeStats : response.getNodes()) {
            WorkloadGroupStatsHolder holder = nodeStats.getWorkloadGroupStats().getStats().get(groupId);
            if (holder != null) {
                total += extractor.applyAsLong(holder);
            }
        }
        return total;
    }

    private long getCompletions(String groupId) throws Exception {
        return sumAcrossNodes(groupId, WorkloadGroupStatsHolder::getCompletions);
    }

    private long getThrottled(String groupId) throws Exception {
        return sumAcrossNodes(groupId, WorkloadGroupStatsHolder::getThrottled);
    }

    private long getQueueCompletions(String groupId) throws Exception {
        return sumAcrossNodes(groupId, WorkloadGroupStatsHolder::getQueueCompletions);
    }

    private long getQueueCurrent(String groupId) throws Exception {
        return sumAcrossNodes(groupId, WorkloadGroupStatsHolder::getQueueCurrent);
    }

    private long getQueueRejections(String groupId) throws Exception {
        return sumAcrossNodes(groupId, WorkloadGroupStatsHolder::getQueueRejections);
    }

    private long getQueueWaitTimeMillis(String groupId) throws Exception {
        return sumAcrossNodes(groupId, WorkloadGroupStatsHolder::getQueueWaitTimeMillis);
    }

    private SearchRequestBuilder blockingSearch(String indexName) {
        return client().prepareSearch(indexName)
            .setQuery(scriptQuery(new Script(ScriptType.INLINE, "mockscript", ScriptedBlockPlugin.SCRIPT_NAME, Collections.emptyMap())));
    }

    private List<ScriptedBlockPlugin> initBlockFactory() {
        List<ScriptedBlockPlugin> plugins = new ArrayList<>();
        for (PluginsService pluginsService : internalCluster().getDataNodeInstances(PluginsService.class)) {
            plugins.addAll(pluginsService.filterPlugins(ScriptedBlockPlugin.class));
        }
        for (ScriptedBlockPlugin plugin : plugins) {
            plugin.reset();
            plugin.enableBlock();
        }
        return plugins;
    }

    private void awaitForBlock(List<ScriptedBlockPlugin> plugins) throws Exception {
        awaitBlockedCount(plugins, 1);
    }

    private void awaitBlockedCount(List<ScriptedBlockPlugin> plugins, int expected) throws Exception {
        assertBusy(() -> {
            int blocked = 0;
            for (ScriptedBlockPlugin plugin : plugins) {
                blocked += plugin.hits.get();
            }
            assertThat("expected searches to reach the blocking script", blocked, greaterThanOrEqualTo(expected));
        });
    }

    private void disableBlocks(List<ScriptedBlockPlugin> plugins) {
        for (ScriptedBlockPlugin plugin : plugins) {
            plugin.disableBlock();
        }
    }

    /**
     * Creates a group with {@code node_limit=1} and the given queue size, tags {@code indexName} into it, indexes one
     * document and waits until a search is tagged to the group.
     */
    private void setUpQueueingGroup(String name, String groupId, String indexName, int queueSizePerBucket) throws Exception {
        setWlmMode("enabled");
        updateWorkloadGroupInClusterState(PUT, createQueueingWorkloadGroup(name, groupId, 1, queueSizePerBucket));
        FeatureType featureType = AutoTaggingRegistry.getFeatureType(WorkloadGroupFeatureType.NAME);
        createRule(groupId + "_rule", name + " rule", indexName, featureType, groupId);
        indexDocument(indexName);
        assertBusy(() -> {
            long before = getCompletions(groupId);
            client().prepareSearch(indexName).setQuery(QueryBuilders.matchAllQuery()).get();
            assertTrue("Expected search to be tagged to the workload group", getCompletions(groupId) > before);
        }, 30, TimeUnit.SECONDS);
    }

    private void createRule(String ruleId, String ruleName, String indexPattern, FeatureType featureType, String workloadGroupId)
        throws Exception {
        Rule rule = new Rule(
            ruleId,
            ruleName,
            Map.of(RuleAttribute.INDEX_PATTERN, Set.of(indexPattern)),
            featureType,
            workloadGroupId,
            Instant.now().toString()
        );
        client().execute(CreateRuleAction.INSTANCE, new CreateRuleRequest(rule)).get();
    }

    private void setWlmMode(String mode) throws Exception {
        Settings.Builder settings = Settings.builder().put(WorkloadManagementSettings.WLM_MODE_SETTING.getKey(), mode);
        ClusterUpdateSettingsRequest request = new ClusterUpdateSettingsRequest().persistentSettings(settings);
        assertAcked(client().admin().cluster().updateSettings(request).get());
    }

    private WorkloadGroup createQueueingWorkloadGroup(String name, String id, int nodeLimit, int queueSizePerBucket) {
        Settings throttling = Settings.builder().put(WorkloadGroupThrottleSettings.NODE_LIMIT.getKey(), nodeLimit).build();
        return createQueueingWorkloadGroup(name, id, throttling, queueSizePerBucket);
    }

    private WorkloadGroup createQueueingWorkloadGroup(String name, String id, Settings throttling, int queueSizePerBucket) {
        Settings queue = Settings.builder().put(WorkloadGroupQueueSettings.SIZE_PER_BUCKET.getKey(), queueSizePerBucket).build();
        return new WorkloadGroup(
            name,
            id,
            new MutableWorkloadGroupFragment(
                MutableWorkloadGroupFragment.ResiliencyMode.SOFT,
                Map.of(ResourceType.CPU, 0.9, ResourceType.MEMORY, 0.9),
                Settings.EMPTY,
                throttling,
                queue
            ),
            Instant.now().getMillis()
        );
    }

    private void indexDocument(String indexName) {
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(indexName)
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
        );
        IndexResponse response = client().prepareIndex(indexName)
            .setId("1")
            .setSource(Map.of("field", "value"))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
        assertEquals(DocWriteResponse.Result.CREATED, response.getResult());
    }

    private void updateWorkloadGroupInClusterState(String method, WorkloadGroup workloadGroup) throws InterruptedException {
        WlmAutoTaggingIT.ExceptionCatchingListener listener = new WlmAutoTaggingIT.ExceptionCatchingListener();
        client().execute(
            WlmAutoTaggingIT.TestClusterUpdateTransportAction.ACTION,
            new WlmAutoTaggingIT.TestClusterUpdateRequest(workloadGroup, method),
            listener
        );
        boolean completed = listener.getLatch().await(TIMEOUT.getSeconds(), TimeUnit.SECONDS);
        assertTrue("cluster-state update did not complete in time", completed);
        if (listener.getException() != null) {
            throw new AssertionError("cluster-state update failed", listener.getException());
        }
    }
}
