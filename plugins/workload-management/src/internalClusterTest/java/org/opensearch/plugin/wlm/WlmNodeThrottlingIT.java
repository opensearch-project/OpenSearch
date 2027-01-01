/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.wlm;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionRunnable;
import org.opensearch.action.main.MainRequest;
import org.opensearch.action.search.CreatePitAction;
import org.opensearch.action.search.CreatePitRequest;
import org.opensearch.action.search.DeletePitAction;
import org.opensearch.action.search.DeletePitRequest;
import org.opensearch.action.search.SearchRequestBuilder;
import org.opensearch.action.search.SearchRequestStats;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.action.support.ActionRequestMetadata;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.cluster.metadata.WorkloadGroup;
import org.opensearch.common.action.ActionFuture;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.index.query.InnerHitBuilder;
import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.index.query.ParentTaskQueryRewriteContext;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.QueryRewriteContext;
import org.opensearch.indices.TermsLookup;
import org.opensearch.plugin.wlm.rule.WorkloadGroupFeatureType;
import org.opensearch.plugins.ActionPlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.rest.RestHeaderDefinition;
import org.opensearch.rule.autotagging.AutoTaggingRegistry;
import org.opensearch.rule.autotagging.FeatureType;
import org.opensearch.script.Script;
import org.opensearch.script.ScriptType;
import org.opensearch.search.builder.PointInTimeBuilder;
import org.opensearch.search.collapse.CollapseBuilder;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.tasks.Task;
import org.opensearch.tasks.TaskManager;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.transport.TransportService;
import org.opensearch.transport.client.Client;
import org.opensearch.transport.client.ParentTaskAssigningClient;
import org.opensearch.wlm.MutableWorkloadGroupFragment;
import org.opensearch.wlm.ResourceType;
import org.opensearch.wlm.WorkloadGroupTask;
import org.opensearch.wlm.WorkloadGroupThrottleSettings;
import org.joda.time.Instant;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

import static org.opensearch.index.query.QueryBuilders.scriptQuery;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.hamcrest.Matchers.greaterThan;

/**
 * End-to-end integration test for per-node WLM request throttling ({@code node_limit}, with group scope by default).
 * <p>
 * The scripted-block plugin holds a search in-flight (occupying a throttle permit) so that a second concurrent
 * search deterministically exceeds the node limit and must be rejected with a 429
 * ({@link OpenSearchRejectedExecutionException}). This exercises the real coordinator admission hook in
 * {@code TransportSearchAction} through auto-tagging, not a mocked service.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class WlmNodeThrottlingIT extends WlmThrottlingIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(TestPrincipalPlugin.class);
        return plugins;
    }

    public void testSecondConcurrentSearchRejectedWhenNodeLimitReached() throws Exception {
        String workloadGroupId = "wlm_throttle_group";
        String ruleId = "wlm_throttle_rule";
        String indexName = "throttle_index";

        setWlmMode("enabled");

        WorkloadGroup workloadGroup = createThrottledWorkloadGroup("throttle_test_group", workloadGroupId, 1);
        updateWorkloadGroupInClusterState(PUT, workloadGroup);

        FeatureType featureType = AutoTaggingRegistry.getFeatureType(WorkloadGroupFeatureType.NAME);
        createRule(ruleId, "throttle rule", indexName, featureType, workloadGroupId);

        indexDocument(indexName);

        // Rule propagation is async; wait until searches are tagged to the group.
        assertBusy(() -> {
            long before = getCompletions(workloadGroupId);
            client().prepareSearch(indexName).setQuery(QueryBuilders.matchAllQuery()).get();
            long after = getCompletions(workloadGroupId);
            assertTrue("Expected search to be tagged to the throttled workload group", after > before);
        }, 30, TimeUnit.SECONDS);

        List<ScriptedBlockPlugin> plugins = initBlockFactory();

        ActionFuture<SearchResponse> blockedSearch;
        try {
            // Holds the only permit.
            blockedSearch = blockingSearch(indexName).execute();
            awaitForBlock(plugins);

            long throttledBefore = getThrottled(workloadGroupId);

            // Second search while the first is still in-flight: must be rejected (429).
            Throwable rejection = expectThrows(Throwable.class, () -> blockingSearch(indexName).execute().actionGet(TIMEOUT));
            assertTrue(
                "Expected an OpenSearchRejectedExecutionException in the cause chain but was: " + rejection,
                hasRejectedExecutionCause(rejection)
            );

            assertEquals("total_throttled should increment by exactly one", throttledBefore + 1, getThrottled(workloadGroupId));

            // A rejected request must not leak the in-flight gauge, so only the blocked search is counted. Poll for the exact
            // value rather than a sampled baseline, since a background rule-sync search can briefly add one.
            assertBusy(
                () -> assertEquals("in-flight search gauge must exclude the throttle-rejected request", 1L, currentInFlightSearches()),
                30,
                TimeUnit.SECONDS
            );
        } finally {
            disableBlocks(plugins);
        }
        assertNotNull(blockedSearch.actionGet(TIMEOUT));

        // Once the blocked search finishes, the gauge must drain back to zero (no leaked in-flight count).
        assertBusy(() -> assertEquals("in-flight search gauge must drain to zero", 0L, currentInFlightSearches()), 30, TimeUnit.SECONDS);
    }

    public void testScrollContinuationIsThrottled() throws Exception {
        String workloadGroupId = "wlm_scroll_throttle_group";
        String ruleId = "wlm_scroll_throttle_rule";
        String indexName = "scroll_throttle_index";

        setWlmMode("enabled");
        WorkloadGroup workloadGroup = createThrottledWorkloadGroup("scroll_throttle_test_group", workloadGroupId, 1);
        updateWorkloadGroupInClusterState(PUT, workloadGroup);

        FeatureType featureType = AutoTaggingRegistry.getFeatureType(WorkloadGroupFeatureType.NAME);
        createRule(ruleId, "scroll throttle rule", indexName, featureType, workloadGroupId);

        indexDocument(indexName);

        assertBusy(() -> {
            long before = getCompletions(workloadGroupId);
            client().prepareSearch(indexName).setQuery(QueryBuilders.matchAllQuery()).get();
            long after = getCompletions(workloadGroupId);
            assertTrue("Expected search to be tagged to the throttled workload group", after > before);
        }, 30, TimeUnit.SECONDS);

        // Open a scroll context with a cheap query so the initial search releases its permit immediately.
        String scrollId = client().prepareSearch(indexName)
            .setQuery(QueryBuilders.matchAllQuery())
            .setSize(1)
            .setScroll(TIMEOUT)
            .get()
            .getScrollId();
        try {
            List<ScriptedBlockPlugin> plugins = initBlockFactory();
            ActionFuture<SearchResponse> blockedSearch;
            final String sid = scrollId;
            try {
                blockedSearch = blockingSearch(indexName).execute();
                awaitForBlock(plugins);

                long throttledBefore = getThrottled(workloadGroupId);

                // A scroll continuation must be throttled too, or ?scroll= would bypass node_limit.
                Throwable rejection = expectThrows(
                    Throwable.class,
                    () -> client().prepareSearchScroll(sid).setScroll(TIMEOUT).execute().actionGet(TIMEOUT)
                );
                assertTrue("Expected a scroll continuation to be throttled but was: " + rejection, hasRejectedExecutionCause(rejection));
                assertEquals("a throttled scroll must be counted", throttledBefore + 1, getThrottled(workloadGroupId));
            } finally {
                disableBlocks(plugins);
            }
            assertNotNull(blockedSearch.actionGet(TIMEOUT));

            // Proves the rejection was the throttle, not a broken scroll context.
            assertNotNull(client().prepareSearchScroll(sid).setScroll(TIMEOUT).get());
        } finally {
            client().prepareClearScroll().addScrollId(scrollId).get();
        }
    }

    public void testCreatePitIsNotThrottledButItsSearchesAre() throws Exception {
        String workloadGroupId = "wlm_pit_throttle_group";
        String ruleId = "wlm_pit_throttle_rule";
        String indexName = "pit_throttle_index";

        setWlmMode("enabled");
        WorkloadGroup workloadGroup = createThrottledWorkloadGroup("pit_throttle_test_group", workloadGroupId, 1);
        updateWorkloadGroupInClusterState(PUT, workloadGroup);

        FeatureType featureType = AutoTaggingRegistry.getFeatureType(WorkloadGroupFeatureType.NAME);
        createRule(ruleId, "pit throttle rule", indexName, featureType, workloadGroupId);

        indexDocument(indexName);

        assertBusy(() -> {
            long before = getCompletions(workloadGroupId);
            client().prepareSearch(indexName).setQuery(QueryBuilders.matchAllQuery()).get();
            long after = getCompletions(workloadGroupId);
            assertTrue("Expected search to be tagged to the throttled workload group", after > before);
        }, 30, TimeUnit.SECONDS);

        // Rules tag only searches and scroll pages, so a create point-in-time request reaches the group through the header.
        Client groupClient = client().filterWithHeader(Map.of(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, workloadGroupId));
        String pitId = null;
        try {
            List<ScriptedBlockPlugin> plugins = initBlockFactory();
            ActionFuture<SearchResponse> blockedSearch;
            try {
                // Holds the only permit.
                blockedSearch = blockingSearch(indexName).execute();
                awaitForBlock(plugins);

                long throttledBefore = getThrottled(workloadGroupId);

                // Creating a point in time runs no query, so it is admitted while the group is at its limit.
                pitId = groupClient.execute(CreatePitAction.INSTANCE, new CreatePitRequest(TIMEOUT, false, indexName))
                    .actionGet(TIMEOUT)
                    .getId();
                assertEquals("creating a point in time must not be throttled", throttledBefore, getThrottled(workloadGroupId));

                // A search that uses the point in time is still throttled.
                final String id = pitId;
                Throwable rejection = expectThrows(
                    Throwable.class,
                    () -> groupClient.prepareSearch().setPointInTime(new PointInTimeBuilder(id)).execute().actionGet(TIMEOUT)
                );
                assertTrue("Expected a point-in-time search to be throttled but was: " + rejection, hasRejectedExecutionCause(rejection));
                assertEquals("a throttled point-in-time search must be counted", throttledBefore + 1, getThrottled(workloadGroupId));
            } finally {
                disableBlocks(plugins);
            }
            assertNotNull(blockedSearch.actionGet(TIMEOUT));

            // Proves the rejection was the throttle, not a broken point in time.
            assertNotNull(groupClient.prepareSearch().setPointInTime(new PointInTimeBuilder(pitId)).get());
        } finally {
            if (pitId != null) {
                client().execute(DeletePitAction.INSTANCE, new DeletePitRequest(pitId)).actionGet(TIMEOUT);
            }
        }
    }

    public void testUsernameThrottlingKeepsPerUserBuckets() throws Exception {
        String workloadGroupId = "wlm_user_throttle_group";
        String ruleId = "wlm_user_throttle_rule";
        String indexName = "user_throttle_index";

        setWlmMode("enabled");

        // Group throttled per-username to a single in-flight request per node (by = username).
        WorkloadGroup workloadGroup = createThrottledWorkloadGroup("user_throttle_test_group", workloadGroupId, 1, "username");
        updateWorkloadGroupInClusterState(PUT, workloadGroup);

        FeatureType featureType = AutoTaggingRegistry.getFeatureType(WorkloadGroupFeatureType.NAME);
        // Rule validation reads applied cluster state, so wait for the group before creating the rule.
        assertBusy(() -> {
            boolean present = client().admin()
                .cluster()
                .prepareState()
                .get()
                .getState()
                .metadata()
                .workloadGroups()
                .containsKey(workloadGroupId);
            assertTrue("workload group not yet applied in cluster state", present);
        }, 30, TimeUnit.SECONDS);
        createRule(ruleId, "user throttle rule", indexName, featureType, workloadGroupId);

        indexDocument(indexName);

        // Wait for rule propagation: a search tagged as alice must reach the group before the concurrency scenario.
        assertBusy(() -> {
            long before = getCompletions(workloadGroupId);
            searchAs("alice", indexName).setQuery(QueryBuilders.matchAllQuery()).get();
            long after = getCompletions(workloadGroupId);
            assertTrue("Expected search to be tagged to the throttled workload group", after > before);
        }, 30, TimeUnit.SECONDS);

        List<ScriptedBlockPlugin> plugins = initBlockFactory();

        ActionFuture<SearchResponse> aliceBlocked;
        ActionFuture<SearchResponse> bobBlocked;
        try {
            // alice's first search blocks in the query phase, holding her single per-user permit.
            aliceBlocked = blockingSearchAs("alice", indexName).execute();
            awaitForBlock(plugins);

            long throttledBefore = getThrottled(workloadGroupId);

            // alice's second concurrent search hits her per-user node_limit -> 429.
            Throwable rejection = expectThrows(Throwable.class, () -> blockingSearchAs("alice", indexName).execute().actionGet(TIMEOUT));
            assertTrue(
                "Expected an OpenSearchRejectedExecutionException in the cause chain but was: " + rejection,
                hasRejectedExecutionCause(rejection)
            );
            assertEquals("total_throttled should increment by exactly one", throttledBefore + 1, getThrottled(workloadGroupId));

            // bob is a different bucket, so he is admitted. His search blocks too, so run it async.
            bobBlocked = blockingSearchAs("bob", indexName).execute();
            assertBusy(() -> {
                int blocked = 0;
                for (ScriptedBlockPlugin plugin : plugins) {
                    blocked += plugin.hits.get();
                }
                assertThat("bob's search should have been admitted and reached the blocking script", blocked, greaterThan(1));
            }, 30, TimeUnit.SECONDS);
            // bob was admitted, so no additional throttle beyond alice's one rejection.
            assertEquals("bob must not be throttled by alice's bucket", throttledBefore + 1, getThrottled(workloadGroupId));
        } finally {
            disableBlocks(plugins);
        }
        assertNotNull(aliceBlocked.actionGet(TIMEOUT));
        assertNotNull(bobBlocked.actionGet(TIMEOUT));
    }

    public void testRoleThrottlingKeepsPerRoleBuckets() throws Exception {
        String workloadGroupId = "wlm_role_throttle_group";
        String ruleId = "wlm_role_throttle_rule";
        String indexName = "role_throttle_index";

        setWlmMode("enabled");

        WorkloadGroup workloadGroup = createThrottledWorkloadGroup("role_throttle_test_group", workloadGroupId, 1, "role");
        updateWorkloadGroupInClusterState(PUT, workloadGroup);

        FeatureType featureType = AutoTaggingRegistry.getFeatureType(WorkloadGroupFeatureType.NAME);
        assertBusy(() -> {
            boolean present = client().admin()
                .cluster()
                .prepareState()
                .get()
                .getState()
                .metadata()
                .workloadGroups()
                .containsKey(workloadGroupId);
            assertTrue("workload group not yet applied in cluster state", present);
        }, 30, TimeUnit.SECONDS);
        createRule(ruleId, "role throttle rule", indexName, featureType, workloadGroupId);

        indexDocument(indexName);

        assertBusy(() -> {
            long before = getCompletions(workloadGroupId);
            clientWithPrincipal(principal("alice", "analyst")).prepareSearch(indexName).setQuery(QueryBuilders.matchAllQuery()).get();
            long after = getCompletions(workloadGroupId);
            assertTrue("Expected search to be tagged to the throttled workload group", after > before);
        }, 30, TimeUnit.SECONDS);

        List<ScriptedBlockPlugin> plugins = initBlockFactory();

        ActionFuture<SearchResponse> aliceBlocked;
        ActionFuture<SearchResponse> carolBlocked;
        try {
            aliceBlocked = blockingSearchWithPrincipal(principal("alice", "analyst"), indexName).execute();
            awaitForBlock(plugins);

            long throttledBefore = getThrottled(workloadGroupId);

            // Same role as alice, so same bucket.
            Throwable rejection = expectThrows(
                Throwable.class,
                () -> blockingSearchWithPrincipal(principal("bob", "analyst"), indexName).execute().actionGet(TIMEOUT)
            );
            assertTrue(
                "Expected an OpenSearchRejectedExecutionException in the cause chain but was: " + rejection,
                hasRejectedExecutionCause(rejection)
            );
            assertEquals("total_throttled should increment by exactly one", throttledBefore + 1, getThrottled(workloadGroupId));

            // carol also holds analyst, but is charged to her smallest role, admin.
            carolBlocked = blockingSearchWithPrincipal(principal("carol", "analyst", "admin"), indexName).execute();
            assertBusy(() -> {
                int blocked = 0;
                for (ScriptedBlockPlugin plugin : plugins) {
                    blocked += plugin.hits.get();
                }
                assertThat("carol's search should have been admitted and reached the blocking script", blocked, greaterThan(1));
            }, 30, TimeUnit.SECONDS);
            assertEquals("carol must not be throttled by the analyst bucket", throttledBefore + 1, getThrottled(workloadGroupId));
        } finally {
            disableBlocks(plugins);
        }
        assertNotNull(aliceBlocked.actionGet(TIMEOUT));
        assertNotNull(carolBlocked.actionGet(TIMEOUT));
    }

    // Helpers

    private static boolean hasRejectedExecutionCause(Throwable t) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (cur instanceof OpenSearchRejectedExecutionException) {
                return true;
            }
            if (cur.getCause() == cur) {
                break;
            }
        }
        return false;
    }

    /**
     * Sums the current in-flight search gauge ({@link SearchRequestStats#getTookCurrent()})
     * across all data nodes. This is the counter incremented in {@code onRequestStart} and decremented when the request ends,
     * with or without a search phase. A throttle rejection must never touch it.
     */
    private long currentInFlightSearches() {
        long total = 0;
        for (SearchRequestStats stats : internalCluster().getDataNodeInstances(SearchRequestStats.class)) {
            total += stats.getTookCurrent();
        }
        return total;
    }

    public void testNestedRewriteSearchIsNotChargedASecondPermit() throws Exception {
        String workloadGroupId = "wlm_nested_group";
        String ruleId = "wlm_nested_rule";
        String indexName = "orders";
        String lookupIndex = "lookupidx";
        String secondLookupIndex = "lookupidx2";

        setWlmMode("enabled");
        // node_limit=1: the outer search holds the only permit while its rewrite issues a nested search to the same bucket.
        WorkloadGroup workloadGroup = createThrottledWorkloadGroup("nested_test_group", workloadGroupId, 1);
        updateWorkloadGroupInClusterState(PUT, workloadGroup);
        assertBusy(
            () -> assertTrue(
                "workload group not yet applied in cluster state",
                client().admin().cluster().prepareState().get().getState().metadata().workloadGroups().containsKey(workloadGroupId)
            ),
            30,
            TimeUnit.SECONDS
        );

        FeatureType featureType = AutoTaggingRegistry.getFeatureType(WorkloadGroupFeatureType.NAME);
        createRule(ruleId, "nested rule", indexName, featureType, workloadGroupId);

        indexDocument(indexName);
        // Matches no rule, so the nested search inherits the outer request's group and bucket.
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(lookupIndex)
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
        );
        client().prepareIndex(lookupIndex)
            .setId("1")
            .setSource(Map.of("uid", "value"))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
        // A second rule-free lookup index, so a terms lookup can nest inside a terms lookup and reach depth 2.
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(secondLookupIndex)
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
        );
        client().prepareIndex(secondLookupIndex)
            .setId("1")
            .setSource(Map.of("uid", "value"))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();

        assertBusy(() -> {
            long before = getCompletions(workloadGroupId);
            client().prepareSearch(indexName).setQuery(QueryBuilders.matchAllQuery()).get();
            assertTrue("Expected search to be tagged to the throttled workload group", getCompletions(workloadGroupId) > before);
        }, 30, TimeUnit.SECONDS);

        long throttledBefore = getThrottled(workloadGroupId);

        // A terms lookup with a subquery runs a nested search during rewrite; the outer request already paid.
        TermsLookup lookup = new TermsLookup(lookupIndex, null, "uid", QueryBuilders.matchAllQuery());
        SearchResponse response = client().prepareSearch(indexName)
            .setQuery(QueryBuilders.termsLookupQuery("field", lookup))
            .execute()
            .actionGet(TIMEOUT);
        assertEquals(RestStatus.OK, response.status());
        assertEquals("a nested rewrite search must not be counted as throttled", throttledBefore, getThrottled(workloadGroupId));

        // Two levels: the exempt middle search must pass its parent's charge on to the grandchild.
        TermsLookup innerLookup = new TermsLookup(secondLookupIndex, null, "uid", QueryBuilders.matchAllQuery());
        TermsLookup outerLookup = new TermsLookup(lookupIndex, null, "uid", QueryBuilders.termsLookupQuery("uid", innerLookup));
        SearchResponse twoLevel = client().prepareSearch(indexName)
            .setQuery(QueryBuilders.termsLookupQuery("field", outerLookup))
            .execute()
            .actionGet(TIMEOUT);
        assertEquals(RestStatus.OK, twoLevel.status());
        assertEquals(
            "no level of one request's own nested rewrite may be counted as throttled",
            throttledBefore,
            getThrottled(workloadGroupId)
        );

        // A plugin can use the callback client to inherit the same permit as the built-in terms lookup.
        final SearchResponse pluginRewrite = client().prepareSearch(indexName)
            .setQuery(rewriteWithNestedSearch(indexName, UnaryOperator.identity()))
            .execute()
            .actionGet(TIMEOUT);
        assertEquals(RestStatus.OK, pluginRewrite.status());
        assertEquals(throttledBefore, getThrottled(workloadGroupId));

        final Client pluginClient = client();
        final SearchResponse pluginClientRewrite = client().prepareSearch(indexName)
            .setQuery(rewriteWithNestedSearch(indexName, ignored -> pluginClient))
            .execute()
            .actionGet(TIMEOUT);
        assertEquals(RestStatus.OK, pluginClientRewrite.status());
        assertEquals("a plugin's own rewrite client must share the outer permit", throttledBefore, getThrottled(workloadGroupId));

        final SearchResponse delayed = pluginClient.prepareSearch(indexName)
            .setQuery(rewriteWithDeferredSearch(pluginClient, indexName))
            .execute()
            .actionGet(TIMEOUT);
        assertEquals(RestStatus.OK, delayed.status());
        assertEquals("a deferred plugin search must share the outer permit", throttledBefore, getThrottled(workloadGroupId));

        // A genuinely concurrent request is still rejected, so the exemption didn't disable throttling.
        List<ScriptedBlockPlugin> plugins = initBlockFactory();
        ActionFuture<SearchResponse> blocked;
        try {
            blocked = blockingSearch(indexName).execute();
            awaitForBlock(plugins);
            long completionsBefore = getCompletions(workloadGroupId);
            Throwable rejection = expectThrows(Throwable.class, () -> blockingSearch(indexName).execute().actionGet(TIMEOUT));
            assertTrue(
                "an independent concurrent request must still be throttled but was: " + rejection,
                hasRejectedExecutionCause(rejection)
            );
            assertEquals("a throttled request never ran, so it is not a completion", completionsBefore, getCompletions(workloadGroupId));
        } finally {
            disableBlocks(plugins);
        }
        assertNotNull(blocked.actionGet(TIMEOUT));
    }

    private static final String REWRITE_INDEX = "rewrite-orders";
    private static final String REWRITE_GROUP = "rewrite-group";

    private void setUpRewriteBucket() throws Exception {
        setWlmMode("enabled");
        updateWorkloadGroupInClusterState(PUT, createThrottledWorkloadGroup("review_group", REWRITE_GROUP, 1));
        createRule(
            "rewrite-rule",
            "rewrite index",
            REWRITE_INDEX,
            AutoTaggingRegistry.getFeatureType(WorkloadGroupFeatureType.NAME),
            REWRITE_GROUP
        );
        indexDocument(REWRITE_INDEX);
        assertBusy(() -> {
            final long before = getCompletions(REWRITE_GROUP);
            client().prepareSearch(REWRITE_INDEX).get();
            assertTrue(getCompletions(REWRITE_GROUP) > before);
        }, 30, TimeUnit.SECONDS);
    }

    private void assertRewriteAdmitted(QueryBuilder query) throws Exception {
        setUpRewriteBucket();
        final long before = getThrottled(REWRITE_GROUP);
        assertEquals(RestStatus.OK, client().prepareSearch(REWRITE_INDEX).setQuery(query).execute().actionGet(TIMEOUT).status());
        assertEquals(before, getThrottled(REWRITE_GROUP));
    }

    public void testRewritePermitFilteredClient() throws Exception {
        final Client filtered = client().filterWithHeader(Map.of("X-Opaque-Id", "rewrite"));
        assertRewriteAdmitted(rewriteWithNestedSearch(REWRITE_INDEX, ignored -> filtered));
    }

    public void testRewritePermitStashedContext() throws Exception {
        final Client plugin = client();
        assertRewriteAdmitted(onRewrite(context -> context.registerAsyncAction((ignored, listener) -> {
            try (final ThreadContext.StoredContext stash = plugin.threadPool().getThreadContext().stashContext()) {
                search(plugin, REWRITE_INDEX, listener);
            }
        })));
    }

    public void testRewritePermitStashedOrigin() throws Exception {
        final Client plugin = client();
        assertRewriteAdmitted(onRewrite(context -> context.registerAsyncAction((ignored, listener) -> {
            try (final ThreadContext.StoredContext stash = plugin.threadPool().getThreadContext().stashWithOrigin("test-plugin")) {
                search(plugin, REWRITE_INDEX, listener);
            }
        })));
    }

    public void testRewritePermitDifferentPrincipalSameGroupBucket() throws Exception {
        final Client plugin = client();
        assertRewriteAdmitted(onRewrite(context -> context.registerAsyncAction((ignored, listener) -> {
            final ThreadContext headers = plugin.threadPool().getThreadContext();
            try (final ThreadContext.StoredContext saved = headers.newStoredContext(false)) {
                headers.putHeader(TestPrincipalPlugin.TEST_PRINCIPAL_HEADER, principal("plugin"));
                assertNotNull(ParentTaskQueryRewriteContext.getRewriteParentTaskId(headers));
                search(plugin, REWRITE_INDEX, listener);
            }
        })));
    }

    public void testRewritePermitPluginMultiSearch() throws Exception {
        final Client plugin = client();
        assertRewriteAdmitted(onRewrite(context -> context.registerAsyncAction((ignored, listener) -> {
            plugin.prepareMultiSearch().add(plugin.prepareSearch(REWRITE_INDEX)).execute(ActionListener.wrap(response -> {
                final var item = response.getResponses()[0];
                if (item.isFailure()) {
                    listener.onFailure(item.getFailure());
                } else {
                    listener.onResponse(null);
                }
            }, listener::onFailure));
        })));
    }

    public void testRewritePermitPluginTransportParent() throws Exception {
        final Client plugin = client();
        final TransportService transport = internalCluster().getInstance(TransportService.class);
        final TaskManager tasks = transport.getTaskManager();
        assertRewriteAdmitted(onRewrite(context -> context.registerAsyncAction((ignored, listener) -> {
            final MainRequest request = new MainRequest();
            request.setParentTask(ParentTaskQueryRewriteContext.getRewriteParentTaskId(plugin.threadPool().getThreadContext()));
            final Task intermediate = tasks.register("transport", "test:plugin", request);
            final TaskId id = new TaskId(transport.getLocalNode().getId(), intermediate.getId());
            search(
                new ParentTaskAssigningClient(plugin, id),
                REWRITE_INDEX,
                ActionListener.runBefore(listener, () -> tasks.unregister(intermediate))
            );
        })));
    }

    public void testRewritePermitCancellationReachesPluginSearch() throws Exception {
        final Client plugin = client();
        assertNestedSearchCancelled(ignored -> plugin);
    }

    public void testRewritePermitCancellationReachesCallbackClientSearch() throws Exception {
        assertNestedSearchCancelled(UnaryOperator.identity());
    }

    private void assertNestedSearchCancelled(UnaryOperator<Client> selectClient) throws Exception {
        setUpRewriteBucket();
        final Client plugin = client();
        final ThreadContext headers = plugin.threadPool().getThreadContext();
        final TaskManager tasks = internalCluster().getInstance(TransportService.class).getTaskManager();
        final AtomicReference<TaskId> outerId = new AtomicReference<>();
        final AtomicReference<CancellableTask> inner = new AtomicReference<>();
        final AtomicReference<ActionListener<?>> pending = new AtomicReference<>();
        final CountDownLatch started = new CountDownLatch(1);
        final QueryBuilder innerQuery = onRewrite(context -> context.registerAsyncAction((ignored, listener) -> {
            inner.set((CancellableTask) tasks.getLocalTask(ParentTaskQueryRewriteContext.getRewriteParentTaskId(headers)));
            pending.set(listener);
            started.countDown();
        }));
        final QueryBuilder outerQuery = onRewrite(context -> context.registerAsyncAction((rewriteClient, listener) -> {
            outerId.set(ParentTaskQueryRewriteContext.getRewriteParentTaskId(headers));
            selectClient.apply(rewriteClient)
                .prepareSearch(REWRITE_INDEX)
                .setQuery(innerQuery)
                .execute(ActionListener.map(listener, response -> null));
        }));
        final ActionFuture<SearchResponse> outer = plugin.prepareSearch(REWRITE_INDEX).setQuery(outerQuery).execute();
        try {
            assertTrue(started.await(30, TimeUnit.SECONDS));
            assertNotNull(inner.get());
            final var cancellation = plugin.admin().cluster().prepareCancelTasks().setTaskId(outerId.get()).waitForCompletion(false).get();
            cancellation.rethrowFailures("cancel outer rewrite");
            assertTrue(((CancellableTask) tasks.getLocalTask(outerId.get())).isCancelled());
            assertBusy(() -> assertTrue("cancelling the outer search should cancel its pending nested search", inner.get().isCancelled()));
        } finally {
            if (pending.get() != null) {
                pending.get().onResponse(null);
            }
        }
        expectThrows(Exception.class, () -> outer.actionGet(TIMEOUT));
    }

    private static QueryBuilder rewriteWithNestedSearch(String index, UnaryOperator<Client> selectClient) {
        return onRewrite(context -> context.registerAsyncAction((client, listener) -> search(selectClient.apply(client), index, listener)));
    }

    private static QueryBuilder rewriteWithDeferredSearch(Client pluginClient, String index) {
        return onRewrite(context -> {
            final CountDownLatch callbackReturned = new CountDownLatch(1);
            context.registerAsyncAction((ignored, listener) -> {
                final Runnable worker = ActionRunnable.wrap(listener, completion -> {
                    if (callbackReturned.await(30, TimeUnit.SECONDS) == false) {
                        throw new IllegalStateException("rewrite callback did not return");
                    }
                    search(pluginClient, index, completion);
                });
                pluginClient.threadPool().generic().execute(worker);
            });
            // Rewrite invokes callbacks in order. Release the worker once the first callback's context scope has closed.
            context.registerAsyncAction((ignored, listener) -> {
                callbackReturned.countDown();
                listener.onResponse(null);
            });
        });
    }

    private static void search(Client client, String index, ActionListener<?> completion) {
        client.prepareSearch(index).execute(ActionListener.map(completion, response -> null));
    }

    private static QueryBuilder onRewrite(Consumer<QueryRewriteContext> registerActions) {
        return new MatchAllQueryBuilder() {
            @Override
            protected QueryBuilder doRewrite(QueryRewriteContext context) {
                registerActions.accept(context);
                return new MatchAllQueryBuilder();
            }
        };
    }

    public void testCollapseExpansionSearchIsNotChargedASecondPermit() throws Exception {
        String workloadGroupId = "wlm_collapse_group";
        String indexName = "orders";

        setWlmMode("enabled");
        // node_limit=1: the outer search holds the only permit while its collapse expansion runs an internal _msearch.
        updateWorkloadGroupInClusterState(PUT, createThrottledWorkloadGroup("collapse_test_group", workloadGroupId, 1));
        assertBusy(
            () -> assertTrue(
                "workload group not yet applied in cluster state",
                client().admin().cluster().prepareState().get().getState().metadata().workloadGroups().containsKey(workloadGroupId)
            ),
            30,
            TimeUnit.SECONDS
        );
        createRule(
            "wlm_collapse_rule",
            "collapse rule",
            indexName,
            AutoTaggingRegistry.getFeatureType(WorkloadGroupFeatureType.NAME),
            workloadGroupId
        );
        indexDocument(indexName);
        assertBusy(() -> {
            long before = getCompletions(workloadGroupId);
            client().prepareSearch(indexName).setQuery(QueryBuilders.matchAllQuery()).get();
            assertTrue("Expected search to be tagged to the throttled workload group", getCompletions(workloadGroupId) > before);
        }, 30, TimeUnit.SECONDS);

        long throttledBefore = getThrottled(workloadGroupId);
        SearchResponse response = client().prepareSearch(indexName)
            .setQuery(QueryBuilders.matchAllQuery())
            .setCollapse(new CollapseBuilder("field.keyword").setInnerHits(new InnerHitBuilder("by_field")))
            .execute()
            .actionGet(TIMEOUT);
        assertEquals(RestStatus.OK, response.status());
        assertEquals(1L, response.getHits().getAt(0).getInnerHits().get("by_field").getTotalHits().value());
        assertEquals("a collapse expansion search must not be counted as throttled", throttledBefore, getThrottled(workloadGroupId));
    }

    // Principals come from a test-only header via TestPrincipalPlugin, standing in for the security plugin.
    private Client clientAs(String username) {
        return clientWithPrincipal("username|" + username);
    }

    private Client clientWithPrincipal(String principal) {
        return client().filterWithHeader(Map.of(TestPrincipalPlugin.TEST_PRINCIPAL_HEADER, principal));
    }

    private static String principal(String username, String... roles) {
        StringBuilder sb = new StringBuilder("username|").append(username);
        for (String role : roles) {
            sb.append(WorkloadGroupTask.WORKLOAD_GROUP_PRINCIPAL_VALUE_DELIMITER).append("role|").append(role);
        }
        return sb.toString();
    }

    private SearchRequestBuilder blockingSearchWithPrincipal(String principal, String indexName) {
        return clientWithPrincipal(principal).prepareSearch(indexName)
            .setQuery(scriptQuery(new Script(ScriptType.INLINE, "mockscript", ScriptedBlockPlugin.SCRIPT_NAME, Collections.emptyMap())));
    }

    private SearchRequestBuilder searchAs(String username, String indexName) {
        return clientAs(username).prepareSearch(indexName);
    }

    private SearchRequestBuilder blockingSearchAs(String username, String indexName) {
        return clientAs(username).prepareSearch(indexName)
            .setQuery(scriptQuery(new Script(ScriptType.INLINE, "mockscript", ScriptedBlockPlugin.SCRIPT_NAME, Collections.emptyMap())));
    }

    private WorkloadGroup createThrottledWorkloadGroup(String name, String id, int nodeLimit) {
        return createThrottledWorkloadGroup(name, id, nodeLimit, null);
    }

    private WorkloadGroup createThrottledWorkloadGroup(String name, String id, int nodeLimit, String by) {
        Settings.Builder throttling = Settings.builder().put(WorkloadGroupThrottleSettings.NODE_LIMIT.getKey(), nodeLimit);
        if (by != null) {
            throttling.put(WorkloadGroupThrottleSettings.BY.getKey(), by);
        }
        return new WorkloadGroup(
            name,
            id,
            new MutableWorkloadGroupFragment(
                MutableWorkloadGroupFragment.ResiliencyMode.SOFT,
                Map.of(ResourceType.CPU, 0.9, ResourceType.MEMORY, 0.9),
                Settings.EMPTY,
                throttling.build()
            ),
            Instant.now().getMillis()
        );
    }

    /**
     * Stands in for the security plugin's principal extractor. Registers a test-only header as both a REST header and a
     * task header, then copies it onto the task's throttle principal exactly as the real auto-tagging filter does, so the
     * IT exercises the production plumbing (task field -&gt; throttle admission) instead of simulating it.
     */
    public static class TestPrincipalPlugin extends Plugin implements ActionPlugin {
        static final String TEST_PRINCIPAL_HEADER = "test_throttle_principal";

        @Override
        public Collection<RestHeaderDefinition> getRestHeaders() {
            return List.of(new RestHeaderDefinition(TEST_PRINCIPAL_HEADER, false));
        }

        @Override
        public Collection<String> getTaskHeaders() {
            return List.of(TEST_PRINCIPAL_HEADER);
        }

        @Override
        public List<ActionFilter> getActionFilters() {
            return List.of(new ActionFilter() {
                @Override
                public int order() {
                    return 0;
                }

                @Override
                public <Req extends ActionRequest, Resp extends ActionResponse> void apply(
                    Task task,
                    String action,
                    Req request,
                    ActionRequestMetadata<Req, Resp> metadata,
                    ActionListener<Resp> listener,
                    ActionFilterChain<Req, Resp> chain
                ) {
                    if (task instanceof WorkloadGroupTask) {
                        String principal = task.getHeader(TEST_PRINCIPAL_HEADER);
                        if (principal != null) {
                            ((WorkloadGroupTask) task).setThrottlePrincipal(principal);
                        }
                    }
                    chain.proceed(task, action, request, listener);
                }
            });
        }
    }
}
