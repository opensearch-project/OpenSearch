/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.wlm;

import org.apache.logging.log4j.LogManager;
import org.opensearch.action.DocWriteResponse;
import org.opensearch.action.admin.cluster.settings.ClusterUpdateSettingsRequest;
import org.opensearch.action.admin.cluster.wlm.WlmStatsAction;
import org.opensearch.action.admin.cluster.wlm.WlmStatsRequest;
import org.opensearch.action.admin.cluster.wlm.WlmStatsResponse;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.action.search.SearchRequestBuilder;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.cluster.metadata.WorkloadGroup;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.plugins.Plugin;
import org.opensearch.plugins.PluginsService;
import org.opensearch.rule.RuleAttribute;
import org.opensearch.rule.RuleFrameworkPlugin;
import org.opensearch.rule.RulePersistenceServiceRegistry;
import org.opensearch.rule.RuleRoutingServiceRegistry;
import org.opensearch.rule.action.CreateRuleAction;
import org.opensearch.rule.action.CreateRuleRequest;
import org.opensearch.rule.autotagging.AutoTaggingRegistryTestUtils;
import org.opensearch.rule.autotagging.FeatureType;
import org.opensearch.rule.autotagging.Rule;
import org.opensearch.script.MockScriptPlugin;
import org.opensearch.script.Script;
import org.opensearch.script.ScriptType;
import org.opensearch.search.lookup.LeafFieldsLookup;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.wlm.MutableWorkloadGroupFragment;
import org.opensearch.wlm.ResourceType;
import org.opensearch.wlm.WorkloadGroupQueueSettings;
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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.ToLongFunction;

import static org.opensearch.index.query.QueryBuilders.scriptQuery;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

/**
 * Base class for the WLM throttling and queueing integration tests. It installs the plugins those tests need, registers the
 * auto-tagging feature type before each test and shares the helpers for groups, rules, blocking searches and group stats.
 */
public abstract class WlmThrottlingIntegTestCase extends OpenSearchIntegTestCase {

    protected static final TimeValue TIMEOUT = new TimeValue(30, TimeUnit.SECONDS);
    protected static final String PUT = "PUT";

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
        // The registry is JVM-static but each test gets a new cluster, so re-register this cluster's feature type.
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

    protected long getCompletions(String groupId) throws Exception {
        return sumGroupStat(groupId, WorkloadGroupStatsHolder::getCompletions);
    }

    protected long getThrottled(String groupId) throws Exception {
        return sumGroupStat(groupId, WorkloadGroupStatsHolder::getThrottled);
    }

    protected long getQueueCurrent(String groupId) throws Exception {
        return sumGroupStat(groupId, WorkloadGroupStatsHolder::getQueueCurrent);
    }

    protected long getQueueCompletions(String groupId) throws Exception {
        return sumGroupStat(groupId, WorkloadGroupStatsHolder::getQueueCompletions);
    }

    protected long getQueueRejections(String groupId) throws Exception {
        return sumGroupStat(groupId, WorkloadGroupStatsHolder::getQueueRejections);
    }

    protected long getQueueWaitTimeMillis(String groupId) throws Exception {
        return sumGroupStat(groupId, WorkloadGroupStatsHolder::getQueueWaitTimeMillis);
    }

    /**
     * Sums one stat for a workload group across every node's WLM stats, read from the response objects directly. The
     * group may be absent from a node that has not registered it yet, which contributes nothing.
     */
    protected long sumGroupStat(String groupId, ToLongFunction<WorkloadGroupStatsHolder> extractor) throws Exception {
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

    protected SearchRequestBuilder blockingSearch(String indexName) {
        return client().prepareSearch(indexName).setQuery(blockingQuery());
    }

    /** A blocking search that {@code node} coordinates. */
    protected SearchRequestBuilder blockingSearch(String node, String indexName) {
        return client(node).prepareSearch(indexName).setQuery(blockingQuery());
    }

    private static QueryBuilder blockingQuery() {
        return scriptQuery(new Script(ScriptType.INLINE, "mockscript", ScriptedBlockPlugin.SCRIPT_NAME, Collections.emptyMap()));
    }

    protected List<ScriptedBlockPlugin> initBlockFactory() {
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

    protected void awaitForBlock(List<ScriptedBlockPlugin> plugins) throws Exception {
        awaitBlockedCount(plugins, 1);
    }

    protected void awaitBlockedCount(List<ScriptedBlockPlugin> plugins, int expected) throws Exception {
        assertBusy(
            () -> assertThat("expected searches to reach the blocking script", blockedCount(plugins), greaterThanOrEqualTo(expected))
        );
    }

    /** How many searches have reached the blocking script since {@link #initBlockFactory}, summed over the data nodes. */
    protected static int blockedCount(List<ScriptedBlockPlugin> plugins) {
        int blocked = 0;
        for (ScriptedBlockPlugin plugin : plugins) {
            blocked += plugin.hits.get();
        }
        return blocked;
    }

    protected void disableBlocks(List<ScriptedBlockPlugin> plugins) {
        for (ScriptedBlockPlugin plugin : plugins) {
            plugin.disableBlock();
        }
    }

    protected void createRule(String ruleId, String ruleName, String indexPattern, FeatureType featureType, String workloadGroupId)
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

    protected void setWlmMode(String mode) throws Exception {
        Settings.Builder settings = Settings.builder().put(WorkloadManagementSettings.WLM_MODE_SETTING.getKey(), mode);
        ClusterUpdateSettingsRequest request = new ClusterUpdateSettingsRequest().persistentSettings(settings);
        assertAcked(client().admin().cluster().updateSettings(request).get());
    }

    /**
     * A workload group with the given {@code throttling} settings. A {@code queueSizePerBucket} of 0 configures no queue, so a
     * request the throttle denies is rejected. A larger value lets it wait in the queue.
     */
    protected WorkloadGroup createThrottledGroup(String name, String id, Settings throttling, int queueSizePerBucket) {
        Settings queue = queueSizePerBucket > 0
            ? Settings.builder().put(WorkloadGroupQueueSettings.SIZE_PER_BUCKET.getKey(), queueSizePerBucket).build()
            : Settings.EMPTY;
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

    protected void indexDocument(String indexName) {
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(indexName)
                // One shard, so each search makes exactly one blocking script hit. Admission is on the coordinator,
                // wherever the shard lives.
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
        );
        IndexResponse response = client().prepareIndex(indexName)
            .setId("1")
            .setSource(Map.of("field", "value"))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
        assertEquals(DocWriteResponse.Result.CREATED, response.getResult());
    }

    protected void updateWorkloadGroupInClusterState(String method, WorkloadGroup workloadGroup) throws InterruptedException {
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

    /**
     * Test script plugin that blocks during the query phase until released, keeping a search in-flight.
     */
    public static class ScriptedBlockPlugin extends MockScriptPlugin {
        static final String SCRIPT_NAME = "search_block";

        final AtomicInteger hits = new AtomicInteger();
        // Blocks until released, as the plugin starts armed. A latch releases blocked queries the instant disableBlock() is called.
        private volatile CountDownLatch release = new CountDownLatch(1);

        public void reset() {
            hits.set(0);
        }

        public void disableBlock() {
            release.countDown();
        }

        public void enableBlock() {
            release = new CountDownLatch(1);
        }

        @Override
        public Map<String, Function<Map<String, Object>, Object>> pluginScripts() {
            return Collections.singletonMap(SCRIPT_NAME, params -> {
                LeafFieldsLookup fieldsLookup = (LeafFieldsLookup) params.get("_fields");
                LogManager.getLogger(WlmThrottlingIntegTestCase.class).info("Blocking on the document {}", fieldsLookup.get("_id"));
                CountDownLatch latch = release;
                hits.incrementAndGet();
                try {
                    // Outlast callers' 30s waits. Throw a RuntimeException (a clean shard failure) on expiry, never an
                    // AssertionError. An Error escapes AbstractRunnable, kills the search thread and never answers the search.
                    if (latch.await(120, TimeUnit.SECONDS) == false) {
                        throw new IllegalStateException("blocking script was never released");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
                return true;
            });
        }
    }
}
