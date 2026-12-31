/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.wlm;

import org.opensearch.action.admin.cluster.settings.ClusterUpdateSettingsRequest;
import org.opensearch.action.support.clustermanager.AcknowledgedResponse;
import org.opensearch.cluster.metadata.WorkloadGroup;
import org.opensearch.common.settings.Settings;
import org.opensearch.indices.IndicesService;
import org.opensearch.indices.replication.common.ReplicationType;
import org.opensearch.plugin.wlm.WlmAutoTaggingIT.TestClusterUpdateRequest;
import org.opensearch.plugin.wlm.WlmAutoTaggingIT.TestClusterUpdateTransportAction;
import org.opensearch.plugin.wlm.WlmAutoTaggingIT.TestWorkloadManagementPlugin;
import org.opensearch.plugin.wlm.action.DeleteWorkloadGroupAction;
import org.opensearch.plugin.wlm.action.DeleteWorkloadGroupRequest;
import org.opensearch.plugin.wlm.rule.WorkloadGroupFeatureType;
import org.opensearch.plugins.Plugin;
import org.opensearch.rule.RuleAttribute;
import org.opensearch.rule.RuleFrameworkPlugin;
import org.opensearch.rule.RulePersistenceServiceRegistry;
import org.opensearch.rule.RuleRoutingServiceRegistry;
import org.opensearch.rule.action.CreateRuleAction;
import org.opensearch.rule.action.CreateRuleRequest;
import org.opensearch.rule.action.DeleteRuleAction;
import org.opensearch.rule.action.DeleteRuleRequest;
import org.opensearch.rule.action.GetRuleAction;
import org.opensearch.rule.action.GetRuleRequest;
import org.opensearch.rule.action.GetRuleResponse;
import org.opensearch.rule.autotagging.AutoTaggingRegistry;
import org.opensearch.rule.autotagging.AutoTaggingRegistryTestUtils;
import org.opensearch.rule.autotagging.FeatureType;
import org.opensearch.rule.autotagging.Rule;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.wlm.MutableWorkloadGroupFragment;
import org.opensearch.wlm.ResourceType;
import org.opensearch.wlm.WorkloadManagementSettings;
import org.joda.time.Instant;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;

/**
 * Verifies rule reads see immediately preceding rule writes on segment-replication clusters.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 4)
public class WlmRuleSegmentReplicationIT extends OpenSearchIntegTestCase {

    @Override
    protected Settings nodeSettings(int nodeOrdinal) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal))
            .put(IndicesService.CLUSTER_REPLICATION_TYPE_SETTING.getKey(), ReplicationType.SEGMENT)
            .build();
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(TestWorkloadManagementPlugin.class);
        plugins.add(RuleFrameworkPlugin.class);
        return plugins;
    }

    @Before
    public void registerFeatureTypeOnAllNodes() {
        FeatureType featureType = TestWorkloadManagementPlugin.featureType;
        AutoTaggingRegistryTestUtils.replaceFeatureType(featureType);

        for (String node : internalCluster().getNodeNames()) {
            RulePersistenceServiceRegistry persistenceRegistry = internalCluster().getInstance(RulePersistenceServiceRegistry.class, node);
            RuleRoutingServiceRegistry routingRegistry = internalCluster().getInstance(RuleRoutingServiceRegistry.class, node);

            try {
                routingRegistry.getRuleRoutingService(featureType);
            } catch (IllegalArgumentException ex) {
                persistenceRegistry.register(featureType, TestWorkloadManagementPlugin.rulePersistenceService);
                routingRegistry.register(featureType, TestWorkloadManagementPlugin.ruleRoutingService);
            }
        }
    }

    @After
    public void clearWlmModeSetting() {
        Settings.Builder builder = Settings.builder().putNull(WorkloadManagementSettings.WLM_MODE_SETTING.getKey());
        assertAcked(client().admin().cluster().prepareUpdateSettings().setPersistentSettings(builder).get());
    }

    public void testRuleReadsImmediatelyReflectWritesUnderSegmentReplication() throws Exception {
        ClusterUpdateSettingsRequest settingsRequest = new ClusterUpdateSettingsRequest().persistentSettings(
            Settings.builder().put(WorkloadManagementSettings.WLM_MODE_SETTING.getKey(), "enabled")
        );
        assertAcked(client().admin().cluster().updateSettings(settingsRequest).get());

        FeatureType featureType = AutoTaggingRegistry.getFeatureType(WorkloadGroupFeatureType.NAME);

        for (int i = 0; i < 15; i++) {
            String groupName = "segrep_group_" + i;
            String groupId = "segrep_group_id_" + i;
            String ruleId = "segrep_rule_" + i;

            WorkloadGroup workloadGroup = new WorkloadGroup(
                groupName,
                groupId,
                new MutableWorkloadGroupFragment(MutableWorkloadGroupFragment.ResiliencyMode.SOFT, Map.of(ResourceType.MEMORY, 0.2)),
                Instant.now().getMillis()
            );
            client().execute(TestClusterUpdateTransportAction.ACTION, new TestClusterUpdateRequest(workloadGroup, WlmAutoTaggingIT.PUT))
                .get();

            Rule rule = Rule.builder()
                .id(ruleId)
                .description("segrep read-after-write test " + i)
                .attributeMap(Map.of(RuleAttribute.INDEX_PATTERN, Set.of("logs-" + i + "-*")))
                .featureType(featureType)
                .featureValue(groupId)
                .updatedAt(Instant.now().toString())
                .build();
            client().execute(CreateRuleAction.INSTANCE, new CreateRuleRequest(rule)).get();

            GetRuleResponse afterCreate = client().execute(
                GetRuleAction.INSTANCE,
                new GetRuleRequest(null, Collections.emptyMap(), null, featureType)
            ).get();
            assertTrue(
                "Newly created rule [" + ruleId + "] must be immediately visible on iteration " + i,
                afterCreate.getRules().stream().anyMatch(r -> ruleId.equals(r.getId()))
            );

            AcknowledgedResponse deleteRuleResponse = client().execute(
                DeleteRuleAction.INSTANCE,
                new DeleteRuleRequest(ruleId, featureType)
            ).get();
            assertTrue(deleteRuleResponse.isAcknowledged());

            GetRuleResponse afterDelete = client().execute(
                GetRuleAction.INSTANCE,
                new GetRuleRequest(null, Collections.emptyMap(), null, featureType)
            ).get();
            assertFalse(
                "Deleted rule [" + ruleId + "] must not reappear on iteration " + i,
                afterDelete.getRules().stream().anyMatch(r -> ruleId.equals(r.getId()))
            );

            AcknowledgedResponse deleteGroupResponse = client().execute(
                DeleteWorkloadGroupAction.INSTANCE,
                new DeleteWorkloadGroupRequest(groupName)
            ).get();
            assertTrue("Deleting workload group right after deleting its last rule must succeed", deleteGroupResponse.isAcknowledged());
        }
    }
}
