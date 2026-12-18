/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.rule.action;

import org.opensearch.Version;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.core.action.ActionListener;
import org.opensearch.rule.RulePersistenceServiceRegistry;
import org.opensearch.rule.RuleRoutingService;
import org.opensearch.rule.RuleRoutingServiceRegistry;
import org.opensearch.rule.autotagging.Attribute;
import org.opensearch.rule.autotagging.FeatureType;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;

import java.util.Map;
import java.util.Set;

import org.mockito.ArgumentCaptor;

import static org.opensearch.rule.action.TransportCreateRuleActionTests.VERSIONED_ATTRIBUTE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SuppressWarnings("unchecked")
public class TransportUpdateRuleActionTests extends OpenSearchTestCase {
    private RuleRoutingServiceRegistry routingRegistry;
    private RuleRoutingService routingService;
    private ClusterService clusterService;
    private FeatureType featureType;
    private TransportUpdateRuleAction action;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        routingRegistry = mock(RuleRoutingServiceRegistry.class);
        routingService = mock(RuleRoutingService.class);
        clusterService = mock(ClusterService.class);
        featureType = mock(FeatureType.class);
        when(routingRegistry.getRuleRoutingService(featureType)).thenReturn(routingService);
        action = new TransportUpdateRuleAction(
            mock(TransportService.class),
            mock(ThreadPool.class),
            mock(ActionFilters.class),
            mock(RulePersistenceServiceRegistry.class),
            routingRegistry,
            clusterService
        );
    }

    public void testRejectsValueNeedingNewerVersionThanSomeNode() {
        setNodeVersions(Version.CURRENT, Version.V_3_10_0);
        UpdateRuleRequest request = requestWith(Map.of(VERSIONED_ATTRIBUTE, Set.of("new|b")));
        ActionListener<UpdateRuleResponse> listener = mock(ActionListener.class);

        action.doExecute(null, request, listener);

        ArgumentCaptor<Exception> failure = ArgumentCaptor.forClass(Exception.class);
        verify(listener).onFailure(failure.capture());
        assertTrue(failure.getValue() instanceof IllegalArgumentException);
        assertTrue(failure.getValue().getMessage().contains("[new|b]"));
        verify(routingService, never()).handleUpdateRuleRequest(any(), any());
    }

    public void testAcceptsValueOnceEveryNodeIsOnItsVersion() {
        setNodeVersions(Version.CURRENT, Version.CURRENT);
        UpdateRuleRequest request = requestWith(Map.of(VERSIONED_ATTRIBUTE, Set.of("new|b")));
        ActionListener<UpdateRuleResponse> listener = mock(ActionListener.class);

        action.doExecute(null, request, listener);

        verify(routingService, times(1)).handleUpdateRuleRequest(request, listener);
        verify(listener, never()).onFailure(any());
    }

    private UpdateRuleRequest requestWith(Map<Attribute, Set<String>> attributeMap) {
        return new UpdateRuleRequest("rule_id", "description", attributeMap, null, featureType);
    }

    private void setNodeVersions(Version... versions) {
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder();
        for (int i = 0; i < versions.length; i++) {
            nodes.add(new DiscoveryNode("node_" + i, buildNewFakeTransportAddress(), versions[i]));
        }
        when(clusterService.state()).thenReturn(ClusterState.builder(new ClusterName("test")).nodes(nodes).build());
    }
}
