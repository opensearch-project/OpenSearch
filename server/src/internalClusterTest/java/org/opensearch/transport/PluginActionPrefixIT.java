/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.transport;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionType;
import org.opensearch.action.admin.cluster.health.ClusterHealthRequest;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.HandledTransportAction;
import org.opensearch.action.support.clustermanager.AcknowledgedResponse;
import org.opensearch.common.inject.Inject;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.plugins.ActionPlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.tasks.Task;
import org.opensearch.test.MockLogAppender;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.util.Collection;
import java.util.List;
import java.util.Set;

@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
public class PluginActionPrefixIT extends OpenSearchIntegTestCase {
    private static final ActionType<AcknowledgedResponse> ACTION = new ActionType<>("example:get", AcknowledgedResponse::new);

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(DeclaredPrefixPlugin.class);
    }

    public void testCanRegisterAnActionWithADeclaredPrefix() throws Exception {
        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(TransportService.class))) {
            appender.addExpectation(
                new MockLogAppender.UnseenEventExpectation(
                    "declared prefix",
                    TransportService.class.getName(),
                    Level.WARN,
                    "*invalid action name [example:get]*"
                )
            );
            internalCluster().startNode();
            assertTrue(client().execute(ACTION, new ClusterHealthRequest()).actionGet().isAcknowledged());
            appender.assertAllExpectationsMatched();
        }
    }

    public static class DeclaredPrefixPlugin extends Plugin implements ActionPlugin {
        @Override
        public Set<String> getTransportActionNamespaces() {
            return Set.of("example");
        }

        @Override
        public List<ActionHandler<? extends ActionRequest, ? extends ActionResponse>> getActions() {
            return List.of(new ActionHandler<>(ACTION, ExampleTransportAction.class));
        }
    }

    public static class ExampleTransportAction extends HandledTransportAction<ClusterHealthRequest, AcknowledgedResponse> {
        @Inject
        public ExampleTransportAction(TransportService transportService, ActionFilters actionFilters) {
            super(ACTION.name(), transportService, actionFilters, ClusterHealthRequest::new);
        }

        @Override
        protected void doExecute(Task task, ClusterHealthRequest request, ActionListener<AcknowledgedResponse> listener) {
            listener.onResponse(new AcknowledgedResponse(true));
        }
    }
}
