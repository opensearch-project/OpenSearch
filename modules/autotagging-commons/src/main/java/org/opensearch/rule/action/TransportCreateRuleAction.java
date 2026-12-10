/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.rule.action;

import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.TransportAction;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.inject.Inject;
import org.opensearch.core.action.ActionListener;
import org.opensearch.rule.RulePersistenceService;
import org.opensearch.rule.RulePersistenceServiceRegistry;
import org.opensearch.rule.RuleRoutingServiceRegistry;
import org.opensearch.rule.RuleUtils;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportChannel;
import org.opensearch.transport.TransportException;
import org.opensearch.transport.TransportRequestHandler;
import org.opensearch.transport.TransportService;

import java.io.IOException;

import static org.opensearch.rule.RuleFrameworkPlugin.RULE_THREAD_POOL_NAME;

/**
 * Transport action to create Rules
 * @opensearch.experimental
 */
public class TransportCreateRuleAction extends TransportAction<CreateRuleRequest, CreateRuleResponse> {
    private final ThreadPool threadPool;
    private final ClusterService clusterService;
    private final RuleRoutingServiceRegistry ruleRoutingServiceRegistry;
    private final RulePersistenceServiceRegistry rulePersistenceServiceRegistry;

    /**
     * Constructor for TransportCreateRuleAction
     * @param transportService - a {@link TransportService} object
     * @param actionFilters - a {@link ActionFilters} object
     * @param threadPool - a {@link ThreadPool} object
     * @param rulePersistenceServiceRegistry - a {@link RulePersistenceServiceRegistry} object
     * @param ruleRoutingServiceRegistry - a {@link RuleRoutingServiceRegistry} object
     * @param clusterService - a {@link ClusterService} object, for the lowest node version in the cluster
     */
    @Inject
    public TransportCreateRuleAction(
        TransportService transportService,
        ThreadPool threadPool,
        ActionFilters actionFilters,
        RulePersistenceServiceRegistry rulePersistenceServiceRegistry,
        RuleRoutingServiceRegistry ruleRoutingServiceRegistry,
        ClusterService clusterService
    ) {
        super(CreateRuleAction.NAME, actionFilters, transportService.getTaskManager());
        this.ruleRoutingServiceRegistry = ruleRoutingServiceRegistry;
        this.threadPool = threadPool;
        this.clusterService = clusterService;
        this.rulePersistenceServiceRegistry = rulePersistenceServiceRegistry;

        transportService.registerRequestHandler(
            CreateRuleAction.NAME,
            ThreadPool.Names.SAME,
            CreateRuleRequest::new,
            new TransportRequestHandler<CreateRuleRequest>() {
                @Override
                public void messageReceived(CreateRuleRequest request, TransportChannel channel, Task task) {
                    executeLocally(request, ActionListener.wrap(response -> {
                        try {
                            channel.sendResponse(response);
                        } catch (IOException e) {
                            logger.error("Failed to send CreateRuleResponse to transport channel", e);
                            throw new TransportException("Fail to send", e);
                        }
                    }, exception -> {
                        try {
                            channel.sendResponse(exception);
                        } catch (IOException e) {
                            logger.error("Failed to send exception response to transport channel", e);
                            throw new TransportException("Fail to send", e);
                        }
                    }));
                }
            }
        );
    }

    @Override
    protected void doExecute(Task task, CreateRuleRequest request, ActionListener<CreateRuleResponse> listener) {
        try {
            RuleUtils.validateMinimumNodeVersion(request.getRule().getAttributeMap(), clusterService.state().nodes().getMinNodeVersion());
        } catch (IllegalArgumentException e) {
            listener.onFailure(e);
            return;
        }
        ruleRoutingServiceRegistry.getRuleRoutingService(request.getRule().getFeatureType()).handleCreateRuleRequest(request, listener);
    }

    /**
     * Executes the create rule operation locally on the dedicated rule thread pool.
     * @param request the CreateRuleRequest
     * @param listener listener to handle response or failure
     */
    private void executeLocally(CreateRuleRequest request, ActionListener<CreateRuleResponse> listener) {
        threadPool.executor(RULE_THREAD_POOL_NAME).execute(() -> {
            final RulePersistenceService rulePersistenceService = rulePersistenceServiceRegistry.getRulePersistenceService(
                request.getRule().getFeatureType()
            );
            rulePersistenceService.createRule(request, listener);
        });
    }
}
