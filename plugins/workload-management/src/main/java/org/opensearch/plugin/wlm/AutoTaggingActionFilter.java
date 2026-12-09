/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.wlm;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.IndicesRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchScrollRequest;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.action.support.ActionRequestMetadata;
import org.opensearch.action.support.ContextPreservingActionListener;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.logging.HeaderWarning;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.plugin.wlm.rule.attribute_extractor.IndicesExtractor;
import org.opensearch.plugin.wlm.spi.AttributeExtractorExtension;
import org.opensearch.rule.InMemoryRuleProcessingService;
import org.opensearch.rule.RuleAttribute;
import org.opensearch.rule.attribute_extractor.AttributeExtractor;
import org.opensearch.rule.autotagging.Attribute;
import org.opensearch.rule.autotagging.FeatureType;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.wlm.WlmMode;
import org.opensearch.wlm.WorkloadGroupTask;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

import static org.opensearch.plugin.wlm.WorkloadManagementPlugin.PRINCIPAL_ATTRIBUTE_NAME;

/**
 * This class is responsible to evaluate and assign the WORKLOAD_GROUP_ID header in ThreadContext
 */
public class AutoTaggingActionFilter implements ActionFilter {
    private final InMemoryRuleProcessingService ruleProcessingService;
    private final ThreadPool threadPool;
    private final Map<Attribute, AttributeExtractorExtension> attributeExtensions;
    private final WlmClusterSettingValuesProvider wlmClusterSettingValuesProvider;
    private final FeatureType featureType;
    private final ClusterService clusterService;

    /**
     * Main constructor
     * @param ruleProcessingService provides access to in memory view of rules
     * @param threadPool to access assign the label
     * @param attributeExtensions
     * @param wlmClusterSettingValuesProvider
     * @param featureType
     * @param clusterService to read the workload groups known to this node
     */
    public AutoTaggingActionFilter(
        InMemoryRuleProcessingService ruleProcessingService,
        ThreadPool threadPool,
        Map<Attribute, AttributeExtractorExtension> attributeExtensions,
        WlmClusterSettingValuesProvider wlmClusterSettingValuesProvider,
        FeatureType featureType,
        ClusterService clusterService
    ) {
        this.ruleProcessingService = ruleProcessingService;
        this.threadPool = threadPool;
        this.attributeExtensions = attributeExtensions;
        this.wlmClusterSettingValuesProvider = wlmClusterSettingValuesProvider;
        this.featureType = featureType;
        this.clusterService = clusterService;
    }

    @Override
    public int order() {
        return Integer.MAX_VALUE;
    }

    @Override
    public <Request extends ActionRequest, Response extends ActionResponse> void apply(
        Task task,
        String action,
        Request request,
        ActionRequestMetadata<Request, Response> actionRequestMetadata,
        ActionListener<Response> listener,
        ActionFilterChain<Request, Response> chain
    ) {
        final boolean isSearchRequest = request instanceof SearchRequest;
        final boolean isSearchScrollRequest = request instanceof SearchScrollRequest;
        final boolean isValidRequest = isSearchRequest || isSearchScrollRequest;

        if (!isValidRequest || wlmClusterSettingValuesProvider.getWlmMode() == WlmMode.DISABLED) {
            chain.proceed(task, action, request, listener);
            return;
        }
        List<AttributeExtractor<String>> attributeExtractors = new ArrayList<>();
        if (isSearchRequest) {
            attributeExtractors.add(new IndicesExtractor((IndicesRequest) request));
        } else {
            // Scroll: recover the original user-provided indices from ParsedScrollId
            final String[] originalIndices = ((SearchScrollRequest) request).originalIndicesOrEmpty();
            if (originalIndices.length > 0) {
                attributeExtractors.add(new AttributeExtractor<>() {
                    @Override
                    public Attribute getAttribute() {
                        return RuleAttribute.INDEX_PATTERN;
                    }

                    @Override
                    public Iterable<String> extract() {
                        return Arrays.asList(originalIndices);
                    }

                    @Override
                    public LogicalOperator getLogicalOperator() {
                        return LogicalOperator.AND;
                    }
                });
            }
        }

        List<String> principalValues = null;
        if (featureType.getAllowedAttributesRegistry().containsKey(PRINCIPAL_ATTRIBUTE_NAME)) {
            Attribute attribute = featureType.getAllowedAttributesRegistry().get(PRINCIPAL_ATTRIBUTE_NAME);
            assert attributeExtensions.containsKey(attribute);
            final AttributeExtractor<String> extractor = attributeExtensions.get(attribute).getAttributeExtractor();
            // Materialize once: extract() has no re-iterability contract, and an empty second read would disable throttling.
            final List<String> values = new ArrayList<>();
            extractor.extract().forEach(values::add);
            principalValues = values;
            attributeExtractors.add(new AttributeExtractor<>() {
                @Override
                public Attribute getAttribute() {
                    return extractor.getAttribute();
                }

                @Override
                public Iterable<String> extract() {
                    return values;
                }

                @Override
                public LogicalOperator getLogicalOperator() {
                    return extractor.getLogicalOperator();
                }
            });
        }

        Optional<String> label = ruleProcessingService.evaluateLabel(attributeExtractors);
        ThreadContext threadContext = threadPool.getThreadContext();
        final String headerGroupId = threadContext.getRequestHeadersOnly().get(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER);
        ActionListener<Response> listenerToUse = listener;
        ThreadContext.StoredContext replacedHeaderContext = null;
        if (headerGroupId == null) {
            label.ifPresent(s -> threadContext.putHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, s));
        } else if (isKnownWorkloadGroup(headerGroupId) == false) {
            // The header names a group this node does not know, so it is ignored and the rule result applies as if
            // no header was sent; otherwise the request would silently run with no WLM throttling, limits or
            // accounting. A CCS sub-request carries the local cluster's group id, which the remote cluster cannot
            // know, so the remote cluster's own rules apply to it instead.
            final String resolvedGroupId = label.orElse(WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get());
            if (isSearchRequest == false || ((SearchRequest) request).getLocalClusterAlias() == null) {
                HeaderWarning.addWarning(
                    "workload group [{}] in the [workloadGroupId] header does not exist and was ignored. "
                        + "The request uses workload group [{}].",
                    headerGroupId,
                    resolvedGroupId
                );
            }
            // Capture the original context before switching so the listener completes in it, and restore the
            // calling thread's request headers when chain.proceed returns: _msearch starts later items on the
            // calling thread and they must not inherit the resolved id.
            final Supplier<ThreadContext.StoredContext> originalContext = threadContext.newRestorableContext(true);
            listenerToUse = new ContextPreservingActionListener<>(originalContext, listener);
            // newStoredContext(true) captures the current context and restores it on close, preserving
            // response headers added in the meantime; putHeader then replaces the header in the current
            // thread, which is all the removed helper did for this call site.
            replacedHeaderContext = threadContext.newStoredContext(true);
            threadContext.putHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, resolvedGroupId);
        }
        // Carried on the task, not the thread context; see WorkloadGroupTask#setThrottlePrincipal.
        if (principalValues != null && task instanceof WorkloadGroupTask) {
            String principal = String.join(WorkloadGroupTask.WORKLOAD_GROUP_PRINCIPAL_VALUE_DELIMITER, principalValues);
            if (principal.isEmpty() == false) {
                ((WorkloadGroupTask) task).setThrottlePrincipal(principal);
            }
        }
        try {
            chain.proceed(task, action, request, listenerToUse);
        } finally {
            if (replacedHeaderContext != null) {
                replacedHeaderContext.close();
            }
        }
    }

    /**
     * Whether the given workload group id exists on this node: either the default group, which is always known, or
     * a group in the cluster-state workload group metadata.
     */
    private boolean isKnownWorkloadGroup(String workloadGroupId) {
        if (WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get().equals(workloadGroupId)) {
            return true;
        }
        return clusterService.state().metadata().workloadGroups().containsKey(workloadGroupId);
    }
}
