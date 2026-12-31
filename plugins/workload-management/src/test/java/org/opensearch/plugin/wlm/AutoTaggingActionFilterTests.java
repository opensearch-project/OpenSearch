/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.wlm;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.admin.cluster.node.tasks.cancel.CancelTasksRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchScrollRequest;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.action.support.ActionRequestMetadata;
import org.opensearch.action.support.ContextPreservingActionListener;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.metadata.WorkloadGroup;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.plugin.wlm.spi.AttributeExtractorExtension;
import org.opensearch.rule.InMemoryRuleProcessingService;
import org.opensearch.rule.RuleAttribute;
import org.opensearch.rule.attribute_extractor.AttributeExtractor;
import org.opensearch.rule.autotagging.Attribute;
import org.opensearch.rule.autotagging.FeatureType;
import org.opensearch.rule.storage.AttributeValueStoreFactory;
import org.opensearch.rule.storage.DefaultAttributeValueStore;
import org.opensearch.tasks.Task;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.wlm.WorkloadGroupTask;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.opensearch.plugin.wlm.WorkloadManagementPlugin.PRINCIPAL_ATTRIBUTE_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class AutoTaggingActionFilterTests extends OpenSearchTestCase {

    AutoTaggingActionFilter autoTaggingActionFilter;
    InMemoryRuleProcessingService ruleProcessingService;
    ThreadPool threadPool;
    ClusterService clusterService;
    Metadata metadata;

    public void setUp() throws Exception {
        super.setUp();
        threadPool = new TestThreadPool("AutoTaggingActionFilterTests");
        AttributeValueStoreFactory attributeValueStoreFactory = new AttributeValueStoreFactory(
            WLMFeatureType.WLM,
            DefaultAttributeValueStore::new
        );
        ruleProcessingService = spy(new InMemoryRuleProcessingService(attributeValueStoreFactory, null));
        clusterService = mock(ClusterService.class);
        ClusterState clusterState = mock(ClusterState.class);
        metadata = mock(Metadata.class);
        when(clusterService.state()).thenReturn(clusterState);
        when(clusterState.metadata()).thenReturn(metadata);
        when(metadata.workloadGroups()).thenReturn(Map.of());
        autoTaggingActionFilter = new AutoTaggingActionFilter(
            ruleProcessingService,
            threadPool,
            new HashMap<>(),
            mock(WlmClusterSettingValuesProvider.class),
            WLMFeatureType.WLM,
            clusterService
        );
    }

    public void tearDown() throws Exception {
        super.tearDown();
        threadPool.shutdownNow();
    }

    public void testOrder() {
        assertEquals(Integer.MAX_VALUE, autoTaggingActionFilter.order());
    }

    public void testApplyForValidRequest() {
        SearchRequest request = mock(SearchRequest.class);
        ActionFilterChain<ActionRequest, ActionResponse> mockFilterChain = mock(TestActionFilterChain.class);
        when(request.indices()).thenReturn(new String[] { "foo" });
        try (ThreadContext.StoredContext context = threadPool.getThreadContext().stashContext()) {
            when(ruleProcessingService.evaluateLabel(anyList())).thenReturn(Optional.of("TestQG_ID"));
            autoTaggingActionFilter.apply(mock(Task.class), "Test", request, ActionRequestMetadata.empty(), null, mockFilterChain);

            assertEquals("TestQG_ID", threadPool.getThreadContext().getHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER));
            verify(ruleProcessingService, times(1)).evaluateLabel(anyList());
        }
    }

    public void testApplyDoesNotOverwriteExistingHeader() {
        SearchRequest request = mock(SearchRequest.class);
        ActionFilterChain<ActionRequest, ActionResponse> mockFilterChain = mock(TestActionFilterChain.class);
        when(request.indices()).thenReturn(new String[] { "lookupidx" });
        // The header names a group this node knows, so the rule result must not replace it.
        when(metadata.workloadGroups()).thenReturn(Map.of("OuterQG_ID", mock(WorkloadGroup.class)));
        try (ThreadContext.StoredContext context = threadPool.getThreadContext().stashContext()) {
            threadPool.getThreadContext().putHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, "OuterQG_ID");
            when(ruleProcessingService.evaluateLabel(anyList())).thenReturn(Optional.of("NestedQG_ID"));

            // Must not throw "value for key [workloadGroupId] already present"
            autoTaggingActionFilter.apply(mock(Task.class), "Test", request, ActionRequestMetadata.empty(), null, mockFilterChain);

            assertEquals("OuterQG_ID", threadPool.getThreadContext().getHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER));
        }
    }

    public void testApplyIgnoresUnknownHeaderIdAndUsesRuleResult() {
        SearchRequest request = mock(SearchRequest.class);
        when(request.indices()).thenReturn(new String[] { "logs" });
        CapturingActionFilterChain chain = new CapturingActionFilterChain(threadPool);
        @SuppressWarnings("unchecked")
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        try (ThreadContext.StoredContext context = threadPool.getThreadContext().stashContext()) {
            threadPool.getThreadContext().putHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, "does-not-exist");
            when(ruleProcessingService.evaluateLabel(anyList())).thenReturn(Optional.of("RuleQG_ID"));

            autoTaggingActionFilter.apply(mock(Task.class), "Test", request, ActionRequestMetadata.empty(), listener, chain);

            // Downstream sees the rule result, not the unknown id.
            assertEquals("RuleQG_ID", chain.headerSeen.get());
            // The listener completes in the original context.
            assertTrue(chain.listenerSeen.get() instanceof ContextPreservingActionListener);
            // The calling thread's header is restored once chain.proceed returns.
            assertEquals("does-not-exist", threadPool.getThreadContext().getHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER));
            // The client is told the unknown id was ignored.
            assertWarnings(
                "workload group [does-not-exist] in the [workloadGroupId] header does not exist and was ignored. "
                    + "The request uses workload group [RuleQG_ID]."
            );
        }
    }

    public void testApplyUsesDefaultGroupWhenUnknownHeaderAndNoRuleMatches() {
        SearchRequest request = mock(SearchRequest.class);
        when(request.indices()).thenReturn(new String[] { "logs" });
        CapturingActionFilterChain chain = new CapturingActionFilterChain(threadPool);
        @SuppressWarnings("unchecked")
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        try (ThreadContext.StoredContext context = threadPool.getThreadContext().stashContext()) {
            threadPool.getThreadContext().putHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, "does-not-exist");
            when(ruleProcessingService.evaluateLabel(anyList())).thenReturn(Optional.empty());

            autoTaggingActionFilter.apply(mock(Task.class), "Test", request, ActionRequestMetadata.empty(), listener, chain);

            assertEquals(WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get(), chain.headerSeen.get());
            assertWarnings(
                "workload group [does-not-exist] in the [workloadGroupId] header does not exist and was ignored. "
                    + "The request uses workload group [DEFAULT_WORKLOAD_GROUP]."
            );
        }
    }

    public void testApplyKeepsKnownHeaderId() {
        SearchRequest request = mock(SearchRequest.class);
        when(request.indices()).thenReturn(new String[] { "logs" });
        CapturingActionFilterChain chain = new CapturingActionFilterChain(threadPool);
        @SuppressWarnings("unchecked")
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        when(metadata.workloadGroups()).thenReturn(Map.of("KnownQG_ID", mock(WorkloadGroup.class)));
        try (ThreadContext.StoredContext context = threadPool.getThreadContext().stashContext()) {
            threadPool.getThreadContext().putHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, "KnownQG_ID");
            when(ruleProcessingService.evaluateLabel(anyList())).thenReturn(Optional.of("RuleQG_ID"));

            autoTaggingActionFilter.apply(mock(Task.class), "Test", request, ActionRequestMetadata.empty(), listener, chain);

            // The known header wins over the rule result, as before, and no warning is issued.
            assertEquals("KnownQG_ID", chain.headerSeen.get());
            assertSame(listener, chain.listenerSeen.get());
            assertNoDeprecationWarnings();
        }
    }

    public void testApplySkipsWarningForCrossClusterSubRequest() {
        SearchRequest request = mock(SearchRequest.class);
        when(request.indices()).thenReturn(new String[] { "logs" });
        when(request.getLocalClusterAlias()).thenReturn("b");
        CapturingActionFilterChain chain = new CapturingActionFilterChain(threadPool);
        @SuppressWarnings("unchecked")
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        try (ThreadContext.StoredContext context = threadPool.getThreadContext().stashContext()) {
            threadPool.getThreadContext().putHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, "does-not-exist");
            when(ruleProcessingService.evaluateLabel(anyList())).thenReturn(Optional.of("RuleQG_ID"));

            autoTaggingActionFilter.apply(mock(Task.class), "Test", request, ActionRequestMetadata.empty(), listener, chain);

            // The remote cluster's own rules apply, but the client is not warned about the local cluster's id.
            assertEquals("RuleQG_ID", chain.headerSeen.get());
            assertNoDeprecationWarnings();
        }
    }

    public void testApplyOverridesNodeDefaultWorkloadGroup() {
        Settings settings = Settings.builder()
            .put("request.headers." + WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, "NodeDefaultQG_ID")
            .build();
        ThreadPool defaultHeaderPool = new TestThreadPool("AutoTaggingActionFilterDefaultHeaderTests", settings);
        try {
            AutoTaggingActionFilter filter = new AutoTaggingActionFilter(
                ruleProcessingService,
                defaultHeaderPool,
                new HashMap<>(),
                mock(WlmClusterSettingValuesProvider.class),
                WLMFeatureType.WLM,
                clusterService
            );
            SearchRequest request = mock(SearchRequest.class);
            ActionFilterChain<ActionRequest, ActionResponse> mockFilterChain = mock(TestActionFilterChain.class);
            when(request.indices()).thenReturn(new String[] { "foo" });
            try (ThreadContext.StoredContext context = defaultHeaderPool.getThreadContext().stashContext()) {
                assertEquals(
                    "NodeDefaultQG_ID",
                    defaultHeaderPool.getThreadContext().getHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER)
                );
                when(ruleProcessingService.evaluateLabel(anyList())).thenReturn(Optional.of("TestQG_ID"));

                filter.apply(mock(Task.class), "Test", request, ActionRequestMetadata.empty(), null, mockFilterChain);

                assertEquals("TestQG_ID", defaultHeaderPool.getThreadContext().getHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER));
            }
        } finally {
            defaultHeaderPool.shutdownNow();
        }
    }

    public void testApplyForInValidRequest() {
        ActionFilterChain<ActionRequest, ActionResponse> mockFilterChain = mock(TestActionFilterChain.class);
        CancelTasksRequest request = new CancelTasksRequest();
        autoTaggingActionFilter.apply(mock(Task.class), "Test", request, ActionRequestMetadata.empty(), null, mockFilterChain);

        verify(ruleProcessingService, times(0)).evaluateLabel(anyList());
    }

    public void testApplySetsThrottlePrincipalOnTaskWhenExtractorPresent() {
        // A feature type that includes a "principal" attribute + a matching extractor extension in the map.
        Attribute principalAttr = new Attribute() {
            @Override
            public String getName() {
                return PRINCIPAL_ATTRIBUTE_NAME;
            }

            @Override
            public void validateAttribute() {}

            @Override
            public void writeTo(StreamOutput out) throws IOException {}
        };
        FeatureType featureTypeWithPrincipal = new FeatureType() {
            @Override
            public String getName() {
                return "wlm";
            }

            @Override
            public Map<Attribute, Integer> getOrderedAttributes() {
                return Map.of(principalAttr, 1);
            }
        };
        AttributeExtractor<String> principalExtractor = new AttributeExtractor<>() {
            @Override
            public Attribute getAttribute() {
                return principalAttr;
            }

            @Override
            public Iterable<String> extract() {
                return List.of("username|alice", "role|admin");
            }

            @Override
            public LogicalOperator getLogicalOperator() {
                return LogicalOperator.OR;
            }
        };
        AttributeExtractorExtension extension = () -> principalExtractor;
        Map<Attribute, AttributeExtractorExtension> extensions = Map.of(principalAttr, extension);

        InMemoryRuleProcessingService svc = spy(
            new InMemoryRuleProcessingService(
                new AttributeValueStoreFactory(featureTypeWithPrincipal, DefaultAttributeValueStore::new),
                null
            )
        );
        AutoTaggingActionFilter filter = new AutoTaggingActionFilter(
            svc,
            threadPool,
            extensions,
            mock(WlmClusterSettingValuesProvider.class),
            featureTypeWithPrincipal,
            clusterService
        );

        SearchRequest request = mock(SearchRequest.class);
        when(request.indices()).thenReturn(new String[] { "foo" });
        ActionFilterChain<ActionRequest, ActionResponse> chain = mock(TestActionFilterChain.class);
        WorkloadGroupTask task = newWorkloadGroupTask();
        try (ThreadContext.StoredContext ctx = threadPool.getThreadContext().stashContext()) {
            when(svc.evaluateLabel(anyList())).thenReturn(Optional.of("QG"));
            filter.apply(task, "Test", request, ActionRequestMetadata.empty(), null, chain);

            // Both tokens are joined onto the task.
            assertEquals(
                "username|alice" + WorkloadGroupTask.WORKLOAD_GROUP_PRINCIPAL_VALUE_DELIMITER + "role|admin",
                task.getThrottlePrincipal()
            );
            // Not in the thread context, which is serialized to every shard and remote cluster.
            assertNull(threadPool.getThreadContext().getHeader("workloadGroupPrincipal"));
        }
    }

    public void testApplyTwiceOnOneThreadContextIsTolerated() {
        // The filter can run twice on one ThreadContext (an _msearch draining its queue from a response handler), and
        // putHeader throws on a repeat, so the principal must live on the task.
        Attribute principalAttr = new Attribute() {
            @Override
            public String getName() {
                return PRINCIPAL_ATTRIBUTE_NAME;
            }

            @Override
            public void validateAttribute() {}

            @Override
            public void writeTo(StreamOutput out) throws IOException {}
        };
        FeatureType featureTypeWithPrincipal = new FeatureType() {
            @Override
            public String getName() {
                return "wlm";
            }

            @Override
            public Map<Attribute, Integer> getOrderedAttributes() {
                return Map.of(principalAttr, 1);
            }
        };
        AtomicInteger extractCalls = new AtomicInteger();
        AttributeExtractor<String> principalExtractor = new AttributeExtractor<>() {
            @Override
            public Attribute getAttribute() {
                return principalAttr;
            }

            @Override
            public Iterable<String> extract() {
                extractCalls.incrementAndGet();
                return List.of("username|alice");
            }

            @Override
            public LogicalOperator getLogicalOperator() {
                return LogicalOperator.OR;
            }
        };
        AttributeExtractorExtension extension = () -> principalExtractor;
        InMemoryRuleProcessingService svc = spy(
            new InMemoryRuleProcessingService(
                new AttributeValueStoreFactory(featureTypeWithPrincipal, DefaultAttributeValueStore::new),
                null
            )
        );
        AutoTaggingActionFilter filter = new AutoTaggingActionFilter(
            svc,
            threadPool,
            Map.of(principalAttr, extension),
            mock(WlmClusterSettingValuesProvider.class),
            featureTypeWithPrincipal,
            clusterService
        );

        SearchRequest request = mock(SearchRequest.class);
        when(request.indices()).thenReturn(new String[] { "foo" });
        ActionFilterChain<ActionRequest, ActionResponse> chain = mock(TestActionFilterChain.class);
        WorkloadGroupTask first = newWorkloadGroupTask();
        WorkloadGroupTask second = newWorkloadGroupTask();
        try (ThreadContext.StoredContext ctx = threadPool.getThreadContext().stashContext()) {
            // No label, so only the principal is under test.
            when(svc.evaluateLabel(anyList())).thenReturn(Optional.empty());
            filter.apply(first, "Test", request, ActionRequestMetadata.empty(), null, chain);
            filter.apply(second, "Test", request, ActionRequestMetadata.empty(), null, chain);

            // Each sub-request carries its own principal, and neither run threw on a duplicate key.
            assertEquals("username|alice", first.getThrottlePrincipal());
            assertEquals("username|alice", second.getThrottlePrincipal());
            assertNull(threadPool.getThreadContext().getHeader("workloadGroupPrincipal"));
            // extract() may be single-use, so it must be called once per request.
            assertEquals("extract() must be invoked once per request", 2, extractCalls.get());
        }
    }

    public void testApplyLeavesThrottlePrincipalUnsetWhenNoExtractor() {
        // No principal extractor, so the principal stays null and username/role throttling fails open.
        SearchRequest request = mock(SearchRequest.class);
        when(request.indices()).thenReturn(new String[] { "foo" });
        ActionFilterChain<ActionRequest, ActionResponse> chain = mock(TestActionFilterChain.class);
        try (ThreadContext.StoredContext ctx = threadPool.getThreadContext().stashContext()) {
            when(ruleProcessingService.evaluateLabel(anyList())).thenReturn(Optional.of("QG"));
            WorkloadGroupTask task = newWorkloadGroupTask();
            autoTaggingActionFilter.apply(task, "Test", request, ActionRequestMetadata.empty(), null, chain);
            assertNull(task.getThrottlePrincipal());
        }
    }

    public void testApplyForScrollRequestWithOriginalIndices() {
        SearchScrollRequest request = mock(SearchScrollRequest.class);
        ActionFilterChain<ActionRequest, ActionResponse> chain = mock(TestActionFilterChain.class);

        @SuppressWarnings("unchecked")
        ActionRequestMetadata<ActionRequest, ActionResponse> metadata = mock(ActionRequestMetadata.class);
        when(request.originalIndicesOrEmpty()).thenReturn(new String[] { "logs-scroll-index" });

        try (ThreadContext.StoredContext ctx = threadPool.getThreadContext().stashContext()) {
            doAnswer(inv -> {
                @SuppressWarnings("unchecked")
                List<AttributeExtractor<String>> extractors = inv.getArgument(0);

                assertNotNull(extractors);
                assertEquals(1, extractors.size());

                AttributeExtractor<String> ex = extractors.get(0);
                assertEquals(RuleAttribute.INDEX_PATTERN, ex.getAttribute());

                List<String> values = new ArrayList<>();
                ex.extract().forEach(values::add);
                assertEquals(List.of("logs-scroll-index"), values);

                return Optional.of("ScrollQG_ID");
            }).when(ruleProcessingService).evaluateLabel(any());

            autoTaggingActionFilter.apply(mock(Task.class), "Test", request, metadata, null, chain);

            assertEquals("ScrollQG_ID", threadPool.getThreadContext().getHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER));
            verify(ruleProcessingService, times(1)).evaluateLabel(anyList());
        }
    }

    public enum WLMFeatureType implements FeatureType {
        WLM;

        @Override
        public String getName() {
            return "";
        }

        @Override
        public Map<Attribute, Integer> getOrderedAttributes() {
            return Map.of(TestAttribute.TEST_ATTRIBUTE, 1);
        }
    }

    public enum TestAttribute implements Attribute {
        TEST_ATTRIBUTE("test_attribute"),
        INVALID_ATTRIBUTE("invalid_attribute");

        private final String name;

        TestAttribute(String name) {
            this.name = name;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public void validateAttribute() {}

        @Override
        public void writeTo(StreamOutput out) throws IOException {}
    }

    private static WorkloadGroupTask newWorkloadGroupTask() {
        return new WorkloadGroupTask(1L, "transport", "Test", "test task", TaskId.EMPTY_TASK_ID, Map.of());
    }

    private static class TestActionFilterChain implements ActionFilterChain<ActionRequest, ActionResponse> {
        @Override
        public void proceed(Task task, String action, ActionRequest request, ActionListener<ActionResponse> listener) {

        }
    }

    /**
     * Records the workload group header and the listener the filter hands to the chain, so tests can assert what
     * downstream code sees while the filter's replaced header is installed.
     */
    private static class CapturingActionFilterChain implements ActionFilterChain<ActionRequest, ActionResponse> {
        final AtomicReference<String> headerSeen = new AtomicReference<>();
        final AtomicReference<ActionListener<ActionResponse>> listenerSeen = new AtomicReference<>();
        final ThreadPool threadPool;

        CapturingActionFilterChain(ThreadPool threadPool) {
            this.threadPool = threadPool;
        }

        @Override
        public void proceed(Task task, String action, ActionRequest request, ActionListener<ActionResponse> listener) {
            headerSeen.set(threadPool.getThreadContext().getHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER));
            listenerSeen.set(listener);
        }
    }
}
