/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.fs;

import org.opensearch.action.admin.indices.create.CreateIndexRequest;
import org.opensearch.action.admin.indices.create.CreateIndexResponse;
import org.opensearch.action.admin.indices.mapping.put.PutMappingRequest;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.action.support.clustermanager.AcknowledgedResponse;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.ClusterStateUpdateTask;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.Priority;
import org.opensearch.common.logging.HeaderWarning;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.action.ActionListener;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.transport.client.Client;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

/**
 * Checks that pull-based indices whose mappings leave fields unmapped get a warning in the response, on index creation
 * and on mapping updates, when the request is sent to a node that is not the cluster manager.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
public class IngestionMappingWarningIT extends OpenSearchIntegTestCase {

    private static final String FUTURE = ". This will be rejected in a future major version.";

    private Client client;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(FilePlugin.class);
    }

    @Override
    public void setUp() throws Exception {
        super.setUp();
        internalCluster().startClusterManagerOnlyNode();
        client = client(internalCluster().startDataOnlyNode());
    }

    public void testAnIndexWithoutMappingsWarnsEveryTime() {
        for (String index : List.of("first", "second")) {
            // a fixed deprecation key alone would only warn once per node
            assertThat(
                create(index, null),
                contains(
                    "index ["
                        + index
                        + "] has no mapped fields: pull-based ingestion does not add fields from documents, so only queries "
                        + "such as [match_all] find them; map the fields and set [dynamic] to [strict] or [false]"
                        + FUTURE
                )
            );
        }
    }

    public void testTheDefaultDynamicFromATemplateWarns() {
        assertAcked(
            client.admin()
                .indices()
                .preparePutTemplate("orders")
                .setPatterns(List.of("orders*"))
                .setMapping("{\"properties\":{\"name\":{\"type\":\"keyword\"}}}", XContentType.JSON)
                .get()
        );
        assertThat(
            create("orders", null),
            contains(
                "index [orders] leaves [dynamic] at its default: pull-based ingestion does not add fields from documents, so "
                    + "unmapped fields are not searchable; set [dynamic] to [strict] or [false]"
                    + FUTURE
            )
        );
    }

    public void testAStrictIndexDoesNotWarnUntilAMappingUpdateEnablesDynamicMapping() {
        assertThat(create("strict", "{\"dynamic\":\"strict\",\"properties\":{\"name\":{\"type\":\"keyword\"}}}"), empty());
        List<String> warnings = this.<AcknowledgedResponse>call(
            (c, listener) -> c.admin()
                .indices()
                .putMapping(new PutMappingRequest("strict").source("{\"dynamic\":true}", XContentType.JSON), listener)
        );
        assertThat(
            warnings,
            contains(
                "index [strict] sets [dynamic] to [true]: pull-based ingestion does not add fields from documents, so unmapped "
                    + "fields are not searchable; set it to [strict] or [false]"
                    + FUTURE
            )
        );
    }

    public void testWarningsOfBatchedMappingUpdatesStayWithTheirRequest() throws Exception {
        assertThat(create("pull", "{\"dynamic\":\"strict\",\"properties\":{\"name\":{\"type\":\"keyword\"}}}"), empty());
        assertAcked(client.admin().indices().prepareCreate("push").setMapping("name", "type=keyword").get());

        // holds the cluster manager, so both updates are queued and then run in one batch
        CountDownLatch blocked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        internalCluster().getInstance(ClusterService.class, internalCluster().getClusterManagerName())
            .submitStateUpdateTask("block", new ClusterStateUpdateTask(Priority.URGENT) {
                @Override
                public ClusterState execute(ClusterState currentState) throws Exception {
                    blocked.countDown();
                    assertTrue(release.await(30, TimeUnit.SECONDS));
                    return currentState;
                }

                @Override
                public void onFailure(String source, Exception e) {
                    throw new AssertionError(e);
                }
            });
        assertTrue(blocked.await(30, TimeUnit.SECONDS));
        PlainActionFuture<List<String>> pull;
        PlainActionFuture<List<String>> push;
        try {
            pull = this.<AcknowledgedResponse>start(
                (c, listener) -> c.admin()
                    .indices()
                    .putMapping(new PutMappingRequest("pull").source("{\"dynamic\":true}", XContentType.JSON), listener)
            );
            push = this.<AcknowledgedResponse>start(
                (c, listener) -> c.admin()
                    .indices()
                    .putMapping(
                        new PutMappingRequest("push").source("{\"properties\":{\"price\":{\"type\":\"integer\"}}}", XContentType.JSON),
                        listener
                    )
            );
            // both are queued on the cluster manager before it is released
            ClusterService clusterManager = internalCluster().getInstance(ClusterService.class, internalCluster().getClusterManagerName());
            assertBusy(
                () -> assertThat(
                    clusterManager.getClusterManagerService()
                        .pendingTasks()
                        .stream()
                        .filter(t -> t.getSource().toString().startsWith("put-mapping"))
                        .count(),
                    equalTo(2L)
                )
            );
        } finally {
            release.countDown();
        }

        assertThat(
            pull.actionGet(),
            contains(
                "index [pull] sets [dynamic] to [true]: pull-based ingestion does not add fields from documents, so unmapped "
                    + "fields are not searchable; set it to [strict] or [false]"
                    + FUTURE
            )
        );
        assertThat("the other request in the batch gets no warning", push.actionGet(), empty());
    }

    private List<String> create(String index, String mappings) {
        CreateIndexRequest request = new CreateIndexRequest(index).settings(
            Settings.builder()
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                .put("index.replication.type", "SEGMENT")
                .put("index.ingestion_source.type", "FILE")
                .put("index.ingestion_source.param.stream", "stream")
                .put("index.ingestion_source.param.base_directory", createTempDir().toString())
        );
        if (mappings != null) {
            request.mapping(mappings, XContentType.JSON);
        }
        return this.<CreateIndexResponse>call((c, listener) -> c.admin().indices().create(request, listener));
    }

    /** Runs a request and returns the warnings of its response, read where the REST layer reads them. */
    private <T> List<String> call(BiConsumer<Client, ActionListener<T>> action) {
        return this.<T>start(action).actionGet();
    }

    private <T> PlainActionFuture<List<String>> start(BiConsumer<Client, ActionListener<T>> action) {
        ThreadContext threadContext = client.threadPool().getThreadContext();
        PlainActionFuture<List<String>> warnings = new PlainActionFuture<>();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            action.accept(client, ActionListener.wrap(response -> {
                List<String> headers = threadContext.getResponseHeaders().getOrDefault("Warning", List.of());
                warnings.onResponse(headers.stream().map(h -> HeaderWarning.extractWarningValueFromWarningHeader(h, false)).toList());
            }, warnings::onFailure));
        }
        return warnings;
    }
}
