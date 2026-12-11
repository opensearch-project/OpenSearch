/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.rest.action.document;

import org.opensearch.OpenSearchTimeoutException;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.DocWriteRequest.OpType;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.ingestion.IngestionBulkAction;
import org.opensearch.action.ingestion.IngestionBulkItemResponse;
import org.opensearch.action.ingestion.IngestionBulkRequest;
import org.opensearch.action.ingestion.IngestionBulkResponse;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.index.VersionType;
import org.opensearch.rest.RestRequest;
import org.opensearch.test.rest.FakeRestChannel;
import org.opensearch.test.rest.FakeRestRequest;
import org.opensearch.test.rest.RestActionTestCase;
import org.junit.Before;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

public class RestIngestionWriteActionTests extends RestActionTestCase {

    private final AtomicReference<IngestionBulkRequest> captured = new AtomicReference<>();
    private final AtomicReference<IngestionBulkResponse> reply = new AtomicReference<>();

    @Before
    public void setUpHandlers() {
        controller().registerHandler(new RestIngestionBulkAction());
        controller().registerHandler(new RestIngestionDocAction());
        verifyingClient.setExecuteVerifier((action, request) -> {
            assertEquals(IngestionBulkAction.INSTANCE, action);
            captured.set((IngestionBulkRequest) request);
            return reply.get();
        });
    }

    public void testBulkParsesTheBulkFormat() {
        String body = """
            { "index":  { "_id": "1", "version": 7, "version_type": "external" } }
            { "item": "book" }
            { "index":  {} }
            { "msg": "user logged in" }
            { "delete": { "_id": "3" } }
            { "create": { "_id": "4" } }
            { "item": "pen" }
            { "update": { "_id": "5" } }
            { "doc": { "item": "cup" } }
            { "index":  { "_index": "other", "_id": "6" } }
            { "item": "mug" }
            """;
        reply.set(new IngestionBulkResponse(List.of(), 1));
        FakeRestChannel channel = dispatch(
            RestRequest.Method.POST,
            "/orders/ingestion/_bulk",
            Map.of("routing", "r1", "pipeline", "p1", "timeout", "10s"),
            body
        );

        assertEquals(RestStatus.OK, channel.capturedResponse().status());
        IngestionBulkRequest request = captured.get();
        assertEquals("orders", request.index());
        assertEquals(TimeValue.timeValueSeconds(10), request.timeout());
        List<DocWriteRequest<?>> items = request.requests();
        assertEquals(6, items.size());

        IndexRequest first = (IndexRequest) items.get(0);
        assertEquals("orders", first.index());
        assertEquals("1", first.id());
        assertEquals(7, first.version());
        assertEquals(VersionType.EXTERNAL, first.versionType());
        assertEquals("r1", first.routing());
        assertEquals("p1", first.getPipeline());
        assertNull(items.get(1).id());
        assertTrue(items.get(2) instanceof DeleteRequest);
        // parsed so that they fail individually when the request runs
        assertEquals(OpType.CREATE, items.get(3).opType());
        assertTrue(items.get(4) instanceof UpdateRequest);
        assertEquals("other", items.get(5).index());
    }

    public void testBulkResponseIsTheBulkShape() {
        reply.set(new IngestionBulkResponse(List.of(IngestionBulkItemResponse.accepted(OpType.INDEX, "orders", "1", null, 0, "41")), 8));
        FakeRestChannel channel = dispatch(
            RestRequest.Method.POST,
            "/orders/ingestion/_bulk",
            Map.of(),
            "{\"index\":{\"_id\":\"1\"}}\n{}\n"
        );
        Map<String, Object> body = body(channel);
        assertEquals(RestStatus.OK, channel.capturedResponse().status());
        assertEquals(false, body.get("errors"));
        assertEquals(
            List.of(
                Map.of(
                    "index",
                    Map.of(
                        "_index",
                        "orders",
                        "_id",
                        "1",
                        "result",
                        "accepted",
                        "status",
                        202,
                        "_ingestion",
                        Map.of("partition", 0, "offset", "41")
                    )
                )
            ),
            body.get("items")
        );
    }

    public void testHandlersCopyTheRequestBody() {
        // the timeout can answer while operations are still being read, so the body must not be a pooled buffer
        assertFalse(new RestIngestionBulkAction().allowsUnsafeBuffers());
        assertFalse(new RestIngestionDocAction().allowsUnsafeBuffers());
    }

    public void testRefreshIsRejected() {
        for (String path : List.of("/orders/ingestion/_bulk", "/orders/ingestion/_doc/1")) {
            FakeRestChannel channel = dispatch(RestRequest.Method.PUT, path, Map.of("refresh", "true"), "{\"index\":{}}\n{}\n");
            assertEquals(RestStatus.BAD_REQUEST, channel.capturedResponse().status());
            assertTrue(
                channel.capturedResponse().content().utf8ToString(),
                channel.capturedResponse().content().utf8ToString().contains("refresh is not supported by the ingestion write API")
            );
        }
        assertNull(captured.get());
    }

    public void testConditionalWriteParametersAreNotAccepted() {
        for (String param : List.of("if_seq_no", "if_primary_term")) {
            FakeRestChannel channel = dispatch(
                RestRequest.Method.PUT,
                "/orders/ingestion/_doc/1",
                Map.of(param, "1"),
                "{\"item\":\"book\"}"
            );
            assertEquals(RestStatus.BAD_REQUEST, channel.capturedResponse().status());
            assertTrue(
                channel.capturedResponse().content().utf8ToString(),
                channel.capturedResponse().content().utf8ToString().contains(param)
            );
        }
        assertNull(captured.get());
    }

    public void testIndexOneDocument() {
        reply.set(new IngestionBulkResponse(List.of(IngestionBulkItemResponse.accepted(OpType.INDEX, "orders", "1", 7L, 0, "43")), 2));
        FakeRestChannel channel = dispatch(
            RestRequest.Method.PUT,
            "/orders/ingestion/_doc/1",
            Map.of("version", "7", "version_type", "external", "routing", "r1", "pipeline", "p1"),
            "{\"item\":\"book\"}"
        );

        IndexRequest item = (IndexRequest) captured.get().requests().get(0);
        assertEquals("1", item.id());
        assertEquals(7, item.version());
        assertEquals(VersionType.EXTERNAL, item.versionType());
        assertEquals("r1", item.routing());
        assertEquals("p1", item.getPipeline());
        assertEquals(Map.of("item", "book"), item.sourceAsMap());

        assertEquals(RestStatus.ACCEPTED, channel.capturedResponse().status());
        assertEquals(
            Map.of(
                "_index",
                "orders",
                "_id",
                "1",
                "_version",
                7,
                "result",
                "accepted",
                "_ingestion",
                Map.of("partition", 0, "offset", "43")
            ),
            body(channel)
        );
    }

    public void testIndexOneDocumentWithAGeneratedId() {
        reply.set(new IngestionBulkResponse(List.of(IngestionBulkItemResponse.accepted(OpType.INDEX, "orders", "gen-1", null, 1, "7")), 2));
        FakeRestChannel channel = dispatch(RestRequest.Method.POST, "/orders/ingestion/_doc", Map.of(), "{\"msg\":\"hi\"}");
        assertNull(captured.get().requests().get(0).id());
        assertEquals(RestStatus.ACCEPTED, channel.capturedResponse().status());
        assertEquals("gen-1", body(channel).get("_id"));
    }

    public void testDeleteOneDocument() {
        reply.set(new IngestionBulkResponse(List.of(IngestionBulkItemResponse.accepted(OpType.DELETE, "orders", "1", 9L, 0, "44")), 2));
        FakeRestChannel channel = dispatch(
            RestRequest.Method.DELETE,
            "/orders/ingestion/_doc/1",
            Map.of("version", "9", "version_type", "external"),
            null
        );
        DeleteRequest item = (DeleteRequest) captured.get().requests().get(0);
        assertEquals("1", item.id());
        assertEquals(9, item.version());
        assertEquals(RestStatus.ACCEPTED, channel.capturedResponse().status());
        assertEquals("accepted", body(channel).get("result"));
    }

    public void testAFailedDocumentIsAnErrorResponse() {
        reply.set(
            new IngestionBulkResponse(
                List.of(
                    IngestionBulkItemResponse.failed(
                        OpType.INDEX,
                        "orders",
                        "1",
                        new OpenSearchTimeoutException("write to partition [0] did not complete within [1m]; it may still be written")
                    )
                ),
                60000
            )
        );
        FakeRestChannel channel = dispatch(RestRequest.Method.PUT, "/orders/ingestion/_doc/1", Map.of(), "{\"item\":\"book\"}");
        assertEquals(RestStatus.GATEWAY_TIMEOUT, channel.capturedResponse().status());
        @SuppressWarnings("unchecked")
        Map<String, Object> error = (Map<String, Object>) body(channel).get("error");
        assertEquals("timeout_exception", error.get("type"));
        assertEquals(504, body(channel).get("status"));
    }

    private FakeRestChannel dispatch(RestRequest.Method method, String path, Map<String, String> params, String content) {
        FakeRestRequest.Builder builder = new FakeRestRequest.Builder(xContentRegistry()).withMethod(method)
            .withPath(path)
            .withParams(new HashMap<>(params));
        if (content != null) {
            builder.withContent(new BytesArray(content), MediaTypeRegistry.JSON);
        }
        RestRequest request = builder.build();
        FakeRestChannel channel = new FakeRestChannel(request, true, 1);
        // each request runs in a fresh thread context, as on a node
        try (ThreadContext.StoredContext ignored = verifyingClient.threadPool().getThreadContext().stashContext()) {
            controller().dispatchRequest(request, channel, new ThreadContext(Settings.EMPTY));
        }
        return channel;
    }

    private static Map<String, Object> body(FakeRestChannel channel) {
        return XContentHelper.convertToMap(channel.capturedResponse().content(), false, MediaTypeRegistry.JSON).v2();
    }
}
