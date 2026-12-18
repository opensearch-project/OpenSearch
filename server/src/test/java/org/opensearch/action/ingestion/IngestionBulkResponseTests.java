/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.action.ingestion;

import org.opensearch.OpenSearchTimeoutException;
import org.opensearch.action.DocWriteRequest.OpType;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.List;
import java.util.Map;

public class IngestionBulkResponseTests extends OpenSearchTestCase {

    public void testItemXContent() throws Exception {
        assertEquals(
            Map.of(
                "index",
                Map.of(
                    "_index",
                    "orders",
                    "_id",
                    "1",
                    "_version",
                    7,
                    "result",
                    "accepted",
                    "status",
                    202,
                    "_ingestion",
                    Map.of("partition", 0, "offset", "41")
                )
            ),
            toMap(IngestionBulkItemResponse.accepted(OpType.INDEX, "orders", "1", 7L, 0, "41"))
        );
        assertEquals(
            Map.of(
                "delete",
                Map.of(
                    "_index",
                    "orders",
                    "_id",
                    "3",
                    "result",
                    "accepted",
                    "status",
                    202,
                    "_ingestion",
                    Map.of("partition", 1, "offset", "17")
                )
            ),
            toMap(IngestionBulkItemResponse.accepted(OpType.DELETE, "orders", "3", null, 1, "17"))
        );
        assertEquals(
            Map.of("index", Map.of("_index", "orders", "_id", "4", "result", "noop", "status", 200)),
            toMap(IngestionBulkItemResponse.noop(OpType.INDEX, "orders", "4"))
        );

        Map<String, Object> failed = toMap(
            IngestionBulkItemResponse.failed(
                OpType.CREATE,
                "orders",
                "5",
                new IllegalArgumentException("the ingestion write API supports only index and delete operations, got [create]")
            )
        );
        @SuppressWarnings("unchecked")
        Map<String, Object> create = (Map<String, Object>) failed.get("create");
        assertEquals(400, create.get("status"));
        assertEquals("5", create.get("_id"));
        assertFalse(create.containsKey("result"));
        assertFalse(create.containsKey("_ingestion"));
        @SuppressWarnings("unchecked")
        Map<String, Object> error = (Map<String, Object>) create.get("error");
        assertEquals("illegal_argument_exception", error.get("type"));
        assertEquals("the ingestion write API supports only index and delete operations, got [create]", error.get("reason"));
    }

    public void testTimeoutStatus() {
        IngestionBulkItemResponse item = IngestionBulkItemResponse.failed(
            OpType.INDEX,
            "orders",
            "6",
            new OpenSearchTimeoutException("write to partition [0] did not complete within [10s]; it may still be written")
        );
        assertEquals(RestStatus.GATEWAY_TIMEOUT, item.status());
    }

    public void testSingleDocumentXContent() throws Exception {
        XContentBuilder builder = JsonXContent.contentBuilder().startObject();
        IngestionBulkItemResponse.accepted(OpType.INDEX, "orders", "1", null, 0, "43").innerToXContent(builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();
        assertEquals(
            Map.of("_index", "orders", "_id", "1", "result", "accepted", "_ingestion", Map.of("partition", 0, "offset", "43")),
            XContentHelper.convertToMap(BytesReference.bytes(builder), false, MediaTypeRegistry.JSON).v2()
        );
    }

    public void testResponseXContentAndErrors() throws Exception {
        IngestionBulkResponse ok = new IngestionBulkResponse(
            List.of(IngestionBulkItemResponse.accepted(OpType.INDEX, "orders", "1", null, 0, "41")),
            8
        );
        Map<String, Object> map = toMap(ok);
        assertEquals(8, map.get("took"));
        assertEquals(false, map.get("errors"));
        assertEquals(1, ((List<?>) map.get("items")).size());

        IngestionBulkResponse withFailure = new IngestionBulkResponse(
            List.of(
                IngestionBulkItemResponse.accepted(OpType.INDEX, "orders", "1", null, 0, "41"),
                IngestionBulkItemResponse.failed(OpType.INDEX, "orders", "2", new IllegalArgumentException("boom"))
            ),
            5
        );
        assertTrue(withFailure.hasFailures());
        assertEquals(true, toMap(withFailure).get("errors"));
    }

    public void testSerialization() throws Exception {
        IngestionBulkResponse response = new IngestionBulkResponse(
            List.of(
                IngestionBulkItemResponse.accepted(OpType.INDEX, "orders", "1", 7L, 0, "41"),
                IngestionBulkItemResponse.accepted(OpType.DELETE, "orders", "3", null, 1, "17"),
                IngestionBulkItemResponse.noop(OpType.INDEX, "orders", "4"),
                IngestionBulkItemResponse.failed(OpType.UPDATE, "orders", "5", new IllegalArgumentException("not supported"))
            ),
            12
        );
        IngestionBulkResponse copy;
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            response.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                copy = new IngestionBulkResponse(in);
            }
        }
        assertEquals(12, copy.getTookInMillis());
        assertEquals(toMap(response), toMap(copy));
        IngestionBulkItemResponse failed = copy.getItems().get(3);
        assertTrue(failed.isFailed());
        assertEquals(RestStatus.BAD_REQUEST, failed.status());
    }

    private static Map<String, Object> toMap(ToXContent value) throws Exception {
        XContentBuilder builder = JsonXContent.contentBuilder();
        value.toXContent(builder, ToXContent.EMPTY_PARAMS);
        return XContentHelper.convertToMap(BytesReference.bytes(builder), false, MediaTypeRegistry.JSON).v2();
    }
}
