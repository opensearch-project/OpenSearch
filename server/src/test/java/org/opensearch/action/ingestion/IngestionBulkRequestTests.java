/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.action.ingestion;

import org.opensearch.action.ActionRequestValidationException;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.index.VersionType;
import org.opensearch.test.OpenSearchTestCase;

import java.util.List;
import java.util.Map;

public class IngestionBulkRequestTests extends OpenSearchTestCase {

    public void testSerialization() throws Exception {
        IngestionBulkRequest request = new IngestionBulkRequest("orders").timeout(TimeValue.timeValueSeconds(10))
            .add(
                new IndexRequest("orders").id("1")
                    .routing("r")
                    .version(7)
                    .versionType(VersionType.EXTERNAL)
                    .setPipeline("p")
                    .source(Map.of("item", "book"), XContentType.JSON)
            )
            .add(new DeleteRequest("orders", "2"))
            .add(new UpdateRequest("orders", "3").doc(Map.of("item", "pen"), XContentType.JSON));

        IngestionBulkRequest copy;
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            request.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                copy = new IngestionBulkRequest(in);
            }
        }

        assertEquals("orders", copy.index());
        assertEquals(TimeValue.timeValueSeconds(10), copy.timeout());
        assertEquals(3, copy.numberOfActions());
        IndexRequest index = (IndexRequest) copy.requests().get(0);
        assertEquals("1", index.id());
        assertEquals("r", index.routing());
        assertEquals(7, index.version());
        assertEquals(VersionType.EXTERNAL, index.versionType());
        assertEquals("p", index.getPipeline());
        assertEquals(Map.of("item", "book"), index.sourceAsMap());
        assertEquals("2", copy.requests().get(1).id());
        assertTrue(copy.requests().get(2) instanceof UpdateRequest);
    }

    public void testDefaults() {
        IngestionBulkRequest request = new IngestionBulkRequest("orders");
        assertEquals(IngestionBulkRequest.DEFAULT_TIMEOUT, request.timeout());
        assertArrayEquals(new String[] { "orders" }, request.indices());
    }

    public void testValidateRequiresAPositiveTimeout() {
        for (TimeValue timeout : List.of(TimeValue.ZERO, TimeValue.MINUS_ONE)) {
            IngestionBulkRequest request = new IngestionBulkRequest("orders").timeout(timeout)
                .add(new IndexRequest("orders").id("1").source(Map.of(), XContentType.JSON));
            ActionRequestValidationException e = request.validate();
            assertNotNull(e);
            assertEquals(List.of("timeout must be positive, got [" + timeout + "]"), e.validationErrors());
        }
    }

    public void testValidateRequiresAnIndexAndItems() {
        ActionRequestValidationException e = new IngestionBulkRequest((String) null).validate();
        assertNotNull(e);
        assertEquals(List.of("index is missing", "no requests added"), e.validationErrors());
    }

    public void testValidateChecksItemsLikeBulk() {
        IngestionBulkRequest request = new IngestionBulkRequest("orders").add(new DeleteRequest("orders"))
            .add(new IndexRequest("orders").version(3).versionType(VersionType.EXTERNAL).source(Map.of(), XContentType.JSON));
        ActionRequestValidationException e = request.validate();
        assertNotNull(e);
        assertTrue(e.getMessage(), e.getMessage().contains("id is missing"));
        assertTrue(e.getMessage(), e.getMessage().contains("an id must be provided if version type or value are set"));
    }

    public void testAnIndexOperationWithoutAnIdIsValid() {
        IngestionBulkRequest request = new IngestionBulkRequest("orders").add(
            new IndexRequest("orders").source(Map.of("msg", "user logged in"), XContentType.JSON)
        );
        assertNull(request.validate());
    }
}
