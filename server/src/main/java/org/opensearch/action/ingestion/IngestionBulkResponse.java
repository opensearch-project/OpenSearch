/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.action.ingestion;

import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.xcontent.ToXContentObject;
import org.opensearch.core.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.List;

/**
 * The outcome of an {@link IngestionBulkRequest}, one item per operation in request order.
 */
@ExperimentalApi
public class IngestionBulkResponse extends ActionResponse implements ToXContentObject {

    private final List<IngestionBulkItemResponse> items;
    private final long tookInMillis;

    public IngestionBulkResponse(List<IngestionBulkItemResponse> items, long tookInMillis) {
        this.items = List.copyOf(items);
        this.tookInMillis = tookInMillis;
    }

    public IngestionBulkResponse(StreamInput in) throws IOException {
        super(in);
        items = in.readList(IngestionBulkItemResponse::new);
        tookInMillis = in.readVLong();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeList(items);
        out.writeVLong(tookInMillis);
    }

    public List<IngestionBulkItemResponse> getItems() {
        return items;
    }

    public long getTookInMillis() {
        return tookInMillis;
    }

    public boolean hasFailures() {
        return items.stream().anyMatch(IngestionBulkItemResponse::isFailed);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field("took", tookInMillis);
        builder.field("errors", hasFailures());
        builder.startArray("items");
        for (IngestionBulkItemResponse item : items) {
            item.toXContent(builder, params);
        }
        builder.endArray();
        builder.endObject();
        return builder;
    }
}
