/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.rest.action.document;

import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.ingestion.IngestionBulkAction;
import org.opensearch.action.ingestion.IngestionBulkItemResponse;
import org.opensearch.action.ingestion.IngestionBulkRequest;
import org.opensearch.action.ingestion.IngestionBulkResponse;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.VersionType;
import org.opensearch.rest.BaseRestHandler;
import org.opensearch.rest.BytesRestResponse;
import org.opensearch.rest.RestChannel;
import org.opensearch.rest.RestRequest;
import org.opensearch.rest.RestResponse;
import org.opensearch.rest.action.RestActions;
import org.opensearch.rest.action.RestResponseListener;
import org.opensearch.transport.client.node.NodeClient;

import java.io.IOException;
import java.util.List;

import static java.util.Arrays.asList;
import static java.util.Collections.unmodifiableList;
import static org.opensearch.rest.RestRequest.Method.DELETE;
import static org.opensearch.rest.RestRequest.Method.POST;
import static org.opensearch.rest.RestRequest.Method.PUT;

/**
 * {@code PUT /{index}/ingestion/_doc/{id}} and {@code DELETE /{index}/ingestion/_doc/{id}}: writes one index or delete
 * operation to the stream of a write-enabled pull-based index; {@code POST /{index}/ingestion/_doc} indexes a document
 * with a generated id.
 */
@ExperimentalApi
public class RestIngestionDocAction extends BaseRestHandler {

    @Override
    public List<Route> routes() {
        return unmodifiableList(
            asList(
                new Route(POST, "/{index}/ingestion/_doc"),
                new Route(PUT, "/{index}/ingestion/_doc/{id}"),
                new Route(POST, "/{index}/ingestion/_doc/{id}"),
                new Route(DELETE, "/{index}/ingestion/_doc/{id}")
            )
        );
    }

    @Override
    public String getName() {
        return "ingestion_doc_action";
    }

    @Override
    public RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) throws IOException {
        RestIngestionBulkAction.rejectRefresh(request);
        String index = request.param("index");
        DocWriteRequest<?> item;
        if (request.method() == DELETE) {
            DeleteRequest deleteRequest = new DeleteRequest(index, request.param("id"));
            deleteRequest.routing(request.param("routing"));
            deleteRequest.version(RestActions.parseVersion(request));
            deleteRequest.versionType(VersionType.fromString(request.param("version_type"), deleteRequest.versionType()));
            deleteRequest.setIfSeqNo(request.paramAsLong("if_seq_no", deleteRequest.ifSeqNo()));
            deleteRequest.setIfPrimaryTerm(request.paramAsLong("if_primary_term", deleteRequest.ifPrimaryTerm()));
            item = deleteRequest;
        } else {
            IndexRequest indexRequest = new IndexRequest(index);
            indexRequest.id(request.param("id"));
            indexRequest.routing(request.param("routing"));
            indexRequest.setPipeline(request.param("pipeline"));
            indexRequest.source(request.requiredContent(), request.getMediaType());
            indexRequest.version(RestActions.parseVersion(request));
            indexRequest.versionType(VersionType.fromString(request.param("version_type"), indexRequest.versionType()));
            indexRequest.setIfSeqNo(request.paramAsLong("if_seq_no", indexRequest.ifSeqNo()));
            indexRequest.setIfPrimaryTerm(request.paramAsLong("if_primary_term", indexRequest.ifPrimaryTerm()));
            item = indexRequest;
        }
        IngestionBulkRequest ingestionBulkRequest = new IngestionBulkRequest(index).timeout(
            request.paramAsTime("timeout", IngestionBulkRequest.DEFAULT_TIMEOUT)
        ).add(item);
        return channel -> client.execute(IngestionBulkAction.INSTANCE, ingestionBulkRequest, new RestResponseListener<>(channel) {
            @Override
            public RestResponse buildResponse(IngestionBulkResponse response) throws Exception {
                return singleItemResponse(channel, response.getItems().get(0));
            }
        });
    }

    // a failed operation is returned as a request error with the operation's status
    static RestResponse singleItemResponse(RestChannel channel, IngestionBulkItemResponse item) throws IOException {
        if (item.isFailed()) {
            return new BytesRestResponse(channel, item.getFailure());
        }
        XContentBuilder builder = channel.newBuilder();
        builder.startObject();
        item.innerToXContent(builder, channel.request());
        builder.endObject();
        return new BytesRestResponse(item.status(), builder);
    }
}
