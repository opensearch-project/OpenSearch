/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.rest.action.document;

import org.opensearch.action.bulk.BulkRequestParser;
import org.opensearch.action.ingestion.IngestionBulkAction;
import org.opensearch.action.ingestion.IngestionBulkRequest;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.rest.BaseRestHandler;
import org.opensearch.rest.RestRequest;
import org.opensearch.rest.action.RestToXContentListener;
import org.opensearch.transport.client.node.NodeClient;

import java.io.IOException;
import java.util.List;

import static java.util.Arrays.asList;
import static java.util.Collections.unmodifiableList;
import static org.opensearch.rest.RestRequest.Method.POST;
import static org.opensearch.rest.RestRequest.Method.PUT;

/**
 * {@code POST /{index}/ingestion/_bulk}: writes index and delete operations to the stream of a write-enabled
 * pull-based index. The body has the {@code _bulk} format.
 */
@ExperimentalApi
public class RestIngestionBulkAction extends BaseRestHandler {

    @Override
    public List<Route> routes() {
        return unmodifiableList(asList(new Route(POST, "/{index}/ingestion/_bulk"), new Route(PUT, "/{index}/ingestion/_bulk")));
    }

    @Override
    public String getName() {
        return "ingestion_bulk_action";
    }

    @Override
    public RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) throws IOException {
        rejectRefresh(request);
        String index = request.param("index");
        IngestionBulkRequest ingestionBulkRequest = new IngestionBulkRequest(index).timeout(
            request.paramAsTime("timeout", IngestionBulkRequest.DEFAULT_TIMEOUT)
        );
        // items of other types or for other indices are parsed and then fail individually
        new BulkRequestParser().parse(
            request.requiredContent(),
            index,
            request.param("routing"),
            null,
            request.param("pipeline"),
            null,
            true,
            request.getMediaType(),
            ingestionBulkRequest::add,
            ingestionBulkRequest::add,
            ingestionBulkRequest::add
        );
        return channel -> client.execute(IngestionBulkAction.INSTANCE, ingestionBulkRequest, new RestToXContentListener<>(channel));
    }

    @Override
    public boolean supportsContentStream() {
        return true;
    }

    static void rejectRefresh(RestRequest request) {
        if (request.hasParam("refresh")) {
            request.param("refresh");
            throw new IllegalArgumentException("refresh is not supported by the ingestion write API");
        }
    }
}
