/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.index;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.action.get.GetResponse;
import org.opensearch.action.get.MultiGetItemResponse;
import org.opensearch.action.get.MultiGetRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.common.document.DocumentField;
import org.opensearch.common.regex.Regex;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.Strings;
import org.opensearch.index.mapper.RoutingFieldMapper;
import org.opensearch.index.mapper.SourceFieldMapper;
import org.opensearch.ingest.ConfigurationUtils;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.fetch.StoredFieldsContext;
import org.opensearch.search.fetch.subphase.FetchSourceContext;
import org.opensearch.search.pipeline.AbstractProcessor;
import org.opensearch.search.pipeline.PipelineProcessingContext;
import org.opensearch.search.pipeline.Processor;
import org.opensearch.search.pipeline.SearchResponseProcessor;
import org.opensearch.transport.client.Client;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Search response processor that fills the {@code _source} of every hit from the source index.
 * <p>
 * The target index of an index ingestion is meant to be created with {@code "_source": {"excludes": ["*"]}}; it holds
 * only the indexed fields. The documents share their {@code _id} (and routing) with the source index, so the original
 * document is fetched from there with one multi-get per response. The {@code _source} filtering of the search request
 * ({@code _source}, {@code _source_includes}, {@code _source_excludes}) is applied, and a request that does not return
 * {@code _source} is left untouched.
 * <p>
 * When the processor is used as a default pipeline of a target index, set {@code target_index}: a search over the target
 * and other indices then leaves the hits of the other indices untouched. It is a concrete index name or a wildcard
 * pattern such as {@code events-*}, matched against the concrete index name of each hit, so a pattern covers rebuilt
 * targets. An alias is not resolved and matches nothing.
 */
public class SourceFromIndexResponseProcessor extends AbstractProcessor implements SearchResponseProcessor {
    private static final Logger logger = LogManager.getLogger(SourceFromIndexResponseProcessor.class);

    /**
     * Key to reference this processor type from a search pipeline.
     */
    public static final String TYPE = "source_from_index";
    static final String SOURCE_INDEX = "source_index";
    static final String IGNORE_MISSING = "ignore_missing";
    static final String TARGET_INDEX = "target_index";

    private final Client client;
    private final String sourceIndex;
    private final boolean ignoreMissing;
    // when set, only the hits of the indices matching this name or pattern are filled; null fills all hits
    private final String targetIndex;

    SourceFromIndexResponseProcessor(
        String tag,
        String description,
        boolean ignoreFailure,
        Client client,
        String sourceIndex,
        boolean ignoreMissing,
        String targetIndex
    ) {
        super(tag, description, ignoreFailure);
        this.client = client;
        this.sourceIndex = sourceIndex;
        this.ignoreMissing = ignoreMissing;
        this.targetIndex = targetIndex;
    }

    @Override
    public String getType() {
        return TYPE;
    }

    /**
     * Fetching the source needs a request to the source index, so only the asynchronous variant is supported.
     *
     * @param request the search request
     * @param response the search response
     * @return never returns
     * @throws UnsupportedOperationException always
     */
    @Override
    public SearchResponse processResponse(SearchRequest request, SearchResponse response) {
        throw new UnsupportedOperationException(TYPE + " only supports asynchronous processing");
    }

    @Override
    public void processResponseAsync(
        SearchRequest request,
        SearchResponse response,
        PipelineProcessingContext requestContext,
        ActionListener<SearchResponse> responseListener
    ) {
        SearchHit[] hits = response.getHits() == null ? null : response.getHits().getHits();
        SearchSourceBuilder searchSource = request.source();
        if (hits == null || hits.length == 0 || isSourceRequested(searchSource) == false) {
            responseListener.onResponse(response);
            return;
        }
        FetchSourceContext fetchSource = searchSource == null ? null : searchSource.fetchSource();

        List<SearchHit> toFill = new ArrayList<>(hits.length);
        for (SearchHit hit : hits) {
            if (shouldFill(hit)) {
                toFill.add(hit);
            }
        }
        if (toFill.isEmpty()) {
            responseListener.onResponse(response);
            return;
        }

        // realtime (the default) sends each get to the primary of the source shard; a replica that has not refreshed yet
        // would report a recently ingested document as missing
        MultiGetRequest multiGet = new MultiGetRequest();
        for (SearchHit hit : toFill) {
            MultiGetRequest.Item item = new MultiGetRequest.Item(sourceIndex, hit.getId());
            // the ingestion keeps the routing of the source document, which locates it in the source index
            DocumentField routing = hit.field(RoutingFieldMapper.NAME);
            if (routing != null && routing.getValue() != null) {
                item.routing(routing.getValue().toString());
            }
            if (fetchSource != null) {
                item.fetchSourceContext(fetchSource);
            }
            multiGet.add(item);
        }

        client.multiGet(multiGet, ActionListener.wrap(multiGetResponse -> {
            MultiGetItemResponse[] items = multiGetResponse.getResponses();
            if (items.length != toFill.size()) {
                throw new IllegalStateException(
                    "multi-get of [" + sourceIndex + "] returned " + items.length + " responses for " + toFill.size() + " documents"
                );
            }
            for (int i = 0; i < toFill.size(); i++) {
                SearchHit hit = toFill.get(i);
                MultiGetItemResponse item = items[i];
                if (item.isFailed()) {
                    throw new IllegalStateException(
                        "failed to fetch _source of [" + hit.getId() + "] from [" + sourceIndex + "]: " + item.getFailure().getMessage(),
                        item.getFailure().getFailure()
                    );
                }
                GetResponse get = item.getResponse();
                if (get.isExists() == false || get.getSourceInternal() == null) {
                    if (ignoreMissing == false) {
                        throw new IllegalStateException("document [" + hit.getId() + "] not found in source index [" + sourceIndex + "]");
                    }
                    logger.debug("document [{}] not found in source index [{}]", hit.getId(), sourceIndex);
                    continue;
                }
                hit.sourceRef(get.getSourceInternal());
            }
            responseListener.onResponse(response);
        }, responseListener::onFailure));
    }

    /**
     * Whether a hit gets its {@code _source} from the source index. A hit has no {@code _id} when the request disables
     * stored fields; a search over several indices can return hits of other indices, and a cross-cluster search hits of
     * remote clusters, whose {@code _id} is unrelated to the local source index.
     */
    private boolean shouldFill(SearchHit hit) {
        // the local part of a cross-cluster search reports the empty alias, only a non-empty one is a remote cluster
        if (hit.getId() == null || Strings.hasLength(hit.getClusterAlias())) {
            return false;
        }
        return targetIndex == null || Regex.simpleMatch(targetIndex, hit.getIndex());
    }

    /**
     * Whether the search returns {@code _source}, by the rules of the fetch phase: an explicit {@code _source} decides;
     * otherwise {@code stored_fields} return it only when they name it, and {@code script_fields} alone do not return it.
     * Filling it in any other case would add data the request did not ask for.
     */
    static boolean isSourceRequested(SearchSourceBuilder searchSource) {
        if (searchSource == null) {
            return true;
        }
        FetchSourceContext fetchSource = searchSource.fetchSource();
        StoredFieldsContext storedFields = searchSource.storedFields();
        if (storedFields != null) {
            if (storedFields.fetchFields() == false) {
                return false;
            }
            if (storedFields.fieldNames() != null && storedFields.fieldNames().contains(SourceFieldMapper.NAME)) {
                return true;
            }
            return fetchSource != null && fetchSource.fetchSource();
        }
        if (fetchSource != null) {
            return fetchSource.fetchSource();
        }
        return searchSource.scriptFields() == null || searchSource.scriptFields().isEmpty();
    }

    /**
     * Factory for {@link SourceFromIndexResponseProcessor}.
     */
    public static class Factory implements Processor.Factory<SearchResponseProcessor> {
        private final Client client;

        /**
         * Creates the factory.
         *
         * @param client the node client used to read the source index
         */
        public Factory(Client client) {
            this.client = client;
        }

        @Override
        public SourceFromIndexResponseProcessor create(
            Map<String, Processor.Factory<SearchResponseProcessor>> processorFactories,
            String tag,
            String description,
            boolean ignoreFailure,
            Map<String, Object> config,
            PipelineContext pipelineContext
        ) {
            String sourceIndex = ConfigurationUtils.readStringProperty(TYPE, tag, config, SOURCE_INDEX);
            // a multi-get addresses one concrete index; a pattern or a list would fail every search at run time
            if (sourceIndex.isBlank() || Regex.isSimpleMatchPattern(sourceIndex) || sourceIndex.contains(",")) {
                throw ConfigurationUtils.newConfigurationException(
                    TYPE,
                    tag,
                    SOURCE_INDEX,
                    "must be a single index name, not a pattern or a list, got [" + sourceIndex + "]"
                );
            }
            boolean ignoreMissing = ConfigurationUtils.readBooleanProperty(TYPE, tag, config, IGNORE_MISSING, true);
            String targetIndex = ConfigurationUtils.readOptionalStringProperty(TYPE, tag, config, TARGET_INDEX);
            if (targetIndex != null && targetIndex.isBlank()) {
                throw ConfigurationUtils.newConfigurationException(TYPE, tag, TARGET_INDEX, "must not be blank");
            }
            return new SourceFromIndexResponseProcessor(tag, description, ignoreFailure, client, sourceIndex, ignoreMissing, targetIndex);
        }
    }
}
