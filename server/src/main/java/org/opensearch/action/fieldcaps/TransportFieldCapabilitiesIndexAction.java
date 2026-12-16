/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/*
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.opensearch.action.fieldcaps;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.opensearch.action.ActionListenerResponseHandler;
import org.opensearch.action.ActionRunnable;
import org.opensearch.action.ActionType;
import org.opensearch.action.NoShardAvailableActionException;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.ChannelActionListener;
import org.opensearch.action.support.HandledTransportAction;
import org.opensearch.action.support.TransportIndicesResolvingAction;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.block.ClusterBlockException;
import org.opensearch.cluster.block.ClusterBlockLevel;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.ResolvedIndices;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.FailAwareWeightedRouting;
import org.opensearch.cluster.routing.GroupShardsIterator;
import org.opensearch.cluster.routing.IndexShardRoutingTable;
import org.opensearch.cluster.routing.ShardIterator;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.Nullable;
import org.opensearch.common.inject.Inject;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.logging.LoggerMessageFormat;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.IndexService;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.engine.Engine;
import org.opensearch.index.mapper.DocumentMapper;
import org.opensearch.index.mapper.MappedFieldType;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.mapper.ObjectMapper;
import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.indices.IndicesService;
import org.opensearch.search.SearchService;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.internal.AliasFilter;
import org.opensearch.search.internal.ShardSearchRequest;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportChannel;
import org.opensearch.transport.TransportRequestHandler;
import org.opensearch.transport.TransportService;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.function.Predicate;

import static org.opensearch.action.support.TransportActions.isShardNotAvailableException;
import static org.opensearch.common.regex.Regex.isSimpleMatchPattern;
import static org.opensearch.common.regex.Regex.simpleMatch;

/**
 * Transport action for field capabilities request in an index
 *
 * @opensearch.internal
 */
public class TransportFieldCapabilitiesIndexAction extends HandledTransportAction<
    FieldCapabilitiesIndexRequest,
    FieldCapabilitiesIndexResponse> implements TransportIndicesResolvingAction<FieldCapabilitiesIndexRequest> {

    private static final Logger logger = LogManager.getLogger(TransportFieldCapabilitiesIndexAction.class);

    private static final String ACTION_NAME = FieldCapabilitiesAction.NAME + "[index]";
    private static final String ACTION_SHARD_NAME = ACTION_NAME + "[s]";
    public static final ActionType<FieldCapabilitiesIndexResponse> TYPE = new ActionType<>(
        ACTION_NAME,
        FieldCapabilitiesIndexResponse::new
    );

    private final ClusterService clusterService;
    private final TransportService transportService;
    private final SearchService searchService;
    private final IndicesService indicesService;
    private final Executor executor;

    @Inject
    public TransportFieldCapabilitiesIndexAction(
        ClusterService clusterService,
        TransportService transportService,
        IndicesService indicesService,
        SearchService searchService,
        ThreadPool threadPool,
        ActionFilters actionFilters,
        IndexNameExpressionResolver indexNameExpressionResolver
    ) {
        super(ACTION_NAME, transportService, actionFilters, FieldCapabilitiesIndexRequest::new);
        this.clusterService = clusterService;
        this.transportService = transportService;
        this.searchService = searchService;
        this.indicesService = indicesService;
        this.executor = threadPool.executor(ThreadPool.Names.MANAGEMENT);
        transportService.registerRequestHandler(
            ACTION_SHARD_NAME,
            ThreadPool.Names.SAME,
            FieldCapabilitiesIndexRequest::new,
            new ShardTransportHandler()
        );
    }

    @Override
    protected void doExecute(Task task, FieldCapabilitiesIndexRequest request, ActionListener<FieldCapabilitiesIndexResponse> listener) {
        ClusterState state = clusterService.state();
        if (logger.isTraceEnabled()) {
            logger.trace("executing [{}] based on cluster state version [{}]", request, state.version());
        }
        ClusterBlockException blockException = checkGlobalBlock(state);
        if (blockException == null) {
            blockException = checkRequestBlock(state, request.index());
        }
        if (blockException != null) {
            throw blockException;
        }
        if (request.includeDynamicProperties()) {
            new DynamicPropertiesShardsAction(request, listener, state).start();
        } else {
            new AsyncShardsAction(request, listener, state).start();
        }
    }

    private FieldCapabilitiesIndexResponse shardOperation(final FieldCapabilitiesIndexRequest request) throws IOException {
        if (canMatchShard(request) == false) {
            return new FieldCapabilitiesIndexResponse(request.index(), Collections.emptyMap(), false);
        }
        return new FieldCapabilitiesIndexResponse(request.index(), fieldCapabilities(request, Collections.emptySet()), true);
    }

    private FieldCapabilitiesIndexResponse dynamicPropertiesShardOperation(FieldCapabilitiesIndexRequest request) throws IOException {
        boolean canMatch = canMatchShard(request);
        return new FieldCapabilitiesIndexResponse(request.index(), fieldCapabilities(request, dynamicPropertyNames(request)), canMatch);
    }

    private Set<String> dynamicPropertyNames(FieldCapabilitiesIndexRequest request) throws IOException {
        IndexService indexService = indicesService.indexServiceSafe(request.shardId().getIndex());
        DocumentMapper documentMapper = indexService.mapperService().documentMapper();
        if (documentMapper == null || documentMapper.root().dynamicProperties().length == 0) {
            return Collections.emptySet();
        }
        String[] patterns = Arrays.stream(request.fields()).filter(pattern -> isSimpleMatchPattern(pattern)).toArray(String[]::new);
        if (patterns.length == 0) {
            return Collections.emptySet();
        }
        Predicate<String> fieldPredicate = indicesService.getFieldFilter().apply(request.index());
        Set<String> names = new HashSet<>();
        try (Engine.Searcher searcher = indexService.getShard(request.shardId().id()).acquireSearcher("field_caps")) {
            for (FieldInfo fieldInfo : FieldInfos.getMergedFieldInfos(searcher.getIndexReader())) {
                String name = fieldInfo.name;
                if (indicesService.isMetadataField(name) == false
                    && simpleMatch(patterns, name)
                    && fieldPredicate.test(name)
                    && documentMapper.root().findDynamicProperty(name) != null) {
                    names.add(name);
                }
            }
        }
        return names;
    }

    private Map<String, IndexFieldCapabilities> fieldCapabilities(FieldCapabilitiesIndexRequest request, Set<String> additionalFields) {
        ShardId shardId = request.shardId();
        IndexService indexService = indicesService.indexServiceSafe(shardId.getIndex());
        MapperService mapperService = indexService.mapperService();
        IndexSettings indexSettings = indexService.getIndexSettings();
        Set<String> fieldNames = new HashSet<>(additionalFields);
        for (String field : request.fields()) {
            fieldNames.addAll(mapperService.simpleMatchToFullName(field));
        }
        Predicate<String> fieldPredicate = indicesService.getFieldFilter().apply(shardId.getIndexName());
        Map<String, IndexFieldCapabilities> responseMap = new HashMap<>();
        for (String field : fieldNames) {
            MappedFieldType ft = mapperService.fieldType(field);
            if (ft != null) {
                if (indicesService.isMetadataField(field) || fieldPredicate.test(ft.name())) {
                    // On a pluggable data format index, doc-values-backed fields can be searched, so
                    // report searchability accordingly; otherwise use the plain indexed flag.
                    boolean searchable;
                    if (indexSettings.isPluggableDataFormatEnabled()) {
                        searchable = ft.isSearchableViaDocValues(indexSettings);
                    } else {
                        searchable = ft.isSearchable();
                    }
                    IndexFieldCapabilities fieldCap = new IndexFieldCapabilities(
                        field,
                        ft.familyTypeName(),
                        searchable,
                        ft.isAggregatable(),
                        ft.meta()
                    );
                    responseMap.put(field, fieldCap);
                } else {
                    continue;
                }
                // add nested and object fields
                int dotIndex = ft.name().lastIndexOf('.');
                while (dotIndex > -1) {
                    String parentField = ft.name().substring(0, dotIndex);
                    if (responseMap.containsKey(parentField)) {
                        // we added this path on another field already
                        break;
                    }
                    // checks if the parent field contains sub-fields
                    if (mapperService.fieldType(parentField) == null) {
                        // no field type, it must be an object field
                        ObjectMapper mapper = mapperService.getObjectMapper(parentField);
                        if (mapper == null) {
                            // parentField is part of a literal dotted field name under a disable_objects=true parent
                            // No ObjectMapper exists for this intermediate path so skip it and continue up the chain
                            dotIndex = parentField.lastIndexOf('.');
                            continue;
                        }
                        String type = mapper.nested().isNested() ? "nested" : "object";
                        IndexFieldCapabilities fieldCap = new IndexFieldCapabilities(
                            parentField,
                            type,
                            false,
                            false,
                            Collections.emptyMap()
                        );
                        responseMap.put(parentField, fieldCap);
                    }
                    dotIndex = parentField.lastIndexOf('.');
                }
            }
        }
        return responseMap;
    }

    private boolean canMatchShard(FieldCapabilitiesIndexRequest req) throws IOException {
        if (req.indexFilter() == null || req.indexFilter() instanceof MatchAllQueryBuilder) {
            return true;
        }
        assert req.nowInMillis() != 0L;
        ShardSearchRequest searchRequest = new ShardSearchRequest(req.shardId(), req.nowInMillis(), AliasFilter.EMPTY);
        searchRequest.source(new SearchSourceBuilder().query(req.indexFilter()));
        return searchService.canMatch(searchRequest).canMatch();
    }

    private ClusterBlockException checkGlobalBlock(ClusterState state) {
        return state.blocks().globalBlockedException(ClusterBlockLevel.READ);
    }

    private ClusterBlockException checkRequestBlock(ClusterState state, String concreteIndex) {
        return state.blocks().indexBlockedException(ClusterBlockLevel.READ, concreteIndex);
    }

    @Override
    public ResolvedIndices resolveIndices(FieldCapabilitiesIndexRequest request) {
        return ResolvedIndices.of(request.index());
    }

    /**
     * An action that executes on each shard sequentially until it finds one that can match the provided
     * {@link FieldCapabilitiesIndexRequest#indexFilter()}. In which case the shard is used
     * to create the final {@link FieldCapabilitiesIndexResponse}.
     *
     * @opensearch.internal
     */
    class AsyncShardsAction {
        private final FieldCapabilitiesIndexRequest request;
        private final DiscoveryNodes nodes;
        private final ActionListener<FieldCapabilitiesIndexResponse> listener;
        private final GroupShardsIterator<ShardIterator> shardsIt;

        private volatile int shardIndex = 0;

        private AsyncShardsAction(
            FieldCapabilitiesIndexRequest request,
            ActionListener<FieldCapabilitiesIndexResponse> listener,
            ClusterState state
        ) {
            this.request = request;
            this.listener = listener;
            nodes = state.nodes();
            shardsIt = clusterService.operationRouting().searchShards(state, new String[] { request.index() }, null, null);
        }

        public void start() {
            tryNext(null, true);
        }

        private void onFailure(ShardRouting shardRouting, Exception e) {
            if (e != null) {
                logger.trace(() -> new ParameterizedMessage("{}: failed to execute [{}]", shardRouting, request), e);
            }
            tryNext(e, false);
        }

        private ShardRouting nextRoutingOrNull(Exception failure) {
            if (shardsIt.size() == 0 || shardIndex >= shardsIt.size()) {
                return null;
            }
            ShardRouting next = FailAwareWeightedRouting.getInstance()
                .findNext(shardsIt.get(shardIndex), clusterService.state(), failure, this::moveToNextShard);

            if (next != null) {
                return next;
            }
            moveToNextShard();
            return nextRoutingOrNull(failure);
        }

        private void moveToNextShard() {
            ++shardIndex;
        }

        private void tryNext(@Nullable final Exception lastFailure, boolean canMatchShard) {
            ShardRouting shardRouting = nextRoutingOrNull(lastFailure);
            if (shardRouting == null) {
                if (canMatchShard == false) {
                    listener.onResponse(new FieldCapabilitiesIndexResponse(request.index(), Collections.emptyMap(), false));
                } else {
                    if (lastFailure == null || isShardNotAvailableException(lastFailure)) {
                        listener.onFailure(
                            new NoShardAvailableActionException(
                                null,
                                LoggerMessageFormat.format("No shard available for [{}]", request),
                                lastFailure
                            )
                        );
                    } else {
                        logger.debug(() -> new ParameterizedMessage("{}: failed to execute [{}]", null, request), lastFailure);
                        listener.onFailure(lastFailure);
                    }
                }
                return;
            }
            sendShardRequest(nodes, shardRouting, request, ActionListener.wrap(response -> {
                if (response.canMatch()) {
                    listener.onResponse(response);
                } else {
                    moveToNextShard();
                    tryNext(null, false);
                }
            }, e -> onFailure(shardRouting, e)));
        }
    }

    /** Collects index-wide capabilities from one active copy of every shard, retrying copies on failure. */
    private class DynamicPropertiesShardsAction {
        private final FieldCapabilitiesIndexRequest request;
        private final ActionListener<FieldCapabilitiesIndexResponse> listener;
        private final DiscoveryNodes nodes;
        private final Iterator<IndexShardRoutingTable> shards;
        private final Map<String, IndexFieldCapabilities> fields = new HashMap<>();
        private ShardIterator copies;
        private boolean canMatch;

        private DynamicPropertiesShardsAction(
            FieldCapabilitiesIndexRequest request,
            ActionListener<FieldCapabilitiesIndexResponse> listener,
            ClusterState state
        ) {
            this.request = request;
            this.listener = listener;
            nodes = state.nodes();
            shards = state.routingTable().index(request.index()).iterator();
        }

        private void start() {
            if (shards.hasNext()) {
                copies = shards.next().primaryFirstActiveInitializingShardsIt();
                tryNextCopy(null);
            } else {
                listener.onResponse(new FieldCapabilitiesIndexResponse(request.index(), fields, canMatch));
            }
        }

        private void tryNextCopy(Exception lastFailure) {
            ShardRouting copy;
            do {
                copy = copies.nextOrNull();
            } while (copy != null && copy.active() == false);
            if (copy == null) {
                if (lastFailure != null && isShardNotAvailableException(lastFailure) == false) {
                    listener.onFailure(lastFailure);
                } else {
                    listener.onFailure(
                        new NoShardAvailableActionException(
                            copies.shardId(),
                            "Unable to collect dynamic properties for every shard of [" + request.index() + "]",
                            lastFailure
                        )
                    );
                }
                return;
            }
            sendShardRequest(nodes, copy, request, ActionListener.wrap(response -> {
                fields.putAll(response.get());
                canMatch |= response.canMatch();
                start();
            }, this::tryNextCopy));
        }
    }

    private void sendShardRequest(
        DiscoveryNodes nodes,
        ShardRouting shard,
        FieldCapabilitiesIndexRequest request,
        ActionListener<FieldCapabilitiesIndexResponse> listener
    ) {
        DiscoveryNode node = nodes.get(shard.currentNodeId());
        if (node == null) {
            listener.onFailure(new NoShardAvailableActionException(shard.shardId()));
            return;
        }
        request.shardId(shard.shardId());
        if (logger.isTraceEnabled()) {
            logger.trace("sending request [{}] on node [{}]", request, node);
        }
        transportService.sendRequest(
            node,
            ACTION_SHARD_NAME,
            request,
            new ActionListenerResponseHandler<>(listener, FieldCapabilitiesIndexResponse::new)
        );
    }

    /**
     * Shard transport handler for field capabilities index action
     *
     * @opensearch.internal
     */
    private class ShardTransportHandler implements TransportRequestHandler<FieldCapabilitiesIndexRequest> {
        @Override
        public void messageReceived(final FieldCapabilitiesIndexRequest request, final TransportChannel channel, Task task)
            throws Exception {
            if (logger.isTraceEnabled()) {
                logger.trace("executing [{}]", request);
            }
            ActionListener<FieldCapabilitiesIndexResponse> listener = new ChannelActionListener<>(channel, ACTION_SHARD_NAME, request);
            executor.execute(
                ActionRunnable.supply(
                    listener,
                    () -> request.includeDynamicProperties() ? dynamicPropertiesShardOperation(request) : shardOperation(request)
                )
            );
        }
    }
}
