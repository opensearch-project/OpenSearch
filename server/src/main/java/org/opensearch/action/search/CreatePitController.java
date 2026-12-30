/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.action.search;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.opensearch.OpenSearchException;
import org.opensearch.action.StepListener;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.metadata.ResolvedIndices;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.inject.Inject;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.AbstractRunnable;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.Strings;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.search.SearchPhaseResult;
import org.opensearch.search.SearchShardTarget;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.Transport;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.stream.Collectors;

import static org.opensearch.common.unit.TimeValue.timeValueSeconds;

/**
 * Controller for creating PIT reader context
 * Phase 1 of create PIT request : Create PIT reader contexts in the associated shards with a temporary keep alive
 * Phase 2 of create PIT : Update PIT reader context with PIT ID and keep alive from request and
 * fail user request if any of the updates in this phase are failed - we clean up PITs in case of such failures.
 * This two phase approach is used to save PIT ID as part of context which is later used for other use cases like list PIT etc.
 */
public class CreatePitController {
    private final SearchTransportService searchTransportService;
    private final ClusterService clusterService;
    private final TransportSearchAction transportSearchAction;
    private final NamedWriteableRegistry namedWriteableRegistry;
    private final ThreadPool threadPool;
    private static final Logger logger = LogManager.getLogger(CreatePitController.class);
    public static final Setting<TimeValue> PIT_INIT_KEEP_ALIVE = Setting.positiveTimeSetting(
        "point_in_time.init.keep_alive",
        timeValueSeconds(30),
        Setting.Property.NodeScope
    );

    @Inject
    public CreatePitController(
        SearchTransportService searchTransportService,
        ClusterService clusterService,
        TransportSearchAction transportSearchAction,
        NamedWriteableRegistry namedWriteableRegistry,
        ThreadPool threadPool
    ) {
        this.searchTransportService = searchTransportService;
        this.clusterService = clusterService;
        this.transportSearchAction = transportSearchAction;
        this.namedWriteableRegistry = namedWriteableRegistry;
        this.threadPool = threadPool;
    }

    /**
     * This method creates PIT reader context
     */
    public void executeCreatePit(
        CreatePitRequest request,
        Task task,
        StepListener<SearchResponse> createPitListener,
        ActionListener<CreatePitResponse> updatePitIdListener
    ) {
        SearchRequest searchRequest = request.toSearchRequest();
        SearchTask searchTask = searchRequest.createTask(
            task.getId(),
            task.getType(),
            task.getAction(),
            task.getParentTaskId(),
            Collections.emptyMap()
        );
        /*
          This is needed for cross cluster functionality to work with PITs and current ccsMinimizeRoundTrips is
          not supported for point in time
         */
        searchRequest.setCcsMinimizeRoundtrips(false);
        /*
          Phase 1 of create PIT
         */
        executeCreatePit(searchTask, searchRequest, createPitListener);

        /*
          Phase 2 of create PIT where we update pit id in pit contexts
         */
        createPitListener.whenComplete(
            searchResponse -> { executeUpdatePitId(request, searchRequest, searchResponse, updatePitIdListener); },
            updatePitIdListener::onFailure
        );
    }

    /**
     * Creates PIT reader context with temporary keep alive
     */
    void executeCreatePit(Task task, SearchRequest searchRequest, StepListener<SearchResponse> createPitListener) {
        logger.debug(
            () -> new ParameterizedMessage("Executing creation of PIT context for indices [{}]", Arrays.toString(searchRequest.indices()))
        );
        transportSearchAction.executeRequest(
            task,
            searchRequest,
            TransportCreatePitAction.CREATE_PIT_ACTION,
            true,
            new TransportSearchAction.SinglePhaseSearchAction() {
                @Override
                public void executeOnShardTarget(
                    SearchTask searchTask,
                    SearchShardTarget target,
                    Transport.Connection connection,
                    ActionListener<SearchPhaseResult> searchPhaseResultActionListener
                ) {
                    searchTransportService.createPitContext(
                        connection,
                        new TransportCreatePitAction.CreateReaderContextRequest(
                            target.getShardId(),
                            PIT_INIT_KEEP_ALIVE.get(clusterService.getSettings())
                        ),
                        searchTask,
                        ActionListener.wrap(r -> searchPhaseResultActionListener.onResponse(r), searchPhaseResultActionListener::onFailure)
                    );
                }
            },
            createPitListener
        );
    }

    /**
     * Updates PIT ID, keep alive and createdTime of PIT reader context
     */
    void executeUpdatePitId(
        CreatePitRequest request,
        SearchRequest searchRequest,
        SearchResponse searchResponse,
        ActionListener<CreatePitResponse> updatePitIdListener
    ) {
        logger.debug(
            () -> new ParameterizedMessage(
                "Updating PIT context with PIT ID [{}], creation time and keep alive",
                searchResponse.pointInTimeId()
            )
        );
        /*
          store the create time ( same create time for all PIT contexts across shards ) to be used
          for list PIT api
         */
        final long relativeStartNanos = System.nanoTime();
        final TransportSearchAction.SearchTimeProvider timeProvider = new TransportSearchAction.SearchTimeProvider(
            searchRequest.getOrCreateAbsoluteStartMillis(),
            relativeStartNanos,
            System::nanoTime
        );
        final long creationTime = timeProvider.getAbsoluteStartMillis();
        CreatePitResponse createPITResponse = new CreatePitResponse(
            searchResponse.pointInTimeId(),
            creationTime,
            searchResponse.getTotalShards(),
            searchResponse.getSuccessfulShards(),
            searchResponse.getSkippedShards(),
            searchResponse.getFailedShards(),
            searchResponse.getShardFailures()
        );
        SearchContextId contextId = SearchContextId.decode(namedWriteableRegistry, createPITResponse.getId());
        final StepListener<BiFunction<String, String, DiscoveryNode>> lookupListener = getConnectionLookupListener(contextId);
        lookupListener.whenComplete(nodeLookup -> {
            final UpdatePitIdPhase phase = new UpdatePitIdPhase(request, createPITResponse, contextId, updatePitIdListener);
            /*
              The phase serializes the PIT id once per shard. That is too much work for the transport thread that delivered
              the last reply of phase 1, so the phase runs on the search pool, or on system_read for a PIT over system indices.
             */
            final String executor = updatePhaseExecutor(contextId.shards(), clusterService.state().metadata());
            threadPool.executor(executor).execute(new AbstractRunnable() {
                @Override
                protected void doRun() {
                    phase.run(nodeLookup);
                }

                @Override
                public void onRejection(Exception e) {
                    phase.failBeforeSending(e);
                }

                @Override
                public void onFailure(Exception e) {
                    // The phase handles its own failures, so this only sees an exception from the listener it completed
                    logger.warn("Unexpected failure after the create PIT update phase completed", e);
                }
            });
        }, updatePitIdListener::onFailure);
    }

    /**
     * Returns the name of the executor for the update phase. A PIT whose local shards all belong to system indices gets
     * system_read, picked by {@link TransportSearchAction#searchExecutorName} as for a search over those indices. Any other
     * PIT gets search. That includes a PIT with no local shard, whose updates all go to remote clusters, because the
     * update phase costs as much there and system_read is a small pool.
     */
    static String updatePhaseExecutor(Map<ShardId, SearchContextIdForNode> shards, Metadata metadata) {
        final String[] localIndices = shards.entrySet()
            .stream()
            .filter(entry -> Strings.isEmpty(entry.getValue().getClusterAlias()))
            .map(entry -> entry.getKey().getIndexName())
            .distinct()
            .toArray(String[]::new);
        if (localIndices.length == 0) {
            return ThreadPool.Names.SEARCH;
        }
        return TransportSearchAction.searchExecutorName(localIndices, metadata);
    }

    private StepListener<BiFunction<String, String, DiscoveryNode>> getConnectionLookupListener(SearchContextId contextId) {
        ClusterState state = clusterService.state();
        final Set<String> clusters = contextId.shards()
            .values()
            .stream()
            .filter(ctx -> Strings.isEmpty(ctx.getClusterAlias()) == false)
            .map(SearchContextIdForNode::getClusterAlias)
            .collect(Collectors.toSet());
        return (StepListener<BiFunction<String, String, DiscoveryNode>>) SearchUtils.getConnectionLookupListener(
            searchTransportService.getRemoteClusterService(),
            state,
            clusters
        );
    }

    /**
     * Phase 2 of create PIT. Sends the PIT id to every reader context that phase 1 created. Any failed update fails the
     * whole request, so the phase stops sending once an update fails, and then frees every context. Replies are counted,
     * not kept, because replies from nodes on earlier versions echo the full PIT id, whose size grows with the shard count.
     */
    private final class UpdatePitIdPhase {
        private final CreatePitRequest request;
        private final CreatePitResponse createPitResponse;
        private final Map<ShardId, SearchContextIdForNode> shards;
        private final ActionListener<CreatePitResponse> listener;
        /*
          One count per shard context, plus one that the send loop holds until it ends, so that replies can't complete
          the phase while the loop is still sending. The loop also releases the count of every context it didn't send to.
         */
        private final AtomicInteger pendingCount;
        private final AtomicReference<Exception> failure = new AtomicReference<>();

        UpdatePitIdPhase(
            CreatePitRequest request,
            CreatePitResponse createPitResponse,
            SearchContextId contextId,
            ActionListener<CreatePitResponse> listener
        ) {
            this.request = request;
            this.createPitResponse = createPitResponse;
            this.shards = contextId.shards();
            this.listener = listener;
            this.pendingCount = new AtomicInteger(shards.size() + 1);
        }

        void run(BiFunction<String, String, DiscoveryNode> nodeLookup) {
            int sent = 0;
            try {
                for (Map.Entry<ShardId, SearchContextIdForNode> entry : shards.entrySet()) {
                    if (failure.get() != null) {
                        break;
                    }
                    final ShardId shardId = entry.getKey();
                    final SearchContextIdForNode context = entry.getValue();
                    DiscoveryNode node = nodeLookup.apply(context.getClusterAlias(), context.getNode());
                    if (node == null) {
                        node = clusterService.state().getNodes().get(context.getNode());
                    }
                    if (node == null) {
                        logger.error(
                            "Create PIT update phase failed for shard [{}] because node [{}] was not found",
                            shardId,
                            context.getNode()
                        );
                        recordFailure(
                            new OpenSearchException("Create PIT update phase failed because node [" + context.getNode() + "] was not found")
                        );
                        break;
                    }
                    final Transport.Connection connection;
                    try {
                        connection = searchTransportService.getConnection(context.getClusterAlias(), node);
                    } catch (Exception e) {
                        logger.error(
                            () -> new ParameterizedMessage(
                                "Create PIT update phase failed for shard [{}] on node [{}]",
                                shardId,
                                context.getNode()
                            ),
                            e
                        );
                        recordFailure(new OpenSearchException("Create PIT update phase failed on node [" + context.getNode() + "]", e));
                        break;
                    }
                    // notifyOnce keeps the count right if a send notifies the listener and then throws into the catch below
                    final ActionListener<UpdatePitContextResponse> shardListener = ActionListener.notifyOnce(new ActionListener<>() {
                        @Override
                        public void onResponse(UpdatePitContextResponse response) {
                            countDown(1);
                        }

                        @Override
                        public void onFailure(Exception e) {
                            logger.debug(
                                () -> new ParameterizedMessage(
                                    "Create PIT update phase failed for shard [{}] on node [{}]",
                                    shardId,
                                    context.getNode()
                                ),
                                e
                            );
                            recordFailure(e);
                            countDown(1);
                        }
                    });
                    // Counted before the send, because a send that throws releases its count through shardListener, not the finally block
                    sent++;
                    try {
                        searchTransportService.updatePitContext(
                            connection,
                            new UpdatePitContextRequest(
                                context.getSearchContextId(),
                                createPitResponse.getId(),
                                request.getKeepAlive().millis(),
                                createPitResponse.getCreationTime()
                            ),
                            shardListener
                        );
                    } catch (Exception e) {
                        shardListener.onFailure(e);
                    }
                }
            } catch (Exception e) {
                // An unexpected exception must fail the phase. Otherwise the finally block below could complete it as a success.
                recordFailure(e);
            } finally {
                countDown(1 + shards.size() - sent);
            }
        }

        /**
         * Fails the phase when its executor rejects it. Nothing was sent, so this releases every count, which fails the
         * request and frees every context.
         */
        void failBeforeSending(Exception e) {
            recordFailure(e);
            countDown(1 + shards.size());
        }

        /**
         * Keeps only the first failure, which fails the request. Later failures add nothing the caller can act on.
         */
        private void recordFailure(Exception e) {
            failure.compareAndSet(null, e);
        }

        private void countDown(int count) {
            final int remaining = pendingCount.addAndGet(-count);
            assert remaining >= 0 : "create PIT update phase counted down below zero: " + remaining;
            if (remaining == 0) {
                final Exception e = failure.get();
                if (e == null) {
                    listener.onResponse(createPitResponse);
                } else {
                    cleanupContexts(shards.values());
                    listener.onFailure(e);
                }
            }
        }
    }

    /**
     * Frees the reader contexts that phase 1 created, after the update phase failed. This sends only the context ids,
     * so the cost grows with the shard count rather than with the shard count times the size of the PIT id.
     */
    private void cleanupContexts(Collection<SearchContextIdForNode> contexts) {
        ClearScrollController.closeContexts(
            clusterService.state().getNodes(),
            searchTransportService,
            contexts,
            ActionListener.wrap(
                freed -> logger.debug("Freed [{}] of [{}] PIT contexts after the create PIT update phase failed", freed, contexts.size()),
                e -> logger.warn("Failed to free PIT contexts after the create PIT update phase failed", e)
            )
        );
    }

    ResolvedIndices resolveIndices(CreatePitRequest request) {
        return transportSearchAction.resolveIndices(request.toSearchRequest());
    }
}
