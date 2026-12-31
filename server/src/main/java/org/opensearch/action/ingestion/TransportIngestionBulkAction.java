/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.action.ingestion;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.opensearch.ExceptionsHelper;
import org.opensearch.OpenSearchTimeoutException;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionRequestValidationException;
import org.opensearch.action.ActionRunnable;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.DocWriteRequest.OpType;
import org.opensearch.action.RoutingMissingException;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.ingest.IngestActionForwarder;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.ContextPreservingActionListener;
import org.opensearch.action.support.HandledTransportAction;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.block.ClusterBlockException;
import org.opensearch.cluster.block.ClusterBlockLevel;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.routing.OperationRouting;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.inject.Inject;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.AbstractRunnable;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.index.Index;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.IndexingPressureService;
import org.opensearch.index.IngestionShardPointer;
import org.opensearch.index.IngestionWriter;
import org.opensearch.index.VersionType;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.indices.pollingingest.IngestionWriterService;
import org.opensearch.indices.pollingingest.XContentIngestionPayloadDecoder;
import org.opensearch.indices.pollingingest.mappers.IngestionMessageMapper;
import org.opensearch.ingest.IngestService;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * Writes the index and delete operations of an {@link IngestionBulkRequest} to the stream of a write-enabled
 * pull-based index. Each operation goes to the partition its shard reads, in the message format the index's default
 * mapper reads. Ingest pipelines run as for {@code _bulk}: on this node if it has the ingest role, otherwise the request
 * is forwarded to an ingest node. The index's final pipeline is not run here: the shard runs it when it reads the
 * message.
 */
public class TransportIngestionBulkAction extends HandledTransportAction<IngestionBulkRequest, IngestionBulkResponse> {

    private static final Logger logger = LogManager.getLogger(TransportIngestionBulkAction.class);

    private final ThreadPool threadPool;
    private final ClusterService clusterService;
    private final IndexNameExpressionResolver indexNameExpressionResolver;
    private final IngestService ingestService;
    private final IngestionWriterService ingestionWriterService;
    private final IndexingPressureService indexingPressureService;
    private final IngestActionForwarder ingestForwarder;

    @Inject
    public TransportIngestionBulkAction(
        ThreadPool threadPool,
        TransportService transportService,
        ClusterService clusterService,
        ActionFilters actionFilters,
        IndexNameExpressionResolver indexNameExpressionResolver,
        IngestService ingestService,
        IngestionWriterService ingestionWriterService,
        IndexingPressureService indexingPressureService
    ) {
        super(IngestionBulkAction.NAME, transportService, actionFilters, IngestionBulkRequest::new, ThreadPool.Names.SAME);
        this.threadPool = threadPool;
        this.clusterService = clusterService;
        this.indexNameExpressionResolver = indexNameExpressionResolver;
        this.ingestService = ingestService;
        this.ingestionWriterService = ingestionWriterService;
        this.indexingPressureService = indexingPressureService;
        this.ingestForwarder = new IngestActionForwarder(transportService);
        clusterService.addStateApplier(ingestForwarder);
    }

    @Override
    protected void doExecute(Task task, IngestionBulkRequest request, ActionListener<IngestionBulkResponse> listener) {
        final Releasable releasable = indexingPressureService.markCoordinatingOperationStarted(() -> ramBytesUsed(request), false);
        final ActionListener<IngestionBulkResponse> releasingListener = ActionListener.runBefore(listener, releasable::close);
        // sending can wait for the stream, so this runs on this API's own thread pool, apart from other indexing; a full
        // queue rejects the request (429), as for _bulk
        threadPool.executor(ThreadPool.Names.INGESTION_WRITE)
            .execute(ActionRunnable.wrap(releasingListener, l -> doInternalExecute(request, l)));
    }

    private void doInternalExecute(IngestionBulkRequest request, ActionListener<IngestionBulkResponse> listener) {
        final long startNanos = System.nanoTime();
        final ClusterState state = clusterService.state();
        final Index index = indexNameExpressionResolver.concreteWriteIndex(state, request);
        // as for _bulk: messages written under a write block would not be indexed until it is lifted
        ClusterBlockException blocked = state.blocks().globalBlockedException(ClusterBlockLevel.WRITE);
        if (blocked == null) {
            blocked = state.blocks().indexBlockedException(ClusterBlockLevel.WRITE, index.getName());
        }
        if (blocked != null) {
            throw blocked;
        }
        final IndexMetadata indexMetadata = state.metadata().getIndexSafe(index);
        // checked here, but the writer is only created where the messages are written, which is another node when the
        // request is forwarded to an ingest node
        ingestionWriterService.checkWritable(indexMetadata);
        IngestionMessageMapper.MapperType mapperType = indexMetadata.getIngestionSource().getMapperType();
        if (mapperType != IngestionMessageMapper.MapperType.DEFAULT) {
            throw new IllegalArgumentException(
                "the ingestion write API requires [index.ingestion_source.mapper_type] [default], but index ["
                    + index.getName()
                    + "] uses ["
                    + mapperType.getName()
                    + "]"
            );
        }
        // the messages are JSON, which only the xcontent decoder reads
        String decoderType = indexMetadata.getIngestionSource().getDecoderType();
        if (XContentIngestionPayloadDecoder.NAME.equals(decoderType) == false) {
            throw new IllegalArgumentException(
                "the ingestion write API requires ["
                    + IndexMetadata.SETTING_INGESTION_SOURCE_DECODER_TYPE
                    + "] ["
                    + XContentIngestionPayloadDecoder.NAME
                    + "], but index ["
                    + index.getName()
                    + "] uses ["
                    + decoderType
                    + "]"
            );
        }

        final List<DocWriteRequest<?>> items = request.requests();
        final AtomicReferenceArray<IngestionBulkItemResponse> responses = new AtomicReferenceArray<>(items.size());
        final List<Integer> pending = new ArrayList<>();
        boolean hasPipelines = false;
        for (int slot = 0; slot < items.size(); slot++) {
            DocWriteRequest<?> item = items.get(slot);
            Exception rejection = checkItem(item, request.index(), index.getName());
            if (rejection != null) {
                responses.set(slot, IngestionBulkItemResponse.failed(item.opType(), index.getName(), item.id(), rejection));
                continue;
            }
            if (item instanceof IndexRequest indexRequest) {
                ingestService.resolvePipelines(item, indexRequest, state.metadata());
                // the shard runs the final pipeline when it reads the message; system pipelines, which run after the final
                // pipeline when indexing, are not run for pull-based indices for now
                indexRequest.setFinalPipeline(IngestService.NOOP_PIPELINE_NAME);
                indexRequest.setSystemIngestPipeline(IngestService.NOOP_PIPELINE_NAME);
                hasPipelines |= IngestService.NOOP_PIPELINE_NAME.equals(indexRequest.getPipeline()) == false;
            }
            pending.add(slot);
        }

        if (hasPipelines == false) {
            write(request, index, indexMetadata, responses, pending, startNanos, listener);
        } else if (clusterService.localNode().isIngestNode()) {
            runPipelines(request, index, indexMetadata, responses, pending, startNanos, listener);
        } else {
            // as _bulk does: the ingest node runs the pipelines and writes the messages
            ingestForwarder.forwardIngestRequest(IngestionBulkAction.INSTANCE, request, listener);
        }
    }

    private static Exception checkItem(DocWriteRequest<?> item, String requestIndex, String concreteIndex) {
        if (item.opType() != OpType.INDEX && item.opType() != OpType.DELETE) {
            return new IllegalArgumentException(
                "the ingestion write API supports only index and delete operations, got [" + item.opType().getLowercase() + "]"
            );
        }
        if (item.index() != null && item.index().equals(requestIndex) == false && item.index().equals(concreteIndex) == false) {
            return new IllegalArgumentException(
                "the ingestion write API writes only to index [" + requestIndex + "], got an operation for [" + item.index() + "]"
            );
        }
        if (item.ifSeqNo() != SequenceNumbers.UNASSIGNED_SEQ_NO || item.ifPrimaryTerm() != SequenceNumbers.UNASSIGNED_PRIMARY_TERM) {
            return new IllegalArgumentException("the ingestion write API does not support conditional writes (if_seq_no, if_primary_term)");
        }
        if (item.versionType() != VersionType.INTERNAL && item.versionType() != VersionType.EXTERNAL) {
            return new IllegalArgumentException(
                "the ingestion write API supports only version_type [external], got ["
                    + item.versionType().toString().toLowerCase(Locale.ROOT)
                    + "]"
            );
        }
        return null;
    }

    private void runPipelines(
        IngestionBulkRequest request,
        Index index,
        IndexMetadata indexMetadata,
        AtomicReferenceArray<IngestionBulkItemResponse> responses,
        List<Integer> pending,
        long startNanos,
        ActionListener<IngestionBulkResponse> listener
    ) {
        final List<DocWriteRequest<?>> items = request.requests();
        final List<DocWriteRequest<?>> toProcess = new ArrayList<>(pending.size());
        pending.forEach(slot -> toProcess.add(items.get(slot)));
        ingestService.executeBulkRequest(toProcess.size(), toProcess, (i, e) -> {
            DocWriteRequest<?> item = toProcess.get(i);
            responses.set(pending.get(i), IngestionBulkItemResponse.failed(item.opType(), index.getName(), item.id(), e));
        }, (thread, e) -> {
            if (e != null) {
                listener.onFailure(e);
                return;
            }
            List<Integer> remaining = new ArrayList<>(pending.size());
            for (Integer slot : pending) {
                DocWriteRequest<?> item = items.get(slot);
                if (responses.get(slot) != null) {
                    continue; // failed or dropped by a pipeline
                }
                if (item.index() != null
                    && item.index().equals(request.index()) == false
                    && item.index().equals(index.getName()) == false) {
                    responses.set(
                        slot,
                        IngestionBulkItemResponse.failed(
                            item.opType(),
                            index.getName(),
                            item.id(),
                            new IllegalArgumentException(
                                "a pipeline changed the index from ["
                                    + request.index()
                                    + "] to ["
                                    + item.index()
                                    + "], which the ingestion write API does not support"
                            )
                        )
                    );
                    continue;
                }
                // pipelines can set write options such as _if_seq_no or _version_type, which the message cannot carry
                Exception rejection = checkItem(item, request.index(), index.getName());
                if (rejection == null) {
                    ActionRequestValidationException invalid = ((ActionRequest) item).validate();
                    rejection = invalid == null ? null : new IllegalArgumentException(invalid.getMessage());
                }
                if (rejection != null) {
                    responses.set(slot, IngestionBulkItemResponse.failed(item.opType(), index.getName(), item.id(), rejection));
                    continue;
                }
                remaining.add(slot);
            }
            write(request, index, indexMetadata, responses, remaining, startNanos, listener);
        }, i -> {
            DocWriteRequest<?> item = toProcess.get(i);
            responses.set(pending.get(i), IngestionBulkItemResponse.noop(item.opType(), index.getName(), item.id()));
        }, ThreadPool.Names.INGESTION_WRITE);
    }

    private void write(
        IngestionBulkRequest request,
        Index index,
        IndexMetadata indexMetadata,
        AtomicReferenceArray<IngestionBulkItemResponse> responses,
        List<Integer> slots,
        long startNanos,
        ActionListener<IngestionBulkResponse> listener
    ) {
        final List<DocWriteRequest<?>> items = request.requests();
        final Metadata metadata = clusterService.state().metadata();
        final AtomicInteger outstanding = new AtomicInteger(slots.size());
        final AtomicBoolean responded = new AtomicBoolean();
        // a writer's client may answer on its own thread and the timeout fires on a generic one: every path answers in the
        // request's context, so its response headers are kept
        final ActionListener<IngestionBulkResponse> listenerInContext = ContextPreservingActionListener.wrapPreservingContext(
            listener,
            threadPool.getThreadContext()
        );
        final Runnable respond = () -> {
            if (responded.compareAndSet(false, true)) {
                final IngestionBulkResponse response;
                try {
                    List<IngestionBulkItemResponse> result = new ArrayList<>(items.size());
                    for (int slot = 0; slot < items.size(); slot++) {
                        result.add(responses.get(slot));
                    }
                    response = new IngestionBulkResponse(result, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
                } catch (Exception e) {
                    listenerInContext.onFailure(e);
                    return;
                }
                listenerInContext.onResponse(response);
            }
        };
        if (slots.isEmpty()) {
            respond.run();
            return;
        }

        // started before the writer is ready, so the timeout also covers waiting for the writer to be created
        final TimeValue timeout = request.timeout();
        final AtomicReference<Runnable> stopWaiting = new AtomicReference<>(() -> {});
        final Scheduler.ScheduledCancellable timer = threadPool.schedule(() -> {
            // a request still waiting for the writer stops holding on to its documents
            stopWaiting.get().run();
            for (Integer slot : slots) {
                if (responses.get(slot) != null) {
                    continue;
                }
                DocWriteRequest<?> item = items.get(slot);
                // an operation the loop has not reached yet may have no id, and so no partition
                String target = item.id() == null ? "the stream" : "partition [" + partition(indexMetadata, item) + "]";
                Exception e = new OpenSearchTimeoutException(
                    "write to " + target + " did not complete within [" + timeout + "]; it may still be written"
                );
                responses.compareAndSet(slot, null, IngestionBulkItemResponse.failed(item.opType(), index.getName(), item.id(), e));
            }
            respond.run();
        }, timeout, ThreadPool.Names.GENERIC);

        final Thread caller = Thread.currentThread();
        // requests waiting for the same writer are answered on the thread that created it: each continues in its own context
        final ActionListener<IngestionWriter> writerListener = ContextPreservingActionListener.wrapPreservingContext(
            ActionListener.wrap(writer -> {
                if (responded.get()) {
                    return; // timed out while the writer was being created
                }
                if (Thread.currentThread() == caller) {
                    sendOrFail(writer, index, indexMetadata, metadata, items, slots, responses, outstanding, responded, timer, respond);
                    return;
                }
                // the writer was created on another thread; send from this API's thread pool
                threadPool.executor(ThreadPool.Names.INGESTION_WRITE).execute(new AbstractRunnable() {
                    @Override
                    protected void doRun() {
                        sendOrFail(writer, index, indexMetadata, metadata, items, slots, responses, outstanding, responded, timer, respond);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        // not sent, such as when this API's thread pool is full (429)
                        failUnanswered(e, index, items, slots, responses, outstanding, timer, respond);
                    }
                });
            }, e -> {
                if (responded.compareAndSet(false, true)) {
                    timer.cancel();
                    listener.onFailure(e);
                }
            }),
            threadPool.getThreadContext()
        );
        stopWaiting.set(ingestionWriterService.getWriter(indexMetadata, writerListener));
        if (responded.get()) {
            stopWaiting.get().run(); // timed out before the handle was set
        }
    }

    // a writer that throws fails the items not answered yet; those already written keep their response
    private void sendOrFail(
        IngestionWriter writer,
        Index index,
        IndexMetadata indexMetadata,
        Metadata metadata,
        List<DocWriteRequest<?>> items,
        List<Integer> slots,
        AtomicReferenceArray<IngestionBulkItemResponse> responses,
        AtomicInteger outstanding,
        AtomicBoolean responded,
        Scheduler.ScheduledCancellable timer,
        Runnable respond
    ) {
        try {
            send(writer, index, indexMetadata, metadata, items, slots, responses, outstanding, responded, timer, respond);
        } catch (Exception e) {
            logger.warn(new ParameterizedMessage("failed to write to the stream of index [{}]", index.getName()), e);
            failUnanswered(e, index, items, slots, responses, outstanding, timer, respond);
        }
    }

    private static void failUnanswered(
        Exception e,
        Index index,
        List<DocWriteRequest<?>> items,
        List<Integer> slots,
        AtomicReferenceArray<IngestionBulkItemResponse> responses,
        AtomicInteger outstanding,
        Scheduler.ScheduledCancellable timer,
        Runnable respond
    ) {
        for (Integer slot : slots) {
            DocWriteRequest<?> item = items.get(slot);
            complete(
                slot,
                IngestionBulkItemResponse.failed(item.opType(), index.getName(), item.id(), e),
                responses,
                outstanding,
                timer,
                respond
            );
        }
    }

    private void send(
        IngestionWriter writer,
        Index index,
        IndexMetadata indexMetadata,
        Metadata metadata,
        List<DocWriteRequest<?>> items,
        List<Integer> slots,
        AtomicReferenceArray<IngestionBulkItemResponse> responses,
        AtomicInteger outstanding,
        AtomicBoolean responded,
        Scheduler.ScheduledCancellable timer,
        Runnable respond
    ) {
        // set by the first write the stream rejects as overloaded (429), such as when its buffer is full
        final AtomicReference<Exception> overloaded = new AtomicReference<>();
        final Runnable respondFromWriter = respondFromWriter(respond);
        // writes are issued in request order, so operations on the same document reach their partition in order
        for (Integer slot : slots) {
            if (responded.get()) {
                return; // timed out: the remaining items already have their timeout response
            }
            final DocWriteRequest<?> item = items.get(slot);
            Exception rejected = overloaded.get();
            if (rejected != null) {
                // each further write would wait for the stream again, so the rest fail at once with the same error
                complete(
                    slot,
                    IngestionBulkItemResponse.failed(item.opType(), index.getName(), item.id(), rejected),
                    responses,
                    outstanding,
                    timer,
                    respond
                );
                continue;
            }
            final int partition;
            final byte[] message;
            try {
                // routing is resolved as _bulk does: an alias's index routing applies, and routing-required indices need one
                if (item instanceof IndexRequest indexRequest) {
                    indexRequest.resolveRouting(metadata);
                    // generates an id if the operation has none
                    indexRequest.process(indexMetadata.getCreationVersion(), indexMetadata.mapping(), index.getName());
                } else {
                    item.routing(metadata.resolveWriteIndexRouting(item.routing(), item.index()));
                    if (item.routing() == null && metadata.routingRequired(index.getName())) {
                        throw new RoutingMissingException(index.getName(), item.id());
                    }
                }
                partition = partition(indexMetadata, item);
                message = message(item);
            } catch (Exception e) {
                complete(
                    slot,
                    IngestionBulkItemResponse.failed(item.opType(), index.getName(), item.id(), e),
                    responses,
                    outstanding,
                    timer,
                    respond
                );
                continue;
            }
            writer.write(partition, item.id(), message, new ActionListener<>() {
                @Override
                public void onResponse(IngestionShardPointer pointer) {
                    complete(
                        slot,
                        IngestionBulkItemResponse.accepted(
                            item.opType(),
                            index.getName(),
                            item.id(),
                            version(item),
                            partition,
                            pointer.asString()
                        ),
                        responses,
                        outstanding,
                        timer,
                        respondFromWriter
                    );
                }

                @Override
                public void onFailure(Exception e) {
                    logger.debug(
                        new ParameterizedMessage("failed to write to partition [{}] of index [{}]", partition, index.getName()),
                        e
                    );
                    if (ExceptionsHelper.status(e) == RestStatus.TOO_MANY_REQUESTS) {
                        overloaded.compareAndSet(null, e);
                    }
                    complete(
                        slot,
                        IngestionBulkItemResponse.failed(item.opType(), index.getName(), item.id(), e),
                        responses,
                        outstanding,
                        timer,
                        respondFromWriter
                    );
                }
            });
        }
    }

    // a Kafka producer, for example, answers on its single I/O thread: the response is built and sent from this API's thread
    // pool, so that thread is not held; answers that arrive while this thread issues the writes are sent from here
    private Runnable respondFromWriter(Runnable respond) {
        final Thread sender = Thread.currentThread();
        return () -> {
            if (Thread.currentThread() == sender) {
                respond.run();
                return;
            }
            try {
                threadPool.executor(ThreadPool.Names.INGESTION_WRITE).execute(new AbstractRunnable() {
                    @Override
                    public boolean isForceExecution() {
                        return true; // the response must be sent even when the queue is full
                    }

                    @Override
                    protected void doRun() {
                        respond.run();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        // not run: answer from this thread rather than not at all
                        respond.run();
                    }
                });
            } catch (Exception e) {
                respond.run();
            }
        };
    }

    private static void complete(
        int slot,
        IngestionBulkItemResponse response,
        AtomicReferenceArray<IngestionBulkItemResponse> responses,
        AtomicInteger outstanding,
        Scheduler.ScheduledCancellable timer,
        Runnable respond
    ) {
        // only an item's first answer counts: one that is already answered, such as one that timed out, keeps its response
        if (responses.compareAndSet(slot, null, response) && outstanding.decrementAndGet() == 0) {
            timer.cancel();
            respond.run();
        }
    }

    private static int partition(IndexMetadata indexMetadata, DocWriteRequest<?> item) {
        return OperationRouting.generateShardId(indexMetadata, item.id(), item.routing());
    }

    private static Long version(DocWriteRequest<?> item) {
        return item.versionType() == VersionType.EXTERNAL ? item.version() : null;
    }

    /** The message in the format the default mapper reads. */
    static byte[] message(DocWriteRequest<?> item) throws IOException {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.startObject();
            builder.field("_id", item.id());
            builder.field("_op_type", item.opType().getLowercase());
            Long version = version(item);
            if (version != null) {
                // the consumer reads the version as a string
                builder.field("_version", Long.toString(version));
            }
            if (item.routing() != null) {
                builder.field("_routing", item.routing());
            }
            if (item instanceof IndexRequest indexRequest) {
                builder.field("_source", XContentHelper.convertToMap(indexRequest.source(), false, indexRequest.getContentType()).v2());
            }
            builder.endObject();
            return BytesReference.toBytes(BytesReference.bytes(builder));
        }
    }

    private static long ramBytesUsed(IngestionBulkRequest request) {
        long bytes = 0;
        for (DocWriteRequest<?> item : request.requests()) {
            bytes += item.ramBytesUsed();
        }
        return bytes;
    }
}
