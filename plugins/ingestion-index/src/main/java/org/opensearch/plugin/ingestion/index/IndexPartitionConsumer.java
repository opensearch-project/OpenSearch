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
import org.opensearch.ExceptionsHelper;
import org.opensearch.OpenSearchException;
import org.opensearch.OpenSearchTimeoutException;
import org.opensearch.action.admin.indices.refresh.RefreshResponse;
import org.opensearch.action.admin.indices.stats.IndicesStatsResponse;
import org.opensearch.action.admin.indices.stats.ShardStats;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.common.Nullable;
import org.opensearch.common.document.DocumentField;
import org.opensearch.common.regex.Regex;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.core.action.support.DefaultShardOperationFailedException;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.IngestionShardConsumer;
import org.opensearch.index.IngestionShardPointer;
import org.opensearch.index.mapper.RoutingFieldMapper;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.seqno.SeqNoStats;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.transport.client.Client;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * Reads the documents of one shard of the source index in {@code _seq_no} order. Target shard {@code n} reads source
 * shard {@code n}, so the source and target index must have the same number of shards.
 * <p>
 * Only index operations are produced; the source index is append-only and deletes are not supported.
 * <p>
 * Failures that can clear by themselves (timeouts, rejections, an unavailable or relocating source primary, ...) make a
 * read return nothing without moving the position, so the poller retries: the poller pauses the shard on any exception,
 * and a paused shard needs a manual {@code _resume}. Deterministic failures are thrown.
 */
public class IndexPartitionConsumer implements IngestionShardConsumer<IndexOffset, IndexMessage> {
    private static final Logger logger = LogManager.getLogger(IndexPartitionConsumer.class);

    static final String SEQ_NO_FIELD = "_seq_no";
    // short: the probe runs while the poller holds its monitor, and the poller retries a failed initialization by itself
    static final TimeValue AVAILABILITY_PROBE_TIMEOUT = TimeValue.timeValueSeconds(2);
    static final TimeValue LATEST_POINTER_TIMEOUT = TimeValue.timeValueSeconds(30);

    private final Client client;
    private final IndexSourceConfig config;
    private final int shardId;
    private final Supplier<List<String>> allowedSourcesSupplier;
    // the UUID of the source index the consumer was created for; null if not checked
    @Nullable
    private final String expectedSourceUuid;
    // the next sequence number to read; -1 until the first read
    private volatile long nextSeqNo = -1;
    // System.nanoTime() until which reads return nothing because the source was fully consumed; 0 if not idle
    private volatile long idleUntilNanos = 0;
    // the number of documents a search asks for; halved after a timed-out search so that a slow source still progresses
    private volatile int pageSize;

    /**
     * Constructor. Performs no I/O.
     * @param client the node client
     * @param config the source config
     * @param shardId the source shard to read, equal to the target shard id
     */
    public IndexPartitionConsumer(Client client, IndexSourceConfig config, int shardId) {
        this(client, config, shardId, () -> List.of("*"));
    }

    /**
     * Constructor. Performs no I/O.
     * @param client the node client
     * @param config the source config
     * @param shardId the source shard to read, equal to the target shard id
     * @param allowedSourcesSupplier supplies the current patterns of the source indices that may be read; checked on every read
     *                               so that revoking access takes effect on shards that are already running
     */
    public IndexPartitionConsumer(Client client, IndexSourceConfig config, int shardId, Supplier<List<String>> allowedSourcesSupplier) {
        this(client, config, shardId, allowedSourcesSupplier, null);
    }

    /**
     * Constructor. Performs no I/O.
     * @param client the node client
     * @param config the source config
     * @param shardId the source shard to read, equal to the target shard id
     * @param allowedSourcesSupplier supplies the current patterns of the source indices that may be read; checked on every read
     *                               so that revoking access takes effect on shards that are already running
     * @param expectedSourceUuid the UUID of the source index; a source deleted and recreated under the same name restarts
     *                           its {@code _seq_no} values, so reading it is refused. {@code null} disables the check
     */
    public IndexPartitionConsumer(
        Client client,
        IndexSourceConfig config,
        int shardId,
        Supplier<List<String>> allowedSourcesSupplier,
        @Nullable String expectedSourceUuid
    ) {
        this.client = client;
        this.config = config;
        this.shardId = shardId;
        this.allowedSourcesSupplier = allowedSourcesSupplier;
        this.expectedSourceUuid = expectedSourceUuid;
        this.pageSize = config.getMaxBatchSize();
    }

    @Override
    public List<ReadResult<IndexOffset, IndexMessage>> readNext(
        IndexOffset pointer,
        boolean includeStart,
        long maxMessages,
        int timeoutMillis
    ) throws TimeoutException {
        long seqNo = pointer.getSeqNo();
        // saturating: a pointer at Long.MAX_VALUE must not wrap around to a negative position
        long from = includeStart || seqNo == Long.MAX_VALUE ? seqNo : seqNo + 1;
        // the position is set even if nothing is read yet, so that a following readNext(max, timeout) continues from here
        nextSeqNo = from;
        idleUntilNanos = 0;
        return read(from, maxMessages, timeoutMillis);
    }

    @Override
    public List<ReadResult<IndexOffset, IndexMessage>> readNext(long maxMessages, int timeoutMillis) throws TimeoutException {
        long from = nextSeqNo;
        if (from < 0) {
            throw new IllegalStateException(
                "no position to read shard "
                    + shardId
                    + " of source index ["
                    + config.getSourceIndex()
                    + "] from: nothing was committed yet and no pointer reset applies; set [index.ingestion_source.pointer.init.reset]"
                    + " to earliest, latest or reset_by_offset"
            );
        }
        return read(from, maxMessages, timeoutMillis);
    }

    private List<ReadResult<IndexOffset, IndexMessage>> read(long from, long maxMessages, int timeoutMillis) {
        // the allowlist is dynamic and this consumer reads with the node's identity: re-check it so that revoking access
        // stops shards that are already running; the failure pauses the shard until it is resumed
        if (Regex.simpleMatch(allowedSourcesSupplier.get(), config.getSourceIndex()) == false) {
            throw new IllegalStateException(
                "source index ["
                    + config.getSourceIndex()
                    + "] is no longer allowed; it does not match the ["
                    + IndexPlugin.ALLOWED_SOURCE_INDICES.getKey()
                    + "] cluster setting"
            );
        }
        long idleUntil = idleUntilNanos;
        if (idleUntil != 0 && System.nanoTime() - idleUntil < 0) {
            // the source was fully consumed a moment ago; do not send a stats request to every source copy on each poll
            return List.of();
        }

        TimeValue timeout = TimeValue.timeValueMillis(timeoutMillis);
        int size = (int) Math.min(maxMessages <= 0 ? pageSize : maxMessages, pageSize);
        final long bound;
        final SearchHit[] hits;
        try {
            SeqNoStats stats = primarySeqNoStats(timeout);
            if (stats == null) {
                // relocating or not yet assigned: transient, a failure here would pause the shard until a manual resume
                logger.warn("primary of shard {} of source index [{}] is not available, will retry", shardId, config.getSourceIndex());
                return List.of();
            }
            bound = stats.getGlobalCheckpoint();
            if (bound < from) {
                startIdlePeriod();
                return List.of();
            }
            idleUntilNanos = 0;
            // The refresh must start after the bound was read: it then makes every operation up to the bound visible to
            // the search below. Without it an operation with a lower _seq_no that was processed after the source's last
            // refresh could be invisible while a higher one is visible; the higher one would be read and the lower one
            // skipped for good.
            if (refreshSource(timeout) == false) {
                return List.of();
            }

            SearchSourceBuilder source = new SearchSourceBuilder().query(QueryBuilders.rangeQuery(SEQ_NO_FIELD).gte(from).lte(bound))
                .sort(SEQ_NO_FIELD, SortOrder.ASC)
                .seqNoAndPrimaryTerm(true)
                .fetchSource(true)
                .trackTotalHits(false)
                .size(size);
            SearchRequest request = new SearchRequest(config.getSourceIndex()).source(source)
                // a partial result must never advance the position: the unscanned lower _seq_no values would be skipped
                .allowPartialSearchResults(false)
                // the shard's primary only: replicas can be behind
                .preference("_shards:" + shardId + "|_primary");
            SearchResponse response = client.search(request).actionGet(timeout);
            if (response.isTimedOut() || response.getFailedShards() > 0) {
                if (response.isTimedOut()) {
                    shrinkPageSize(size);
                }
                logger.warn("incomplete search of shard {} of source index [{}], will retry", shardId, config.getSourceIndex());
                return List.of();
            }
            hits = response.getHits().getHits();
        } catch (RuntimeException e) {
            if (isTransient(e) == false) {
                // deterministic, e.g. a missing source index or a rejected query: retrying never succeeds, so let the
                // error strategy handle it instead of stalling silently
                throw e;
            }
            if (ExceptionsHelper.unwrapCause(e) instanceof OpenSearchTimeoutException) {
                shrinkPageSize(size);
            }
            logger.warn("reading shard {} of source index [{}] did not complete, will retry: {}", shardId, config.getSourceIndex(), e);
            return List.of();
        }

        List<ReadResult<IndexOffset, IndexMessage>> results = new ArrayList<>(hits.length);
        long now = System.currentTimeMillis();
        for (SearchHit hit : hits) {
            results.add(new ReadResult<>(new IndexOffset(hit.getSeqNo()), new IndexMessage(toPayload(hit), now)));
        }
        if (hits.length < size) {
            // Every live document in [from, bound] was returned. The rest of the range holds overwritten or deleted
            // documents and no-ops, which never become readable, so the next read starts past the bound.
            nextSeqNo = bound + 1;
            if (hits.length == 0) {
                // nothing but deletes and no-ops up to the bound: wait like a caught-up consumer, instead of sending a stats
                // request, a refresh and a search on every poll until the next write
                startIdlePeriod();
            }
        } else {
            nextSeqNo = hits[hits.length - 1].getSeqNo() + 1;
            if (size == pageSize && pageSize < config.getMaxBatchSize()) {
                pageSize = (int) Math.min((long) pageSize * 2, config.getMaxBatchSize());
            }
        }
        return results;
    }

    private void startIdlePeriod() {
        long idleNanos = config.getIdlePollInterval().nanos();
        idleUntilNanos = idleNanos == 0 ? 0 : System.nanoTime() + idleNanos;
    }

    private void shrinkPageSize(int size) {
        if (size > 1) {
            pageSize = Math.max(1, size / 2);
        }
    }

    /**
     * Refreshes the source index.
     *
     * @return {@code false} if the refresh failed on a copy of the shard to read, so visibility up to the bound is not
     *         guaranteed and nothing must be read
     */
    private boolean refreshSource(TimeValue timeout) {
        RefreshResponse response = client.admin().indices().prepareRefresh(config.getSourceIndex()).get(timeout);
        DefaultShardOperationFailedException[] failures = response.getShardFailures();
        if (failures != null) {
            for (DefaultShardOperationFailedException failure : failures) {
                if (failure.shardId() == shardId) {
                    logger.warn(
                        "refresh of shard {} of source index [{}] failed, will retry: {}",
                        shardId,
                        config.getSourceIndex(),
                        failure.getCause()
                    );
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Whether a failure of a request to the source can clear by itself. Only failures reported by the cluster are; any
     * other exception is a bug or a deterministic problem.
     */
    static boolean isTransient(Exception e) {
        Throwable cause = ExceptionsHelper.unwrapCause(e);
        if (cause instanceof OpenSearchTimeoutException) {
            return true;
        }
        if (cause instanceof OpenSearchException || cause instanceof OpenSearchRejectedExecutionException) {
            RestStatus status = ExceptionsHelper.status(cause);
            return status.getStatus() >= 500 || status == RestStatus.TOO_MANY_REQUESTS;
        }
        return false;
    }

    private byte[] toPayload(SearchHit hit) {
        BytesReference source = hit.getSourceRef();
        if (source == null) {
            throw new IllegalStateException(
                "document [" + hit.getId() + "] in source index [" + config.getSourceIndex() + "] has no _source; _source must be stored"
            );
        }
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            builder.startObject().field("_id", hit.getId()).field("_op_type", "index");
            // kept, so that a get or multi-get by _id with this routing finds the document in both indices
            DocumentField routing = hit.field(RoutingFieldMapper.NAME);
            if (routing != null && routing.getValue() != null) {
                builder.field(RoutingFieldMapper.NAME, routing.getValue().toString());
            }
            builder.rawField("_source", source.streamInput(), MediaTypeRegistry.xContentType(source));
            builder.endObject();
            return BytesReference.toBytes(BytesReference.bytes(builder));
        } catch (IOException e) {
            throw new IllegalStateException(
                "failed to encode document [" + hit.getId() + "] of source index [" + config.getSourceIndex() + "]",
                e
            );
        }
    }

    /**
     * Returns the sequence-number stats of the active primary of the source shard, or {@code null} while there is none.
     *
     * @throws IllegalStateException if the source index is not the one the consumer was created for
     */
    private SeqNoStats primarySeqNoStats(TimeValue timeout) {
        IndicesStatsResponse stats = client.admin().indices().prepareStats(config.getSourceIndex()).clear().get(timeout);
        for (ShardStats shardStats : stats.getShards()) {
            ShardRouting routing = shardStats.getShardRouting();
            // active: during a relocation the initializing target is a primary too, and its checkpoints are not
            // authoritative until the hand-off
            if (routing.primary() && routing.active() && routing.shardId().id() == shardId && shardStats.getSeqNoStats() != null) {
                String uuid = routing.index().getUUID();
                if (expectedSourceUuid != null && expectedSourceUuid.equals(uuid) == false) {
                    throw new IllegalStateException(
                        "source index ["
                            + config.getSourceIndex()
                            + "] was deleted and recreated (uuid ["
                            + uuid
                            + "], expected ["
                            + expectedSourceUuid
                            + "]); its _seq_no values restarted, so the position of the target no longer applies. Rebuild the"
                            + " target, or reset it with reset_by_offset"
                    );
                }
                return shardStats.getSeqNoStats();
            }
        }
        return null;
    }

    /**
     * Verifies that the primary of the source shard can be reached.
     *
     * @throws IllegalStateException if it cannot
     */
    void verifyAvailable() {
        requirePrimarySeqNoStats(AVAILABILITY_PROBE_TIMEOUT);
    }

    private SeqNoStats requirePrimarySeqNoStats(TimeValue timeout) {
        SeqNoStats stats = primarySeqNoStats(timeout);
        if (stats == null) {
            throw new IllegalStateException(
                "primary shard " + shardId + " of source index [" + config.getSourceIndex() + "] is not available"
            );
        }
        return stats;
    }

    @Override
    public IngestionShardPointer earliestPointer() {
        return new IndexOffset(0);
    }

    /**
     * Returns the position after the global checkpoint of the source shard. Like the high watermark of a stream, it
     * excludes operations that are not yet on every in-sync copy: those can be rolled back on a primary failover and their
     * {@code _seq_no} values reused, so a position past them could skip documents for good.
     */
    @Override
    public IngestionShardPointer latestPointer() {
        long globalCheckpoint = requirePrimarySeqNoStats(LATEST_POINTER_TIMEOUT).getGlobalCheckpoint();
        return new IndexOffset(Math.max(0, globalCheckpoint + 1));
    }

    /**
     * Not supported: documents of the source index carry no timestamp.
     *
     * @param timestampMillis the timestamp in milliseconds
     * @return never returns
     * @throws UnsupportedOperationException always
     */
    @Override
    public IngestionShardPointer pointerFromTimestampMillis(long timestampMillis) {
        throw new UnsupportedOperationException("reset by timestamp is not supported by the INDEX ingestion source");
    }

    @Override
    public IngestionShardPointer pointerFromOffset(String offset) {
        return new IndexOffset(Long.parseLong(offset));
    }

    @Override
    public int getShardId() {
        return shardId;
    }

    /**
     * Approximate: gaps in the sequence numbers (updates, no-ops) are counted as unread.
     *
     * @param expectedStartPointer the pointer ingestion starts from, used until something was read
     * @return the approximate number of unread operations, or -1 if it cannot be determined
     */
    @Override
    public long getPointerBasedLag(IngestionShardPointer expectedStartPointer) {
        try {
            long latest = ((IndexOffset) latestPointer()).getSeqNo();
            long next = nextSeqNo >= 0 ? nextSeqNo : ((IndexOffset) expectedStartPointer).getSeqNo();
            return Math.max(0, latest - next);
        } catch (Exception e) {
            logger.warn("failed to compute lag for shard {} of source index {}", shardId, config.getSourceIndex(), e);
            // not 0: that would report the shard as caught up, and end the warmup while the source is unreachable
            return -1;
        }
    }

    @Override
    public void close() {}
}
