/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.index;

import org.opensearch.index.IngestionShardConsumer;
import org.opensearch.index.IngestionShardPointer;

import java.util.List;
import java.util.Objects;

/**
 * Stands in for {@link IndexPartitionConsumer} when the source configuration is invalid (a missing or mistyped source
 * index, a different number of shards, an alias, a hidden index, ...).
 * <p>
 * If the factory threw instead, the poller would keep no consumer and retry creation with the old index metadata, and a
 * corrected {@code ingestion_source.param.source_index} would be ignored while there is no consumer. With this consumer
 * creation succeeds and the first poll fails, which pauses the shard; updating the source params then reinitializes it.
 * <p>
 * It performs no I/O. The pointer methods throw the same error, and the lag is {@code -1} (unknown), so a misconfigured
 * shard is never reported as caught up.
 */
final class IndexConfigErrorConsumer implements IngestionShardConsumer<IndexOffset, IndexMessage> {
    static final long UNKNOWN_LAG = -1;

    private final int shardId;
    private final Exception error;

    IndexConfigErrorConsumer(int shardId, Exception error) {
        this.shardId = shardId;
        this.error = Objects.requireNonNull(error, "error must not be null");
    }

    @Override
    public List<ReadResult<IndexOffset, IndexMessage>> readNext(
        IndexOffset pointer,
        boolean includeStart,
        long maxMessages,
        int timeoutMillis
    ) {
        throw configurationError();
    }

    @Override
    public List<ReadResult<IndexOffset, IndexMessage>> readNext(long maxMessages, int timeoutMillis) {
        throw configurationError();
    }

    @Override
    public IngestionShardPointer earliestPointer() {
        throw configurationError();
    }

    @Override
    public IngestionShardPointer latestPointer() {
        throw configurationError();
    }

    @Override
    public IngestionShardPointer pointerFromTimestampMillis(long timestampMillis) {
        throw configurationError();
    }

    @Override
    public IngestionShardPointer pointerFromOffset(String offset) {
        throw configurationError();
    }

    @Override
    public int getShardId() {
        return shardId;
    }

    @Override
    public long getPointerBasedLag(IngestionShardPointer expectedStartPointer) {
        return UNKNOWN_LAG;
    }

    @Override
    public void close() {}

    private IllegalStateException configurationError() {
        return new IllegalStateException(
            "index source configuration for shard ["
                + shardId
                + "] is invalid, so ingestion is paused; fix the configuration and update the ingestion source params: "
                + error.getMessage(),
            error
        );
    }
}
