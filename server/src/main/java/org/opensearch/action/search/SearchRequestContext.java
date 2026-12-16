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
import org.apache.lucene.search.TotalHits;
import org.opensearch.common.Nullable;
import org.opensearch.common.annotation.InternalApi;
import org.opensearch.core.index.Index;
import org.opensearch.core.tasks.resourcetracker.TaskResourceInfo;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * This class holds request-level context for search queries at the coordinator node
 *
 * @opensearch.internal
 */
@InternalApi
public class SearchRequestContext {
    private static final Logger logger = LogManager.getLogger();
    private final SearchRequestOperationsListener searchRequestOperationsListener;
    private long absoluteStartNanos;
    private final Map<String, Long> phaseTookMap;
    private TotalHits totalHits;
    private int hitsLength;
    private final EnumMap<ShardStatsFieldNames, Integer> shardStats;
    private Set<Index> successfulSearchShardIndices;

    private final SearchRequest searchRequest;
    private final LinkedBlockingQueue<TaskResourceInfo> phaseResourceUsage;
    private final Supplier<TaskResourceInfo> taskResourceUsageSupplier;
    private boolean streamingRequest;
    // Whether the request reported its end, so it ends at most once, even when a failure is reported after it ended or two
    // threads of a streaming search end it at once.
    private final AtomicBoolean requestEnded = new AtomicBoolean();
    private volatile SearchPhaseContext phaseContext;
    private final SearchTask task;

    SearchRequestContext(
        final SearchRequestOperationsListener searchRequestOperationsListener,
        final SearchRequest searchRequest,
        final Supplier<TaskResourceInfo> taskResourceUsageSupplier
    ) {
        this(searchRequestOperationsListener, searchRequest, taskResourceUsageSupplier, null);
    }

    SearchRequestContext(
        final SearchRequestOperationsListener searchRequestOperationsListener,
        final SearchRequest searchRequest,
        final Supplier<TaskResourceInfo> taskResourceUsageSupplier,
        @Nullable final SearchTask task
    ) {
        this.task = task;
        this.searchRequestOperationsListener = searchRequestOperationsListener;
        this.absoluteStartNanos = System.nanoTime();
        this.phaseTookMap = new HashMap<>();
        this.shardStats = new EnumMap<>(ShardStatsFieldNames.class);
        this.searchRequest = searchRequest;
        this.phaseResourceUsage = new LinkedBlockingQueue<>();
        this.taskResourceUsageSupplier = taskResourceUsageSupplier;
    }

    SearchRequestOperationsListener getSearchRequestOperationsListener() {
        return searchRequestOperationsListener;
    }

    /**
     * Records the search that runs the request on the coordinator node, once it starts. A later search replaces an earlier one, as when
     * the search that pre-filters shards hands off to the search that queries them.
     */
    void setPhaseContext(SearchPhaseContext phaseContext) {
        this.phaseContext = phaseContext;
    }

    /**
     * Returns the search that ran the request on the coordinator node, or {@code null} if none started. None starts when the request fails
     * before its search does, for instance on a missing index or search pipeline, or for a cross-cluster search that minimizes
     * roundtrips and targets only remote clusters. A search that finds no shards to query still counts as started. When a
     * cross-cluster search that minimizes roundtrips also targets local indices, this is the search of the local indices. It
     * then describes only that part of the request, although the request ends once every cluster responds.
     */
    @Nullable
    public SearchPhaseContext getPhaseContext() {
        return phaseContext;
    }

    /**
     * Returns the task of the request on the coordinator node, or {@code null} if that task is not a {@link SearchTask}, as when
     * a caller runs {@link TransportSearchAction} directly with another task type. Unlike the task of
     * {@link #getPhaseContext()}, it is available whether or not a search started on the coordinator node.
     */
    @Nullable
    public SearchTask getTask() {
        return task;
    }

    /**
     * Reports that the request succeeded, unless its end was already reported, so listeners see exactly one end per request.
     */
    void endRequest() {
        if (requestEnded.compareAndSet(false, true)) {
            searchRequestOperationsListener.onRequestEnd(this);
        }
    }

    /**
     * Reports that the request failed, unless its end was already reported, so listeners see exactly one end per request.
     */
    void failRequest() {
        if (requestEnded.compareAndSet(false, true)) {
            searchRequestOperationsListener.onRequestFailure(this);
        }
    }

    void updatePhaseTookMap(String phaseName, Long tookTime) {
        this.phaseTookMap.put(phaseName, tookTime);
    }

    public Map<String, Long> phaseTookMap() {
        return phaseTookMap;
    }

    SearchResponse.PhaseTook getPhaseTook() {
        if (searchRequest != null && searchRequest.isPhaseTook() != null && searchRequest.isPhaseTook()) {
            return new SearchResponse.PhaseTook(phaseTookMap);
        } else {
            return null;
        }
    }

    /**
     * Override absoluteStartNanos set in constructor.
     * For testing only
     */
    void setAbsoluteStartNanos(long absoluteStartNanos) {
        this.absoluteStartNanos = absoluteStartNanos;
    }

    /**
     * Request start time in nanos
     */
    public long getAbsoluteStartNanos() {
        return absoluteStartNanos;
    }

    void setTotalHits(TotalHits totalHits) {
        this.totalHits = totalHits;
    }

    public TotalHits totalHits() {
        return totalHits;
    }

    void setHitsLength(int hitsLength) {
        this.hitsLength = hitsLength;
    }

    public int getHitsLength() {
        return hitsLength;
    }

    void setShardStats(int total, int successful, int skipped, int failed) {
        this.shardStats.put(ShardStatsFieldNames.SEARCH_REQUEST_SLOWLOG_SHARD_TOTAL, total);
        this.shardStats.put(ShardStatsFieldNames.SEARCH_REQUEST_SLOWLOG_SHARD_SUCCESSFUL, successful);
        this.shardStats.put(ShardStatsFieldNames.SEARCH_REQUEST_SLOWLOG_SHARD_SKIPPED, skipped);
        this.shardStats.put(ShardStatsFieldNames.SEARCH_REQUEST_SLOWLOG_SHARD_FAILED, failed);
    }

    String formattedShardStats() {
        if (shardStats.isEmpty()) {
            return "";
        } else {
            return String.format(
                Locale.ROOT,
                "{%s:%s, %s:%s, %s:%s, %s:%s}",
                ShardStatsFieldNames.SEARCH_REQUEST_SLOWLOG_SHARD_TOTAL.toString(),
                shardStats.get(ShardStatsFieldNames.SEARCH_REQUEST_SLOWLOG_SHARD_TOTAL),
                ShardStatsFieldNames.SEARCH_REQUEST_SLOWLOG_SHARD_SUCCESSFUL.toString(),
                shardStats.get(ShardStatsFieldNames.SEARCH_REQUEST_SLOWLOG_SHARD_SUCCESSFUL),
                ShardStatsFieldNames.SEARCH_REQUEST_SLOWLOG_SHARD_SKIPPED.toString(),
                shardStats.get(ShardStatsFieldNames.SEARCH_REQUEST_SLOWLOG_SHARD_SKIPPED),
                ShardStatsFieldNames.SEARCH_REQUEST_SLOWLOG_SHARD_FAILED.toString(),
                shardStats.get(ShardStatsFieldNames.SEARCH_REQUEST_SLOWLOG_SHARD_FAILED)
            );
        }
    }

    public Supplier<TaskResourceInfo> getTaskResourceUsageSupplier() {
        return taskResourceUsageSupplier;
    }

    public void recordPhaseResourceUsage(TaskResourceInfo usage) {
        if (usage != null) {
            this.phaseResourceUsage.add(usage);
        }
    }

    public List<TaskResourceInfo> getPhaseResourceUsage() {
        return new ArrayList<>(phaseResourceUsage);
    }

    public SearchRequest getRequest() {
        return searchRequest;
    }

    void setSuccessfulSearchShardIndices(Set<Index> successfulSearchShardIndices) {
        this.successfulSearchShardIndices = successfulSearchShardIndices;
    }

    /**
     * @return A {@link Set} of {@link Index} representing the names of the indices that were
     * successfully queried at the shard level.
     */
    public Set<Index> getSuccessfulSearchShardIndices() {
        return successfulSearchShardIndices;
    }

    void setStreamingRequest(boolean streamingRequest) {
        this.streamingRequest = streamingRequest;
    }

    public boolean isStreamingRequest() {
        return streamingRequest;
    }
}

enum ShardStatsFieldNames {
    SEARCH_REQUEST_SLOWLOG_SHARD_TOTAL("total"),
    SEARCH_REQUEST_SLOWLOG_SHARD_SUCCESSFUL("successful"),
    SEARCH_REQUEST_SLOWLOG_SHARD_SKIPPED("skipped"),
    SEARCH_REQUEST_SLOWLOG_SHARD_FAILED("failed");

    private final String name;

    ShardStatsFieldNames(String name) {
        this.name = name;
    }

    @Override
    public String toString() {
        return this.name;
    }
}
