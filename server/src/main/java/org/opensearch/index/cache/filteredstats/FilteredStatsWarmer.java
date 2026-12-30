/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.cache.filteredstats;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.IndexSearcher;
import org.opensearch.common.lucene.index.OpenSearchDirectoryReader;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.index.IndexWarmer;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.threadpool.ThreadPool;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.LongAdder;

/**
 * Warms {@link FilteredStatsCache} for segments that have just become visible.
 * <p>
 * The cache is per-segment, so a refresh or merge that produces a new segment leaves that segment's visible-subset
 * statistics uncomputed: the first query to touch it pays the O(visible postings) build. That is bounded (existing
 * segments stay warm) but shows up as an occasional tail-latency spike on a write-heavy index, and it repeats on every
 * node that has to build its own cache. This warmer moves that work off the query path and onto the warmer thread pool.
 * <p>
 * It only warms (filter, field) pairs the cache has actually seen in use, so it does no speculative work on an index
 * where nothing queries through a filtered alias. Warming is best-effort: on failure the query path simply recomputes.
 *
 * @opensearch.internal
 */
public final class FilteredStatsWarmer implements IndexWarmer.Listener {

    /**
     * Whether to pre-compute visible-subset statistics for newly visible segments. Off by default: it costs warmer-pool
     * work on every refresh, which is only worth paying for indices actually served through aliases
     * with the {@code filtered_stats} scoring mode.
     */
    public static final Setting<Boolean> INDEX_WARM_FILTERED_STATS_SETTING = Setting.boolSetting(
        "index.filter_aware_alias.warm_filtered_stats",
        false,
        Setting.Property.IndexScope
    );

    private final Executor executor;
    private final FilteredStatsCache cache;
    private final LongAdder failedFilterWarms = new LongAdder();

    /**
     * Creates a warmer that runs on the warmer thread pool.
     *
     * @param threadPool the node's thread pool
     * @param cache the index's cache, or {@code null} when the index has none
     */
    public FilteredStatsWarmer(ThreadPool threadPool, FilteredStatsCache cache) {
        this.executor = threadPool.executor(ThreadPool.Names.WARMER);
        this.cache = cache;
    }

    @Override
    public IndexWarmer.TerminationHandle warmReader(IndexShard indexShard, OpenSearchDirectoryReader reader) {
        // Without the visible subset feature flag no search reads these statistics, so there is nothing to warm.
        if (cache == null
            || FeatureFlags.isEnabled(FeatureFlags.VISIBLE_SUBSET_STATISTICS_SETTING) == false
            || indexShard.indexSettings().getValue(INDEX_WARM_FILTERED_STATS_SETTING) == false) {
            return IndexWarmer.TerminationHandle.NO_WAIT;
        }
        // A plain searcher over this reader: we only need it to rewrite the filter and create weights, and we must not
        // pollute (or read) the query cache while doing so.
        final IndexSearcher searcher = new IndexSearcher(reader);
        searcher.setQueryCache(null);
        return warmLeaves(searcher, reader.leaves());
    }

    /**
     * Warms only the given segments, one task each on the warmer pool. A caller that knows which segments are new
     * can pass just those instead of every segment of the reader.
     *
     * @param searcher a plain searcher over the reader that holds {@code leaves}
     * @param leaves the segments to warm
     * @return a handle that waits until every segment has been warmed
     */
    public IndexWarmer.TerminationHandle warmLeaves(IndexSearcher searcher, List<LeafReaderContext> leaves) {
        if (cache == null || leaves.isEmpty()) {
            return IndexWarmer.TerminationHandle.NO_WAIT;
        }
        final CountDownLatch latch = new CountDownLatch(leaves.size());
        for (final LeafReaderContext ctx : leaves) {
            executor.execute(() -> {
                try {
                    final FilteredStatsCache.WarmResult result = cache.warm(searcher, ctx);
                    if (result.failed() > 0) {
                        failedFilterWarms.add(result.failed());
                    }
                } finally {
                    latch.countDown();
                }
            });
        }
        return latch::await;
    }

    /**
     * How many filter warms have failed on this warmer since it was created.
     *
     * @return the number of failed filter warms
     */
    public long failedFilterWarms() {
        return failedFilterWarms.sum();
    }
}
