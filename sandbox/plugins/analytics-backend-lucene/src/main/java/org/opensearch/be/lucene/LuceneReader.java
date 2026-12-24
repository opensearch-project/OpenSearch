/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.be.lucene;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.QueryCache;
import org.apache.lucene.search.QueryCachingPolicy;
import org.opensearch.analytics.backend.ShardScanExecutionContext;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.index.engine.exec.SearchableDirectoryReaderProvider;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Map;
import java.util.Objects;

/**
 * Bundles a Lucene {@link DirectoryReader} with the {@code writer_generation → segment name} map,
 * plus one shared {@link IndexSearcher} per reader (see {@link #searcher}). Consumers must use that
 * searcher rather than building their own: distinct {@code IndexSearcher}s over the same reader,
 * both wired to the shared query cache, trip Lucene's "top-reader used to create Weight is not the
 * same as the current reader's top-reader" assertion — fatal across the FFM boundary.
 *
 * <p>Implements {@link SearchableDirectoryReaderProvider} so the server module's
 * {@code DataFormatAwareEngine} can obtain the {@link DirectoryReader} for the standard search path
 * without depending on this plugin at compile time.
 */
@ExperimentalApi
public final class LuceneReader implements SearchableDirectoryReaderProvider {

    private final DirectoryReader directoryReader;
    private final Map<Long, String> generationToSegmentName;
    private final boolean queryCacheEnabled;

    /** Lazily built on first {@link #searcher} call; one shared instance per reader thereafter. */
    private volatile IndexSearcher searcher;

    public LuceneReader(DirectoryReader directoryReader, Map<Long, String> generationToSegmentName) {
        this(directoryReader, generationToSegmentName, true);
    }

    /**
     * @param queryCacheEnabled whether the {@link #searcher} uses a query cache. Must be {@code false} for the reader of a
     *     request subject to read-access restrictions, see {@link ShardScanExecutionContext#isQueryCacheAllowed()}.
     */
    public LuceneReader(DirectoryReader directoryReader, Map<Long, String> generationToSegmentName, boolean queryCacheEnabled) {
        this.directoryReader = Objects.requireNonNull(directoryReader, "directoryReader must not be null");
        this.generationToSegmentName = Map.copyOf(generationToSegmentName);
        this.queryCacheEnabled = queryCacheEnabled;
    }

    @Override
    public DirectoryReader directoryReader() {
        return directoryReader;
    }

    public Map<Long, String> generationToSegmentName() {
        return generationToSegmentName;
    }

    /**
     * Returns the reader to search for the request of {@code ctx} instead of this reader of the shard, see
     * {@link ShardScanExecutionContext#readerForRequest}: its {@link DirectoryReader} is wrapped with the index reader
     * wrapper of the shard, which applies read-access restrictions such as field-level security. Its searcher uses the
     * query cache only if {@link ShardScanExecutionContext#isQueryCacheAllowed()}. This is not left to the query cache of
     * the shard: the weights of delegated filters are created on native runtime threads without the thread context of
     * the request, where a query cache that decides per user, such as the one of the security plugin, cannot decide.
     *
     * <p>TODO: It would be better to enforce wrapped readers where the shard hands out its readers
     * ({@code IndexShard#getReaderProvider()}), so that no backend can search an unwrapped reader by mistake. That needs a
     * hook for each data format that rebuilds its reader around a wrapped {@link DirectoryReader}.
     */
    LuceneReader readerForRequest(ShardScanExecutionContext ctx) {
        try {
            return ctx.readerForRequest(
                this,
                (shardReader, wrappedDirectoryReader) -> new LuceneReader(
                    wrappedDirectoryReader,
                    generationToSegmentName,
                    ctx.isQueryCacheAllowed()
                )
            );
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to wrap the Lucene reader of shard " + ctx.getShardId(), e);
        }
    }

    /**
     * Returns the shared searcher over this reader, building it on first use with the given cache
     * and policy. Later calls return the same instance and ignore their arguments (every caller on
     * a shard passes the same per-shard cache/policy). Without a query cache if it is not enabled
     * for this reader.
     */
    public IndexSearcher searcher(QueryCache queryCache, QueryCachingPolicy queryCachingPolicy) {
        IndexSearcher local = searcher;
        if (local != null) {
            return local;
        }
        synchronized (this) {
            if (searcher == null) {
                IndexSearcher built = new IndexSearcher(directoryReader);
                if (queryCacheEnabled == false) {
                    // Replaces Lucene's default query cache, which is shared as well.
                    built.setQueryCache(null);
                } else if (queryCache != null) {
                    built.setQueryCache(queryCache);
                }
                if (queryCachingPolicy != null) {
                    built.setQueryCachingPolicy(queryCachingPolicy);
                }
                searcher = built;
            }
            return searcher;
        }
    }
}
