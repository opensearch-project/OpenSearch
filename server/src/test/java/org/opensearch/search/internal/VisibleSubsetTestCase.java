/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.internal;

import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.similarities.Similarity;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.cache.bitset.BitsetFilterCache;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.shard.SearchOperationListener;
import org.opensearch.indices.IndicesBitsetFilterCache;
import org.opensearch.search.dfs.DfsPhase;
import org.opensearch.search.dfs.DfsSearchResult;
import org.opensearch.test.IndexSettingsModule;
import org.opensearch.test.OpenSearchTestCase;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Enables the visible subset feature flag for each test, and builds shard searchers over mocked search contexts.
 */
public abstract class VisibleSubsetTestCase extends OpenSearchTestCase {

    private FeatureFlags.TestUtils.FlagWriteLock visibleSubsetFlag;

    @Before
    public void enableVisibleSubsetStatistics() {
        visibleSubsetFlag = new FeatureFlags.TestUtils.FlagWriteLock(FeatureFlags.VISIBLE_SUBSET_STATISTICS);
    }

    @After
    public void restoreVisibleSubsetStatistics() {
        visibleSubsetFlag.close();
    }

    /**
     * A search context for one shard.
     *
     * @param nested whether the mapping has nested fields, so nested children follow their root document
     * @return the context
     */
    static SearchContext context(boolean nested) {
        SearchContext context = mock(SearchContext.class);
        IndexShard indexShard = mock(IndexShard.class);
        when(context.indexShard()).thenReturn(indexShard);
        when(indexShard.getSearchOperationListener()).thenReturn(new SearchOperationListener() {
        });
        when(context.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        if (nested) {
            MapperService mapperService = mock(MapperService.class);
            when(mapperService.hasNested()).thenReturn(true);
            when(context.mapperService()).thenReturn(mapperService);
            when(context.bitsetFilterCache()).thenReturn(bitsetFilterCache());
        }
        return context;
    }

    /** A searcher with the default similarity, which the context returns as its searcher. */
    static ContextIndexSearcher searcher(IndexReader reader, SearchContext context) throws IOException {
        return searcher(reader, IndexSearcher.getDefaultSimilarity(), context);
    }

    /** A searcher with the given similarity, which the context returns as its searcher. */
    static ContextIndexSearcher searcher(IndexReader reader, Similarity similarity, SearchContext context) throws IOException {
        ContextIndexSearcher searcher = new ContextIndexSearcher(
            reader,
            similarity,
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            context
        );
        when(context.searcher()).thenReturn(searcher);
        return searcher;
    }

    /** Runs the dfs phase for the query on the context's searcher. */
    static DfsSearchResult dfs(SearchContext context, Query query) {
        DfsSearchResult result = new DfsSearchResult(null, null, null);
        when(context.query()).thenReturn(query);
        when(context.rescore()).thenReturn(List.of());
        when(context.dfsResult()).thenReturn(result);
        new DfsPhase().execute(context);
        return result;
    }

    /** A cache for the root-document bitsets of nested documents. Readers it reads must carry a shard id. */
    static BitsetFilterCache bitsetFilterCache() {
        IndexSettings settings = IndexSettingsModule.newIndexSettings("test", Settings.EMPTY);
        return new BitsetFilterCache(settings, new IndicesBitsetFilterCache(Settings.EMPTY), mock(BitsetFilterCache.Listener.class));
    }

    /** The score of each hit, by its stored id. */
    static Map<String, Float> scores(IndexSearcher searcher, TopDocs top) throws IOException {
        Map<String, Float> scores = new LinkedHashMap<>();
        StoredFields stored = searcher.storedFields();
        for (ScoreDoc hit : top.scoreDocs) {
            scores.put(stored.document(hit.doc).get("id"), hit.score);
        }
        return scores;
    }

    /** Asserts the same hits, each with the same score up to a relative error of 1e-5. */
    static void assertSameScores(String description, Map<String, Float> expected, Map<String, Float> actual) {
        assertEquals(description, expected.keySet(), actual.keySet());
        for (Map.Entry<String, Float> hit : expected.entrySet()) {
            float tolerance = 1e-5f * Math.max(1f, Math.abs(hit.getValue()));
            assertEquals(description + " id=" + hit.getKey(), hit.getValue(), actual.get(hit.getKey()), tolerance);
        }
    }
}
