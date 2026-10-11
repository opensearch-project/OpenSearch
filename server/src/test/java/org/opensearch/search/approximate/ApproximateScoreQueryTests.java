/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.approximate;

import org.apache.lucene.analysis.core.WhitespaceAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.MultiReader;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.PointRangeQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.opensearch.index.query.DateRangeIncludingNowQuery;
import org.opensearch.search.internal.ContextIndexSearcher;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;

import static org.apache.lucene.document.LongPoint.pack;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ApproximateScoreQueryTests extends OpenSearchTestCase {

    public void testEqualsAndHashCode() {
        Query original = LongPoint.newRangeQuery("ts", 0L, 10L);
        ApproximateQuery approximation = approximateRange("ts", 0L, 10L);
        ApproximateScoreQuery query = new ApproximateScoreQuery(original, approximation);

        ApproximateScoreQuery same = new ApproximateScoreQuery(LongPoint.newRangeQuery("ts", 0L, 10L), approximateRange("ts", 0L, 10L));
        assertEquals(query, same);
        assertEquals(query.hashCode(), same.hashCode());

        // resolvedQuery is mutable rewrite state and must not change identity
        same.resolvedQuery = approximation;
        assertEquals(query, same);
        assertEquals(query.hashCode(), same.hashCode());

        ApproximateScoreQuery differentOriginal = new ApproximateScoreQuery(LongPoint.newRangeQuery("ts", 0L, 20L), approximation);
        assertFalse(query.equals(differentOriginal));

        ApproximateScoreQuery differentApproximation = new ApproximateScoreQuery(original, approximateRange("ts", 0L, 20L));
        assertFalse(query.equals(differentApproximation));

        assertFalse(query.equals(null));
        assertFalse(query.equals(original));
    }

    public void testApproximationScoreSupplier() throws IOException {
        long l = Long.MIN_VALUE;
        long u = Long.MAX_VALUE;
        Query originalQuery = new PointRangeQuery(
            "test-index",
            pack(new long[] { l }).bytes,
            pack(new long[] { u }).bytes,
            new long[] { l }.length
        ) {
            protected String toString(int dimension, byte[] value) {
                return Long.toString(LongPoint.decodeDimension(value, 0));
            }
        };

        ApproximateQuery approximateQuery = new ApproximatePointRangeQuery(
            "test-index",
            pack(new long[] { l }).bytes,
            pack(new long[] { u }).bytes,
            new long[] { l }.length,
            ApproximatePointRangeQuery.LONG_FORMAT
        );

        ApproximateScoreQuery query = new ApproximateScoreQuery(originalQuery, approximateQuery);
        query.resolvedQuery = approximateQuery;

        try (Directory directory = newDirectory()) {
            try (RandomIndexWriter iw = new RandomIndexWriter(random(), directory, new WhitespaceAnalyzer())) {
                Document document = new Document();
                document.add(new LongPoint("testPoint", Long.MIN_VALUE));
                iw.addDocument(document);
                iw.flush();
                try (IndexReader reader = iw.getReader()) {
                    try {
                        IndexSearcher searcher = new IndexSearcher(reader);
                        searcher.search(query, 10);
                        Weight weight = query.rewrite(searcher).createWeight(searcher, ScoreMode.TOP_SCORES, 1.0F);
                        Scorer scorer = weight.scorer(reader.leaves().get(0));
                        assertEquals(
                            scorer,
                            originalQuery.createWeight(searcher, ScoreMode.TOP_SCORES, 1.0F).scorer(searcher.getLeafContexts().get(0))
                        );
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }

                }
            }
        }
    }

    // Concurrent segment search slices rewrite the same filter aggregation query; see #23104
    public void testRewriteIsNotUndoneBySetContextOnSharedQuery() throws IOException {
        Query original = new DateRangeIncludingNowQuery(LongPoint.newRangeQuery("ts", 0L, 10L));
        ApproximateScoreQuery shared = new ApproximateScoreQuery(original, approximateRange("ts", 0L, 10L));
        IndexSearcher searcher = new IndexSearcher(new MultiReader());

        shared.setContext(null);
        Query rewritten = searcher.rewrite(shared);
        // another slice starting its rewrite of the shared query
        shared.setContext(null);

        assertNotNull(searcher.createWeight(rewritten, ScoreMode.COMPLETE_NO_SCORES, 1f));
    }

    public void testRewriteIsIdempotentWhenContextIsSetAgain() throws IOException {
        Query original = new DateRangeIncludingNowQuery(LongPoint.newRangeQuery("ts", 0L, 10L));
        ApproximateScoreQuery query = new ApproximateScoreQuery(original, approximateRange("ts", 0L, 10L));
        IndexSearcher searcher = new IndexSearcher(new MultiReader());

        query.setContext(null);
        Query rewritten = searcher.rewrite(query);
        // ContextIndexSearcher sets the context on every rewrite, including QueryPhase's already-rewritten assertion
        ((ApproximateScoreQuery) rewritten).setContext(null);

        assertSame(rewritten, searcher.rewrite(rewritten));
    }

    public void testOnlyMainQueryIsResolvedForApproximation() throws IOException {
        Query mainOriginal = LongPoint.newRangeQuery("ts", 0L, 10L);
        ApproximateQuery mainApproximation = approximateRange("ts", 0L, 10L);
        ApproximateScoreQuery mainQuery = new ApproximateScoreQuery(mainOriginal, mainApproximation);

        Query otherOriginal = LongPoint.newRangeQuery("ts", 0L, 10L);
        ApproximateQuery otherApproximation = approximateRange("ts", 0L, 10L);
        ApproximateScoreQuery otherQuery = new ApproximateScoreQuery(otherOriginal, otherApproximation);

        SearchContext searchContext = mock(SearchContext.class);
        when(searchContext.query()).thenReturn(mainQuery);

        try (Directory directory = newDirectory();
            RandomIndexWriter writer = new RandomIndexWriter(random(), directory, new WhitespaceAnalyzer())) {
            writer.addDocument(new Document());
            try (IndexReader reader = writer.getReader();
                ContextIndexSearcher searcher = new ContextIndexSearcher(
                    reader,
                    IndexSearcher.getDefaultSimilarity(),
                    IndexSearcher.getDefaultQueryCache(),
                    IndexSearcher.getDefaultQueryCachingPolicy(),
                    false,
                    null,
                    searchContext
                )) {
                searcher.rewrite(mainQuery);
                assertSame(mainApproximation, mainQuery.resolvedQuery);

                assertSame(otherOriginal, searcher.rewrite(otherQuery));
                assertNull(otherQuery.resolvedQuery);
            }
        }
    }

    private static ApproximateQuery approximateRange(String field, long lower, long upper) {
        return new ApproximatePointRangeQuery(
            field,
            pack(new long[] { lower }).bytes,
            pack(new long[] { upper }).bytes,
            1,
            ApproximatePointRangeQuery.LONG_FORMAT
        );
    }
}
