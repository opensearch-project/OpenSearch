/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.test;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.BulkScorer;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.CollectorManager;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;

import java.io.IOException;

/**
 * Drives a single {@link Collector} over every leaf of an {@link IndexSearcher}, one leaf after another on the calling
 * thread. This is what {@code IndexSearcher#search(Query, Collector)} did before Lucene removed it, and it lets tests
 * that collect into one collector (such as an aggregator) keep doing so with any searcher, including searchers that
 * have an executor and would split the work into several slices under
 * {@link IndexSearcher#search(Query, CollectorManager)}.
 * <p>
 * The query is rewritten and the weight is created by the given searcher, so searcher-level behavior such as
 * assertion wrapping, similarity and query caching still applies. Query timeouts set on the searcher are not applied.
 */
public final class SequentialSearch {

    private SequentialSearch() {}

    /**
     * Searches all leaves of {@code searcher} in order, collecting matches of {@code query} into {@code collector}.
     */
    public static void search(IndexSearcher searcher, Query query, Collector collector) throws IOException {
        final Query rewritten = searcher.rewrite(collector.scoreMode().needsScores() ? query : new ConstantScoreQuery(query));
        final Weight weight = searcher.createWeight(rewritten, collector.scoreMode(), 1f);
        collector.setWeight(weight);
        for (LeafReaderContext ctx : searcher.getLeafContexts()) {
            searchLeaf(ctx, weight, collector);
        }
    }

    private static void searchLeaf(LeafReaderContext ctx, Weight weight, Collector collector) throws IOException {
        final LeafCollector leafCollector;
        try {
            leafCollector = collector.getLeafCollector(ctx);
        } catch (CollectionTerminatedException e) {
            // there is no doc of interest in this reader context, continue with the next leaf
            return;
        }
        final ScorerSupplier scorerSupplier = weight.scorerSupplier(ctx);
        if (scorerSupplier != null) {
            scorerSupplier.setTopLevelScoringClause();
            final BulkScorer scorer = scorerSupplier.bulkScorer();
            try {
                scorer.score(leafCollector, ctx.reader().getLiveDocs(), 0, DocIdSetIterator.NO_MORE_DOCS);
            } catch (CollectionTerminatedException e) {
                // collection was terminated prematurely, continue with the next leaf
            }
        }
        leafCollector.finish();
    }
}
