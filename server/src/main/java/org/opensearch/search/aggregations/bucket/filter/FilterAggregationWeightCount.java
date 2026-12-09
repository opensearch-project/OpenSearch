/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.aggregations.bucket.filter;

import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Weight;
import org.opensearch.index.mapper.DocCountFieldMapper;
import org.opensearch.search.aggregations.Aggregator;
import org.opensearch.search.internal.SearchContext;

import java.io.IOException;

/** @opensearch.internal */
final class FilterAggregationWeightCount {

    private FilterAggregationWeightCount() {}

    static boolean canUseWeightCount(Aggregator parent, Aggregator[] subAggregators, LeafReaderContext ctx) throws IOException {
        if (parent != null || subAggregators.length > 0) {
            return false;
        }
        NumericDocValues docCountValues = DocValues.getNumeric(ctx.reader(), DocCountFieldMapper.NAME);
        return docCountValues.nextDoc() == DocIdSetIterator.NO_MORE_DOCS;
    }

    static Weight queryAndFilterWeight(SearchContext context, Query filterQuery) throws IOException {
        Query topLevelQuery = context.query();
        if (topLevelQuery == null) {
            topLevelQuery = new MatchAllDocsQuery();
        }
        BooleanQuery.Builder builder = new BooleanQuery.Builder();
        builder.add(topLevelQuery, BooleanClause.Occur.FILTER);
        builder.add(filterQuery, BooleanClause.Occur.FILTER);
        IndexSearcher searcher = context.searcher();
        return searcher.createWeight(searcher.rewrite(builder.build()), ScoreMode.COMPLETE_NO_SCORES, 1f);
    }
}
