/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.internal;

import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Weight;
import org.opensearch.common.annotation.ExperimentalApi;

import java.io.IOException;
import java.util.Objects;
import java.util.Set;

/**
 * Wraps the query of a combined_fields search, which merges the statistics of its fields and fails when none of them
 * has any. With a visible subset, that happens when no visible document has any of the fields and documents outside
 * the subset hold the terms. A scoring weight of this query then matches nothing, as on a physically filtered index;
 * otherwise it is the weight of the wrapped query.
 * <p>
 * Rewrite does no statistics work: it keeps this wrapper around the rewritten query when the searcher has a visible
 * subset, and returns the wrapped query otherwise. The decision is made in {@link #createWeight}, only for a weight that
 * needs scores, so a filter, a count or an aggregation never reads field statistics here. Boost, function score, script
 * score and nested queries create the weight of their inner query directly, so they reach this decision too.
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public final class VisibleSubsetFieldsQuery extends Query {

    private final Query query;
    private final Set<String> fields;

    /**
     * Wraps the query.
     *
     * @param query the query to search with
     * @param fields the fields whose statistics the query merges
     */
    public VisibleSubsetFieldsQuery(Query query, Set<String> fields) {
        this.query = Objects.requireNonNull(query);
        this.fields = Set.copyOf(fields);
    }

    /** The wrapped query. */
    Query query() {
        return query;
    }

    /** The fields whose statistics the wrapped query merges. */
    Set<String> fields() {
        return fields;
    }

    @Override
    public Query rewrite(IndexSearcher searcher) throws IOException {
        if (searcher instanceof ContextIndexSearcher contextSearcher && contextSearcher.hasVisibleSubset()) {
            Query rewritten = query.rewrite(searcher);
            return rewritten == query ? this : new VisibleSubsetFieldsQuery(rewritten, fields);
        }
        return query;
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) throws IOException {
        if (scoreMode.needsScores() && searcher instanceof ContextIndexSearcher contextSearcher && contextSearcher.hasVisibleSubset()) {
            for (String field : fields) {
                // The subset computes the statistics of a field once per request, so the weight below reuses them.
                if (contextSearcher.collectionStatistics(field) != null) {
                    return searcher.createWeight(query, scoreMode, boost);
                }
            }
            return new MatchNoDocsQuery("no visible document has a field of " + query).createWeight(searcher, scoreMode, boost);
        }
        return searcher.createWeight(query, scoreMode, boost);
    }

    @Override
    public void visit(QueryVisitor visitor) {
        query.visit(visitor);
    }

    @Override
    public String toString(String field) {
        return query.toString(field);
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof VisibleSubsetFieldsQuery that && query.equals(that.query) && fields.equals(that.fields);
    }

    @Override
    public int hashCode() {
        return Objects.hash(classHash(), query, fields);
    }
}
