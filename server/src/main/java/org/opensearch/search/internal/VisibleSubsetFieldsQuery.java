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

import java.io.IOException;
import java.util.Objects;
import java.util.Set;

/**
 * Wraps the query of a combined_fields search, which merges the statistics of its fields and fails when none of them
 * has any. With a visible subset, that happens when no visible document has any of the fields and documents outside
 * the subset hold the terms. This query then rewrites to a query that matches nothing, as on a physically filtered
 * index, and otherwise to the wrapped query. It decides in rewrite because boost, function score and nested queries
 * create the weight of their inner query without the searcher.
 *
 * @opensearch.internal
 */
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

    @Override
    public Query rewrite(IndexSearcher searcher) throws IOException {
        if (searcher instanceof ContextIndexSearcher contextSearcher && contextSearcher.hasVisibleSubset()) {
            for (String field : fields) {
                if (contextSearcher.collectionStatistics(field) != null) {
                    return query;
                }
            }
            return new MatchNoDocsQuery("no visible document has a field of " + query);
        }
        return query;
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
        return sameClassAs(other)
            && query.equals(((VisibleSubsetFieldsQuery) other).query)
            && fields.equals(((VisibleSubsetFieldsQuery) other).fields);
    }

    @Override
    public int hashCode() {
        return Objects.hash(classHash(), query, fields);
    }
}
