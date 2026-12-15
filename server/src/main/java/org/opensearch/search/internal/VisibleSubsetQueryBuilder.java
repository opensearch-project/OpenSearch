/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.internal;

import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.Query;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.query.AbstractQueryBuilder;
import org.opensearch.index.query.InnerHitContextBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilderVisitor;
import org.opensearch.index.query.QueryRewriteContext;
import org.opensearch.index.query.QueryShardContext;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;

/**
 * Marks a mandatory plugin filter as the population for relevance statistics.
 * Use only in a required filter clause. The enclosing query still enforces access.
 * The filter must apply to the entire search, never an optional branch. Repeated declarations
 * must resolve to equal Lucene queries. Distinct restrictions must be combined by the caller.
 * The marker survives transport and rewriting until the shard builds the Lucene query.
 */
@ExperimentalApi
public final class VisibleSubsetQueryBuilder extends AbstractQueryBuilder<VisibleSubsetQueryBuilder> {
    public static final String NAME = "_visible_subset";
    private final QueryBuilder filter;

    public VisibleSubsetQueryBuilder(QueryBuilder filter) {
        this.filter = Objects.requireNonNull(filter);
    }

    public VisibleSubsetQueryBuilder(StreamInput in) throws IOException {
        super(in);
        filter = in.readNamedWriteable(QueryBuilder.class);
    }

    @Override
    protected void doWriteTo(StreamOutput out) throws IOException {
        out.writeNamedWriteable(filter);
    }

    @Override
    public String getWriteableName() {
        return NAME;
    }

    @Override
    protected QueryBuilder doRewrite(QueryRewriteContext context) throws IOException {
        QueryBuilder rewritten = filter.rewrite(context);
        return rewritten == filter ? this : new VisibleSubsetQueryBuilder(rewritten);
    }

    @Override
    protected Query doToQuery(QueryShardContext context) throws IOException {
        if (!(context.searcher() instanceof ContextIndexSearcher searcher)) {
            throw new IllegalStateException("Scoped statistics require a context index searcher");
        }
        Query restriction = filter.toQuery(context);
        searcher.visibleSubsetFilter(restriction);
        return restriction;
    }

    @Override
    protected void doXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject(NAME);
        builder.field("filter");
        filter.toXContent(builder, params);
        printBoostAndQueryName(builder);
        builder.endObject();
    }

    @Override
    protected int doHashCode() {
        return filter.hashCode();
    }

    @Override
    protected boolean doEquals(VisibleSubsetQueryBuilder other) {
        return filter.equals(other.filter);
    }

    @Override
    protected void extractInnerHitBuilders(Map<String, InnerHitContextBuilder> innerHits) {
        InnerHitContextBuilder.extractInnerHits(filter, innerHits);
    }

    @Override
    public void visit(QueryBuilderVisitor visitor) {
        visitor.accept(this);
        filter.visit(visitor.getChildVisitor(BooleanClause.Occur.FILTER));
    }
}
