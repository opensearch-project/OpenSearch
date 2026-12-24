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
import org.opensearch.common.util.FeatureFlags;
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
 * must resolve to equal Lucene queries. Distinct restrictions must be combined by the caller. The filter of a
 * {@code filtered_stats} alias on the same request combines with the marked filter: statistics cover the documents both admit.
 * The marker survives transport and rewriting until the shard builds the Lucene query.
 * <p>
 * Statistics are scoped only for fields that score with BM25. A field with another similarity keeps whole-shard
 * statistics, and the filter still restricts the documents that match.
 * <p>
 * Requires the experimental feature flag {@link FeatureFlags#VISIBLE_SUBSET_STATISTICS}. Without it, core does not
 * register this query, so a request that carries it fails to deserialize, and a shard rejects it when it builds the query.
 */
@ExperimentalApi
public final class VisibleSubsetQueryBuilder extends AbstractQueryBuilder<VisibleSubsetQueryBuilder> {
    /** The name of the query on the transport wire. */
    public static final String NAME = "_visible_subset";
    private final QueryBuilder filter;

    /**
     * Marks the filter.
     *
     * @param filter the mandatory filter that admits the documents to compute statistics over
     */
    public VisibleSubsetQueryBuilder(QueryBuilder filter) {
        this.filter = Objects.requireNonNull(filter);
    }

    /**
     * Reads the marker from the transport wire.
     *
     * @param in the stream to read from
     * @throws IOException if the stream cannot be read
     */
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
        // The searcher rejects the declaration when the feature flag is disabled.
        if (!(context.searcher() instanceof ContextIndexSearcher searcher)) {
            throw new IllegalStateException("Scoped statistics require a context index searcher");
        }
        Query restriction = filter.toQuery(context);
        searcher.visibleSubsetFilter(restriction);
        return restriction;
    }

    static String disabledMessage() {
        return "[" + NAME + "] requires the experimental feature flag [" + FeatureFlags.VISIBLE_SUBSET_STATISTICS + "]";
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
