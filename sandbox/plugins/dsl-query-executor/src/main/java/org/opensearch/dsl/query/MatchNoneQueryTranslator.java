/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dsl.query;

import org.apache.calcite.rex.RexNode;
import org.opensearch.dsl.converter.ConversionContext;
import org.opensearch.index.query.MatchNoneQueryBuilder;
import org.opensearch.index.query.QueryBuilder;

/**
 * Converts a {@link MatchNoneQueryBuilder} to a boolean FALSE literal. match_none can also appear nested inside bool
 * queries.
 */
public class MatchNoneQueryTranslator implements QueryTranslator {

    /** Creates a new match-none query translator. */
    public MatchNoneQueryTranslator() {}

    @Override
    public Class<? extends QueryBuilder> getQueryType() {
        return MatchNoneQueryBuilder.class;
    }

    @Override
    public RexNode convert(QueryBuilder query, ConversionContext ctx) {
        return ctx.getRexBuilder().makeLiteral(false);
    }
}
