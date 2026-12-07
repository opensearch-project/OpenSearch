/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.analytics.query;

import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgramBuilder;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.opensearch.OpenSearchException;
import org.opensearch.index.query.MatchNoneQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.test.OpenSearchTestCase;

import java.util.List;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class QueryBuilderTranslationServiceTests extends OpenSearchTestCase {

    private final RelOptCluster cluster = RelOptCluster.create(
        new HepPlanner(new HepProgramBuilder().build()),
        new RexBuilder(new JavaTypeFactoryImpl())
    );
    private final RelOptTable table = mock(RelOptTable.class);

    public void testDelegatesToInstalledProvider() {
        QueryBuilder query = QueryBuilders.termQuery("name", "laptop");
        RexNode translated = cluster.getRexBuilder().makeLiteral(true);
        QueryBuilderTranslatorProvider provider = mock(QueryBuilderTranslatorProvider.class);
        when(provider.translate(query, cluster, table)).thenReturn(translated);

        assertSame(translated, new QueryBuilderTranslationService(List.of(provider)).translate(query, cluster, table));
    }

    public void testTranslatesMatchNoneWithoutProvider() {
        RexNode result = new QueryBuilderTranslationService(List.of()).translate(new MatchNoneQueryBuilder(), cluster, table);

        assertTrue(result instanceof RexLiteral);
        assertFalse(RexLiteral.booleanValue(result));
    }

    public void testFailsWithoutProvider() {
        QueryBuilderTranslationService service = new QueryBuilderTranslationService(List.of());

        OpenSearchException exception = expectThrows(
            OpenSearchException.class,
            () -> service.translate(QueryBuilders.termQuery("name", "laptop"), cluster, table)
        );

        assertEquals("No QueryBuilderTranslatorProvider is installed", exception.getMessage());
    }

    public void testRejectsSeveralProviders() {
        expectThrows(
            IllegalStateException.class,
            () -> new QueryBuilderTranslationService(
                List.of(mock(QueryBuilderTranslatorProvider.class), mock(QueryBuilderTranslatorProvider.class))
            )
        );
    }
}
