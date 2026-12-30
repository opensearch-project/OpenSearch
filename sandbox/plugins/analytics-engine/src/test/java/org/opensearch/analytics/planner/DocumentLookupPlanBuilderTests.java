/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.analytics.planner;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.Frameworks;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.analytics.EngineContextProvider;
import org.opensearch.analytics.QueryRequestContext;
import org.opensearch.analytics.query.QueryBuilderTranslationService;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.core.index.Index;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.engine.dataformat.DocumentInput;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.security.IndexReadAccessPolicy;
import org.opensearch.index.security.ReadAccessPolicyProvider;
import org.opensearch.test.OpenSearchTestCase;

import java.util.List;
import java.util.Set;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class DocumentLookupPlanBuilderTests extends OpenSearchTestCase {

    public void testBuildAddsRowIdPredicateAndLookupMetadata() {
        EngineContextProvider contextProvider = () -> new QueryRequestContext(null, schemaWithIndex());
        IndexReadAccessPolicy.DocumentLevel policy = restrictedPolicy(QueryBuilders.matchAllQuery());

        RelNode result = new DocumentLookupPlanBuilder(contextProvider, rewriter()).build(new Index("idx", "uuid"), 17L, policy);

        assertTrue(result instanceof LogicalFilter);
        assertTrue(result.getRowType().getFieldNames().contains(DocumentInput.ROW_ID_FIELD));
        assertTrue(result.getRowType().getFieldNames().contains("_seq_no"));
        assertTrue(result.getRowType().getFieldNames().contains("_primary_term"));
        assertTrue(result.getRowType().getFieldNames().contains("_version"));
        assertEquals("=($2, 17)", ((LogicalFilter) result).getCondition().toString());
    }

    public void testBuildRejectsUnrestrictedPolicy() {
        DocumentLookupPlanBuilder builder = new DocumentLookupPlanBuilder(mock(EngineContextProvider.class), rewriter());
        expectThrows(
            IllegalArgumentException.class,
            () -> builder.build(new Index("idx", "uuid"), 1L, IndexReadAccessPolicy.DocumentLevel.unrestricted())
        );
    }

    public void testBuildFailsWithoutCauseIfPolicyCannotBeApplied() {
        EngineContextProvider contextProvider = () -> new QueryRequestContext(null, schemaWithIndex());
        IndexReadAccessPolicy.DocumentLevel policy = restrictedPolicy(QueryBuilders.termQuery("tenant", "blue"));
        DocumentLookupPlanBuilder builder = new DocumentLookupPlanBuilder(
            contextProvider,
            new LogicalPlanDlsRewriter(
                new QueryBuilderTranslationService(List.of()),
                mock(IndexNameExpressionResolver.class),
                ReadAccessPolicyProvider.unrestricted()
            )
        );

        OpenSearchStatusException exception = expectThrows(
            OpenSearchStatusException.class,
            () -> builder.build(new Index("idx", "uuid"), 17L, policy)
        );
        assertEquals(RestStatus.FORBIDDEN, exception.status());
        assertEquals("The document-level read access policy cannot be applied by the analytics engine", exception.getMessage());
        assertNull(exception.getCause());
    }

    private static SchemaPlus schemaWithIndex() {
        SchemaPlus schema = Frameworks.createRootSchema(true);
        schema.add("idx", new AbstractTable() {
            @Override
            public RelDataType getRowType(RelDataTypeFactory typeFactory) {
                return typeFactory.builder().add("tenant", SqlTypeName.VARCHAR).add("value", SqlTypeName.INTEGER).build();
            }
        });
        return schema;
    }

    private static IndexReadAccessPolicy.DocumentLevel restrictedPolicy(QueryBuilder rule) {
        IndexReadAccessPolicy.DocumentLevel policy = mock(IndexReadAccessPolicy.DocumentLevel.class);
        IndexReadAccessPolicy.DocumentLevel.IndexGroup group = mock(IndexReadAccessPolicy.DocumentLevel.IndexGroup.class);
        when(policy.hasRestrictions()).thenReturn(true);
        when(policy.coveredConcreteIndices()).thenReturn(Set.of("idx"));
        when(policy.indexGroups()).thenReturn(List.of(group));
        when(group.concreteIndices()).thenReturn(Set.of("idx"));
        when(group.rule()).thenReturn(IndexReadAccessPolicy.DocumentLevel.Rule.of(rule));
        return policy;
    }

    private static LogicalPlanDlsRewriter rewriter() {
        QueryBuilderTranslationService translationService = new QueryBuilderTranslationService(
            List.of((query, cluster, table) -> cluster.getRexBuilder().makeLiteral(true))
        );
        return new LogicalPlanDlsRewriter(
            translationService,
            mock(IndexNameExpressionResolver.class),
            ReadAccessPolicyProvider.unrestricted()
        );
    }
}
