/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.analytics.planner;

import org.apache.calcite.rel.core.TableScan;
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
import org.opensearch.analytics.spi.DocumentLookupPlan;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.core.index.Index;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.engine.dataformat.DocumentInput;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.security.FieldValueTransformation;
import org.opensearch.index.security.IndexReadAccessPolicy;
import org.opensearch.index.security.ReadAccessPolicyProvider;
import org.opensearch.test.OpenSearchTestCase;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class DocumentLookupPlanBuilderTests extends OpenSearchTestCase {

    public void testBuildAddsRowIdPredicateAndLookupMetadata() {
        IndexReadAccessPolicy.Combined policy = IndexReadAccessPolicy.Combined.of(
            restrictedPolicy(QueryBuilders.matchAllQuery()),
            IndexReadAccessPolicy.FieldLevel.unrestricted(),
            IndexReadAccessPolicy.FieldValueTransformations.unrestricted()
        );

        DocumentLookupPlan result = new DocumentLookupPlanBuilder(contextProvider(), rewriter()).build(
            new Index("idx", "uuid"),
            17L,
            policy
        );

        assertTrue(result.plan() instanceof LogicalFilter);
        assertTrue(((LogicalFilter) result.plan()).getInput() instanceof LogicalFilter);
        assertTrue(result.plan().getRowType().getFieldNames().contains(DocumentInput.ROW_ID_FIELD));
        assertTrue(result.plan().getRowType().getFieldNames().contains("_seq_no"));
        assertTrue(result.plan().getRowType().getFieldNames().contains("_primary_term"));
        assertTrue(result.plan().getRowType().getFieldNames().contains("_version"));
        assertEquals("=($2, 17)", ((LogicalFilter) result.plan()).getCondition().toString());
        assertEquals(Map.of(), result.fieldValueTransformations());
    }

    public void testBuildWithFieldValueTransformationsOnly() {
        IndexReadAccessPolicy.FieldValueTransformations.Rule rule = mock(IndexReadAccessPolicy.FieldValueTransformations.Rule.class);
        when(rule.hasRestrictions()).thenReturn(true);
        when(rule.resolve(anyString())).thenReturn(FieldValueTransformation.none());
        when(rule.resolve("tenant")).thenReturn(HASH);
        IndexReadAccessPolicy.FieldValueTransformations transformations = mock(IndexReadAccessPolicy.FieldValueTransformations.class);
        when(transformations.ruleForIndex("idx")).thenReturn(rule);
        IndexReadAccessPolicy.Combined policy = IndexReadAccessPolicy.Combined.of(
            IndexReadAccessPolicy.DocumentLevel.unrestricted(),
            IndexReadAccessPolicy.FieldLevel.unrestricted(),
            transformations
        );

        DocumentLookupPlan result = new DocumentLookupPlanBuilder(contextProvider(), rewriter()).build(
            new Index("idx", "uuid"),
            17L,
            policy
        );

        // Without document-level restrictions, the row id filter is directly above the scan.
        assertTrue(((LogicalFilter) result.plan()).getInput() instanceof TableScan);
        assertEquals(Map.of("tenant", HASH), result.fieldValueTransformations());
    }

    public void testBuildFailsWithoutCauseIfPolicyCannotBeApplied() {
        IndexReadAccessPolicy.Combined policy = IndexReadAccessPolicy.Combined.of(
            restrictedPolicy(QueryBuilders.termQuery("tenant", "blue")),
            IndexReadAccessPolicy.FieldLevel.unrestricted(),
            IndexReadAccessPolicy.FieldValueTransformations.unrestricted()
        );
        DocumentLookupPlanBuilder builder = new DocumentLookupPlanBuilder(
            contextProvider(),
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

    private static final FieldValueTransformation HASH = new FieldValueTransformation.Hash(
        FieldValueTransformation.HashAlgorithm.SHA_256,
        new byte[0]
    );

    private static EngineContextProvider contextProvider() {
        ClusterState clusterState = SqlPlannerTestFixture.clusterStateWith(
            "idx",
            Map.of("tenant", Map.of("type", "keyword"), "value", Map.of("type", "integer"))
        );
        return () -> new QueryRequestContext(clusterState, schemaWithIndex());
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
