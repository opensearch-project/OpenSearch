/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.analytics.planner;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalUnion;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.opensearch.analytics.query.QueryBuilderTranslationService;
import org.opensearch.cluster.ClusterState;
import org.opensearch.index.query.MatchNoneQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.security.IndexReadAccessPolicy;
import org.opensearch.index.security.ReadAccessPolicyProvider;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class LogicalPlanDlsRewriterTests extends BasePlannerRulesTests {

    public void testReplacesWildcardWithConcreteIndicesAndAddsSharedRestriction() throws Exception {
        TableScan scan = stubScan(mockTable("logs-*", "tenant"));
        AtomicReference<QueryBuilder> translated = new AtomicReference<>();
        QueryBuilderTranslationService translationService = new QueryBuilderTranslationService(List.of((query, cluster, table) -> {
            translated.set(query);
            return cluster.getRexBuilder().makeLiteral(true);
        }));
        LogicalPlanDlsRewriter rewriter = rewriter(translationService);
        QueryBuilder restriction = QueryBuilders.termQuery("tenant", "blue");
        IndexReadAccessPolicy.DocumentLevel policy = policy(restrictedGroup(Set.of("logs-2025", "logs-2026"), restriction));

        RelNode result = rewriter.rewrite(scan, policy, Map.of("logs-*", List.of("logs-2025", "logs-2026")));

        assertTrue(result instanceof LogicalFilter);
        LogicalFilter filter = (LogicalFilter) result;
        assertEquals("logs-2025,logs-2026", tableName((TableScan) filter.getInput()));
        assertSame(restriction, translated.get());
    }

    public void testCreatesUnionForDifferentIndexGroups() throws Exception {
        TableScan scan = stubScan(mockTable("logs-*", "tenant"));
        List<QueryBuilder> translated = new ArrayList<>();
        QueryBuilderTranslationService translationService = new QueryBuilderTranslationService(List.of((query, cluster, table) -> {
            translated.add(query);
            return cluster.getRexBuilder().makeLiteral(true);
        }));
        QueryBuilder blue = QueryBuilders.termQuery("tenant", "blue");
        QueryBuilder green = QueryBuilders.termQuery("tenant", "green");
        IndexReadAccessPolicy.DocumentLevel policy = policy(
            restrictedGroup(List.of("logs-blue-1", "logs-blue-2"), blue),
            restrictedGroup(List.of("logs-green"), green),
            unrestrictedGroup(List.of("logs-public"))
        );

        RelNode result = rewriter(translationService).rewrite(
            scan,
            policy,
            Map.of("logs-*", List.of("logs-blue-1", "logs-blue-2", "logs-green", "logs-public"))
        );

        assertTrue(result instanceof LogicalUnion);
        LogicalUnion union = (LogicalUnion) result;
        assertTrue(union.all);
        assertEquals(3, union.getInputs().size());
        assertEquals("logs-blue-1,logs-blue-2", tableName((TableScan) ((LogicalFilter) union.getInput(0)).getInput()));
        assertEquals("logs-green", tableName((TableScan) ((LogicalFilter) union.getInput(1)).getInput()));
        assertEquals("logs-public", tableName((TableScan) union.getInput(2)));
        assertEquals(List.of(blue, green), translated);
    }

    public void testLeavesPlanUnchangedForUnrestrictedPolicy() throws Exception {
        TableScan scan = stubScan(mockTable("logs", "tenant"));
        QueryBuilderTranslationService translationService = new QueryBuilderTranslationService(List.of((query, cluster, table) -> {
            throw new AssertionError("translator must not be called");
        }));

        RelNode result = rewriter(translationService).rewrite(
            scan,
            IndexReadAccessPolicy.DocumentLevel.unrestricted(),
            Map.of("logs", List.of("logs"))
        );

        assertSame(scan, result);
    }

    public void testMatchNoneDoesNotRequireTranslatorProvider() throws Exception {
        TableScan scan = stubScan(mockTable("logs", "tenant"));
        LogicalPlanDlsRewriter rewriter = rewriter(new QueryBuilderTranslationService(List.of()));
        IndexReadAccessPolicy.DocumentLevel policy = policy(restrictedGroup(List.of("logs"), new MatchNoneQueryBuilder()));

        RelNode result = rewriter.rewrite(scan, policy, Map.of("logs", List.of("logs")));

        assertTrue(result instanceof LogicalFilter);
        LogicalFilter filter = (LogicalFilter) result;
        assertTrue(filter.getCondition().isAlwaysFalse());
    }

    public void testFailsWhenTranslatorProviderIsMissing() throws Exception {
        // A protected scan must fail rather than execute without its policy predicate.
        TableScan scan = stubScan(mockTable("logs", "tenant"));
        LogicalPlanDlsRewriter rewriter = rewriter(new QueryBuilderTranslationService(List.of()));
        IndexReadAccessPolicy.DocumentLevel policy = policy(restrictedGroup(List.of("logs"), QueryBuilders.termQuery("tenant", "blue")));

        AccessPolicyApplicationException exception = expectThrows(
            AccessPolicyApplicationException.class,
            () -> rewriter.rewrite(scan, policy, Map.of("logs", List.of("logs")))
        );
        assertEquals("Cannot translate the document-level restrictions of indices [logs]", exception.getMessage());
        assertEquals("No QueryBuilderTranslatorProvider is installed", exception.getCause().getMessage());
    }

    public void testFailsWhenPolicyCannotBeAssociatedWithScan() throws Exception {
        TableScan scan = stubScan(mockTable("logs", "tenant"));
        LogicalPlanDlsRewriter rewriter = rewriter(
            new QueryBuilderTranslationService(List.of((query, cluster, table) -> cluster.getRexBuilder().makeLiteral(true)))
        );
        IndexReadAccessPolicy.DocumentLevel policy = policy(restrictedGroup(List.of("logs", "other-index"), QueryBuilders.matchAllQuery()));

        AccessPolicyApplicationException exception = expectThrows(
            AccessPolicyApplicationException.class,
            () -> rewriter.rewrite(scan, policy, Map.of("logs", List.of("logs")))
        );
        assertTrue(exception.getMessage().contains("other-index"));
    }

    public void testFailsWhenPolicyDoesNotCoverResolvedIndex() throws Exception {
        TableScan scan = stubScan(mockTable("logs-*", "tenant"));
        LogicalPlanDlsRewriter rewriter = rewriter(
            new QueryBuilderTranslationService(List.of((query, cluster, table) -> cluster.getRexBuilder().makeLiteral(true)))
        );
        IndexReadAccessPolicy.DocumentLevel policy = policy(restrictedGroup(List.of("logs-blue"), QueryBuilders.matchAllQuery()));

        AccessPolicyApplicationException exception = expectThrows(
            AccessPolicyApplicationException.class,
            () -> rewriter.rewrite(scan, policy, Map.of("logs-*", List.of("logs-blue", "logs-green")))
        );
        assertTrue(exception.getMessage().contains("logs-green"));
    }

    public void testRewritesScanInsideRexSubQuery() throws Exception {
        ClusterState clusterState = SqlPlannerTestFixture.clusterStateWith(List.of("outer_index", "restricted_index"), intFields());
        RelNode plan = SqlPlannerTestFixture.parseSql(
            "SELECT * FROM outer_index WHERE EXISTS (SELECT 1 FROM restricted_index)",
            clusterState
        );
        QueryBuilder restriction = QueryBuilders.termQuery("status", "blue");
        QueryBuilderTranslationService translationService = new QueryBuilderTranslationService(
            List.of((query, cluster, table) -> cluster.getRexBuilder().makeLiteral(true))
        );
        IndexReadAccessPolicy.DocumentLevel policy = policy(
            unrestrictedGroup(List.of("outer-concrete")),
            restrictedGroup(List.of("restricted-concrete"), restriction)
        );

        assertEquals(List.of("outer_index", "restricted_index"), RelNodeUtils.extractTableExpressions(plan));

        RelNode result = rewriter(translationService).rewrite(
            plan,
            policy,
            Map.of("outer_index", List.of("outer-concrete"), "restricted_index", List.of("restricted-concrete"))
        );

        Set<String> rewrittenTables = new HashSet<>();
        collectTableNames(result, rewrittenTables);
        assertEquals(Set.of("outer-concrete", "restricted-concrete"), rewrittenTables);
        assertTrue(hasFilterDirectlyAboveScan(result, "restricted-concrete"));
    }

    public void testRewriteWithClusterStateReturnsPlanWithoutDocumentLevelRestrictions() throws Exception {
        ClusterState clusterState = SqlPlannerTestFixture.clusterStateWith(List.of("logs"), intFields());
        RelNode plan = SqlPlannerTestFixture.parseSql("SELECT * FROM logs", clusterState);
        ReadAccessPolicyProvider provider = mock(ReadAccessPolicyProvider.class);
        when(provider.hasAnyDocumentLevelAccessPolicyRestrictions()).thenReturn(false);

        RelNode result = new LogicalPlanDlsRewriter(new QueryBuilderTranslationService(List.of()), TEST_RESOLVER, provider).rewrite(
            plan,
            clusterState
        );

        assertSame(plan, result);
        verify(provider, never()).getDocumentLevelReadAccessPolicy(anyList());
    }

    public void testRewriteWithClusterStateResolvesTablesAndAppliesPolicyOfRequest() throws Exception {
        ClusterState clusterState = SqlPlannerTestFixture.clusterStateWith(List.of("logs"), intFields());
        RelNode plan = SqlPlannerTestFixture.parseSql("SELECT * FROM logs", clusterState);
        ReadAccessPolicyProvider provider = mock(ReadAccessPolicyProvider.class);
        when(provider.hasAnyDocumentLevelAccessPolicyRestrictions()).thenReturn(true);
        when(provider.getDocumentLevelReadAccessPolicy(List.of("logs"))).thenReturn(
            policy(restrictedGroup(List.of("logs"), QueryBuilders.termQuery("status", "blue")))
        );
        QueryBuilderTranslationService translationService = new QueryBuilderTranslationService(
            List.of((query, cluster, table) -> cluster.getRexBuilder().makeLiteral(true))
        );

        RelNode result = new LogicalPlanDlsRewriter(translationService, TEST_RESOLVER, provider).rewrite(plan, clusterState);

        assertTrue(hasFilterDirectlyAboveScan(result, "logs"));
    }

    private static LogicalPlanDlsRewriter rewriter(QueryBuilderTranslationService translationService) {
        return new LogicalPlanDlsRewriter(translationService, TEST_RESOLVER, ReadAccessPolicyProvider.unrestricted());
    }

    private static void collectTableNames(RelNode node, Set<String> tableNames) {
        if (node instanceof TableScan scan) {
            tableNames.add(tableName(scan));
        }
        for (RelNode input : node.getInputs()) {
            collectTableNames(input, tableNames);
        }
        node.accept(new RexShuttle() {
            @Override
            public RexNode visitSubQuery(RexSubQuery subQuery) {
                collectTableNames(subQuery.rel, tableNames);
                return super.visitSubQuery(subQuery);
            }
        });
    }

    private static boolean hasFilterDirectlyAboveScan(RelNode node, String expectedTableName) {
        if (node instanceof LogicalFilter filter
            && filter.getInput() instanceof TableScan scan
            && expectedTableName.equals(tableName(scan))) {
            return true;
        }
        for (RelNode input : node.getInputs()) {
            if (hasFilterDirectlyAboveScan(input, expectedTableName)) {
                return true;
            }
        }
        boolean[] found = { false };
        node.accept(new RexShuttle() {
            @Override
            public RexNode visitSubQuery(RexSubQuery subQuery) {
                found[0] = hasFilterDirectlyAboveScan(subQuery.rel, expectedTableName);
                return super.visitSubQuery(subQuery);
            }
        });
        return found[0];
    }

    private static String tableName(TableScan scan) {
        return scan.getTable().getQualifiedName().getLast();
    }

    private static IndexReadAccessPolicy.DocumentLevel policy(IndexReadAccessPolicy.DocumentLevel.IndexGroup... groups) {
        return new TestDocumentLevelPolicy(List.of(groups));
    }

    private static IndexReadAccessPolicy.DocumentLevel.IndexGroup restrictedGroup(Collection<String> concreteIndices, QueryBuilder query) {
        return new TestIndexGroup(Set.copyOf(concreteIndices), IndexReadAccessPolicy.DocumentLevel.Rule.of(query));
    }

    private static IndexReadAccessPolicy.DocumentLevel.IndexGroup unrestrictedGroup(Collection<String> concreteIndices) {
        return new TestIndexGroup(Set.copyOf(concreteIndices), IndexReadAccessPolicy.DocumentLevel.Rule.unrestricted());
    }

    private record TestDocumentLevelPolicy(List<IndexGroup> indexGroups) implements IndexReadAccessPolicy.DocumentLevel {
        @Override
        public boolean hasRestrictions() {
            return indexGroups.stream().anyMatch(group -> group.rule().hasRestrictions());
        }

        @Override
        public Set<String> coveredConcreteIndices() {
            Set<String> covered = new LinkedHashSet<>();
            indexGroups.forEach(group -> covered.addAll(group.concreteIndices()));
            return covered;
        }

        @Override
        public Rule ruleForIndex(String concreteIndex) {
            return indexGroups.stream().filter(group -> group.concreteIndices().contains(concreteIndex)).findFirst().orElseThrow().rule();
        }
    }

    private record TestIndexGroup(Set<String> concreteIndices, IndexReadAccessPolicy.DocumentLevel.Rule rule)
        implements
            IndexReadAccessPolicy.DocumentLevel.IndexGroup {
    }
}
