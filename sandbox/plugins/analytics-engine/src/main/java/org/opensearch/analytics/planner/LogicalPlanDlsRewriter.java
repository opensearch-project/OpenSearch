/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.analytics.planner;

import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.logical.LogicalUnion;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.opensearch.analytics.query.QueryBuilderTranslationService;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.index.security.IndexReadAccessPolicy;
import org.opensearch.index.security.ReadAccessPolicyProvider;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Adds document-level restrictions to a logical plan by putting a filter directly above each table scan of a
 * protected index.
 *
 * <p>The DLS rules of {@link IndexReadAccessPolicy} are OpenSearch queries ({@code QueryBuilder}). The
 * {@link QueryBuilderTranslationService} translates each rule into a Calcite predicate, which becomes the
 * filter. It supports the same queries as DSL search on the analytics engine. A rule it cannot translate
 * makes the rewrite fail with an {@link AccessPolicyApplicationException}; the rule is never skipped.
 *
 * <p>The table expression of each scan is replaced by the concrete indices it resolves to.
 * Indices sharing one policy group stay in one scan, avoiding unnecessary unions. For example:
 *
 * <pre>{@code
 * Plan:
 *   TableScan("logs-*")
 *
 * Policy:
 *   indices [logs-2025, logs-2026], DLS rule: tenant=blue
 *
 * Rewritten plan:
 *   Filter(tenant=blue, TableScan("logs-2025,logs-2026"))
 * }</pre>
 *
 * <p>Different policy groups cannot share one filter safely, so the scan becomes a UNION ALL of
 * independently protected branches. An unrestricted group gets no filter. For example:
 *
 * <pre>{@code
 * Plan:
 *   TableScan("logs-*")
 *
 * Policy:
 *   indices [logs-blue-1, logs-blue-2], DLS rule: tenant=blue
 *   indices [logs-green], DLS rule: tenant=green
 *   indices [logs-public], no DLS rule
 *
 * Rewritten plan:
 *   UnionAll(
 *     Filter(tenant=blue, TableScan("logs-blue-1,logs-blue-2")),
 *     Filter(tenant=green, TableScan("logs-green")),
 *     TableScan("logs-public")
 *   )
 * }</pre>
 */
public final class LogicalPlanDlsRewriter {

    private final QueryBuilderTranslationService translationService;
    private final IndexNameExpressionResolver indexNameExpressionResolver;
    private final ReadAccessPolicyProvider readAccessPolicyProvider;

    public LogicalPlanDlsRewriter(
        QueryBuilderTranslationService translationService,
        IndexNameExpressionResolver indexNameExpressionResolver,
        ReadAccessPolicyProvider readAccessPolicyProvider
    ) {
        this.translationService = translationService;
        this.indexNameExpressionResolver = indexNameExpressionResolver;
        this.readAccessPolicyProvider = readAccessPolicyProvider;
    }

    /**
     * Rewrites every scan of {@code logicalPlan} with the document-level policy of the current request. The table
     * expressions of the scans are resolved to concrete indices like the shard targets of the query, see
     * {@link IndexResolution}.
     *
     * @param logicalPlan the plan to rewrite; subqueries in {@link RexSubQuery} are rewritten as well
     * @param clusterState the cluster state to resolve the table expressions with
     * @return the rewritten plan, or {@code logicalPlan} itself if the request has no document-level restrictions
     * @throws AccessPolicyApplicationException if the policy cannot be applied, see
     *     {@link #rewrite(RelNode, IndexReadAccessPolicy.DocumentLevel, Map)}
     */
    public RelNode rewrite(RelNode logicalPlan, ClusterState clusterState) throws AccessPolicyApplicationException {
        if (readAccessPolicyProvider.hasAnyDocumentLevelAccessPolicyRestrictions() == false) {
            return logicalPlan;
        }
        Map<String, List<String>> concreteIndicesByTable = new LinkedHashMap<>();
        for (String tableExpression : RelNodeUtils.extractTableExpressions(logicalPlan)) {
            concreteIndicesByTable.put(
                tableExpression,
                IndexResolution.resolve(tableExpression, clusterState, indexNameExpressionResolver).concreteIndexNames()
            );
        }
        List<String> concreteIndices = concreteIndicesByTable.values().stream().flatMap(List::stream).distinct().toList();
        return rewrite(logicalPlan, readAccessPolicyProvider.getDocumentLevelReadAccessPolicy(concreteIndices), concreteIndicesByTable);
    }

    /**
     * Rewrites every scan of {@code logicalPlan} as described in the class documentation and verifies that the
     * plan and the policy cover the same indices.
     *
     * @param logicalPlan the plan to rewrite; subqueries in {@link RexSubQuery} are rewritten as well
     * @param policy the document-level policy of the request
     * @param concreteIndicesByTable the concrete indices of each table expression in the plan, keyed by the table
     *     name of its scan
     * @return the rewritten plan, or {@code logicalPlan} itself if the policy has no restrictions
     * @throws AccessPolicyApplicationException if a DLS rule cannot be translated, if a scan has no concrete indices,
     *     if a concrete index of a scan is not covered by the policy, or if an index of the policy belongs to no scan
     */
    public RelNode rewrite(
        RelNode logicalPlan,
        IndexReadAccessPolicy.DocumentLevel policy,
        Map<String, List<String>> concreteIndicesByTable
    ) throws AccessPolicyApplicationException {
        if (policy.hasRestrictions() == false) {
            return logicalPlan;
        }

        Set<String> associatedPolicyIndices = new HashSet<>();
        class DlsPlanShuttle extends RelHomogeneousShuttle {
            @Override
            public RelNode visit(RelNode node) {
                RelNode rewrittenNode = super.visit(node);
                // Calcite stores a subquery's relational plan in RexSubQuery rather than in
                // RelNode.getInputs(). Rewrite it before PlannerImpl lowers the subquery to joins.
                return rewrittenNode.accept(new RexShuttle() {
                    @Override
                    public RexNode visitSubQuery(RexSubQuery subQuery) {
                        RexSubQuery rewrittenSubQuery = (RexSubQuery) super.visitSubQuery(subQuery);
                        RelNode rewrittenSubQueryPlan = rewrittenSubQuery.rel.accept(DlsPlanShuttle.this);
                        return rewrittenSubQueryPlan == rewrittenSubQuery.rel
                            ? rewrittenSubQuery
                            : rewrittenSubQuery.clone(rewrittenSubQueryPlan);
                    }
                });
            }

            @Override
            public RelNode visit(TableScan scan) {
                String tableName = scan.getTable().getQualifiedName().getLast();
                List<String> concreteIndices = concreteIndicesByTable.get(tableName);
                if (concreteIndices == null || concreteIndices.isEmpty()) {
                    throw new ShuttleFailure(
                        new AccessPolicyApplicationException("No authorized concrete indices were resolved for table [" + tableName + "]")
                    );
                }

                List<RelNode> branches = new ArrayList<>();
                Set<String> indicesRewrittenForScan = new HashSet<>();
                for (IndexReadAccessPolicy.DocumentLevel.IndexGroup group : policy.indexGroups()) {
                    List<String> branchIndices = intersection(concreteIndices, group.concreteIndices());
                    if (branchIndices.isEmpty()) {
                        continue;
                    }

                    TableScan concreteScan = replaceTableName(scan, String.join(",", branchIndices));
                    RelNode branch = concreteScan;
                    if (group.rule().hasRestrictions()) {
                        RexNode predicate;
                        try {
                            predicate = translationService.translate(
                                group.rule().query(),
                                concreteScan.getCluster(),
                                concreteScan.getTable()
                            );
                        } catch (RuntimeException e) {
                            throw new ShuttleFailure(
                                new AccessPolicyApplicationException(
                                    "Cannot translate the document-level restrictions of indices " + branchIndices,
                                    e
                                )
                            );
                        }
                        branch = LogicalFilter.create(concreteScan, predicate);
                    }
                    branches.add(branch);
                    indicesRewrittenForScan.addAll(branchIndices);
                    associatedPolicyIndices.addAll(branchIndices);
                }

                if (indicesRewrittenForScan.containsAll(concreteIndices) == false) {
                    Set<String> missing = new HashSet<>(concreteIndices);
                    missing.removeAll(indicesRewrittenForScan);
                    throw new ShuttleFailure(
                        new AccessPolicyApplicationException(
                            "Read-access policy does not cover concrete indices " + missing + " for table [" + tableName + "]"
                        )
                    );
                }
                if (branches.size() == 1) {
                    return branches.getFirst();
                }
                return LogicalUnion.create(branches, true);
            }
        }
        RelNode rewritten;
        try {
            rewritten = logicalPlan.accept(new DlsPlanShuttle());
        } catch (ShuttleFailure e) {
            throw e.getCause();
        }

        if (associatedPolicyIndices.containsAll(policy.coveredConcreteIndices()) == false) {
            Set<String> missing = new HashSet<>(policy.coveredConcreteIndices());
            missing.removeAll(associatedPolicyIndices);
            throw new AccessPolicyApplicationException("DLS policy indices could not be associated with table scans: " + missing);
        }
        return rewritten;
    }

    /** Carries an {@link AccessPolicyApplicationException} out of the shuttle, whose methods cannot throw checked exceptions. */
    private static final class ShuttleFailure extends RuntimeException {
        private ShuttleFailure(AccessPolicyApplicationException cause) {
            super(cause);
        }

        @Override
        public synchronized AccessPolicyApplicationException getCause() {
            return (AccessPolicyApplicationException) super.getCause();
        }
    }

    private static List<String> intersection(List<String> concreteIndices, Collection<String> groupIndices) {
        return concreteIndices.stream().filter(groupIndices::contains).toList();
    }

    private static TableScan replaceTableName(TableScan scan, String concreteIndexExpression) {
        RelOptTable table = new ConcreteIndicesTable(scan.getTable(), concreteIndexExpression);
        return new LogicalTableScan(scan.getCluster(), scan.getTraitSet(), scan.getHints(), table);
    }
}
