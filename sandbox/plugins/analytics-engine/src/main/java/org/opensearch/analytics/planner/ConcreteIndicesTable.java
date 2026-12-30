/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.analytics.planner;

import org.apache.calcite.plan.RelOptAbstractTable;
import org.apache.calcite.plan.RelOptTable;

/**
 * Table of a scan that {@link LogicalPlanDlsRewriter} restricted to some of the concrete indices of the original table
 * expression. Its name lists these concrete indices, so only they are read. It keeps the row type of the original
 * table, which is the union of the fields of all indices of the expression, because all branches of the rewritten scan
 * must have the same row type. Therefore, fields may be missing in the indices of this table.
 */
public final class ConcreteIndicesTable extends RelOptAbstractTable {

    private final RelOptTable originalTable;

    ConcreteIndicesTable(RelOptTable originalTable, String concreteIndexExpression) {
        super(originalTable.getRelOptSchema(), concreteIndexExpression, originalTable.getRowType());
        this.originalTable = originalTable;
    }

    /** The name of the original table expression, whose indices define the fields of this table. */
    public String originalTableName() {
        return originalTable.getQualifiedName().getLast();
    }

    @Override
    public double getRowCount() {
        return originalTable.getRowCount();
    }
}
