/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.analytics.planner;

import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.plan.RelOptAbstractTable;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgramBuilder;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.Table;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.OpenSearchException;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.analytics.EngineContextProvider;
import org.opensearch.analytics.QueryRequestContext;
import org.opensearch.analytics.spi.DocumentLookupPlan;
import org.opensearch.core.index.Index;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.engine.dataformat.DocumentInput;
import org.opensearch.index.security.IndexReadAccessPolicy;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

/**
 * Builds the {@link DocumentLookupPlan} for a GET or MGET of a single document with document-level restrictions or field
 * value transformations, such as field masking.
 *
 * <p>The Lucene index has already resolved the document's {@code _id} to its row id. The plan reads this row only if
 * it matches the DLS rule of the index. For example:
 *
 * <pre>{@code
 * Index:
 *   logs, fields tenant and value
 *
 * Policy:
 *   indices [logs], DLS rule: tenant=blue
 *
 * Plan for row id 17:
 *   Filter(__row_id__ = 17,
 *     Filter(tenant = 'blue',
 *       TableScan("logs", fields: tenant, value, __row_id__, _seq_no, _primary_term, _version, _id)))
 * }</pre>
 *
 * <ul>
 *   <li>The scan has the fields of the index's analytics table plus the row id and the document metadata that the
 *       GET response needs. The metadata fields are only added if the table does not already contain them.</li>
 *   <li>The inner filter is the DLS rule, added by {@link LogicalPlanDlsRewriter}.</li>
 *   <li>The outer filter selects the row.</li>
 * </ul>
 *
 * <p>If the row does not match the DLS rule, the plan produces no row and the document is returned as not found.
 * Without DLS rule, there is no inner filter.
 *
 * <p>The field value transformations are not part of the logical plan. The {@link DocumentLookupPlan} carries them
 * separately, and the backend applies them to the values it reads, as it does for the scans of queries.
 */
public final class DocumentLookupPlanBuilder {

    private static final Logger LOGGER = LogManager.getLogger(DocumentLookupPlanBuilder.class);

    private final EngineContextProvider contextProvider;
    private final LogicalPlanDlsRewriter dlsRewriter;

    public DocumentLookupPlanBuilder(EngineContextProvider contextProvider, LogicalPlanDlsRewriter dlsRewriter) {
        this.contextProvider = contextProvider;
        this.dlsRewriter = dlsRewriter;
    }

    /**
     * Builds the plan described in the class documentation. Missing policy coverage fails closed in the DLS rewriter.
     *
     * @param index the index of the document
     * @param rowId the row id of the document, resolved by the Lucene index
     * @param policy the read-access policy of the get
     */
    public DocumentLookupPlan build(Index index, long rowId, IndexReadAccessPolicy.Combined policy) {
        RelDataTypeFactory typeFactory = new JavaTypeFactoryImpl();
        RelOptCluster cluster = RelOptCluster.create(new HepPlanner(new HepProgramBuilder().build()), new RexBuilder(typeFactory));
        QueryRequestContext context = contextProvider.getContext();
        SchemaPlus schema = context.schema();
        Table schemaTable = schema.getTable(index.getName());
        if (schemaTable == null) {
            throw new OpenSearchException("No analytics table exists for index [" + index.getName() + "]");
        }

        RelDataType rowType = withLookupMetadata(schemaTable.getRowType(typeFactory), typeFactory);
        LogicalTableScan scan = LogicalTableScan.create(cluster, new LookupTable(index.getName(), rowType), List.of());
        RelNode dlsPlan;
        try {
            dlsPlan = dlsRewriter.rewrite(scan, policy.documentLevel(), Map.of(index.getName(), List.of(index.getName())));
        } catch (AccessPolicyApplicationException e) {
            // The exception can contain details of the policy, such as its rules or field names, which the user must
            // not see. Therefore, it is only logged and not passed on as cause.
            LOGGER.warn("Cannot apply the document-level read access policy of index [" + index.getName() + "]", e);
            throw new OpenSearchStatusException(
                "The document-level read access policy cannot be applied by the analytics engine",
                RestStatus.FORBIDDEN
            );
        }

        int rowIdField = dlsPlan.getRowType().getFieldNames().indexOf(DocumentInput.ROW_ID_FIELD);
        if (rowIdField < 0) {
            throw new OpenSearchException("Document lookup plan does not expose [" + DocumentInput.ROW_ID_FIELD + "]");
        }
        RexBuilder rexBuilder = cluster.getRexBuilder();
        RexNode rowIdPredicate = rexBuilder.makeCall(
            SqlStdOperatorTable.EQUALS,
            rexBuilder.makeInputRef(dlsPlan, rowIdField),
            rexBuilder.makeExactLiteral(BigDecimal.valueOf(rowId), typeFactory.createSqlType(SqlTypeName.BIGINT))
        );
        return new DocumentLookupPlan(
            LogicalFilter.create(dlsPlan, rowIdPredicate),
            FieldStorageResolver.fieldValueTransformations(
                context.clusterState().metadata().index(index.getName()),
                policy.fieldValueTransformations().ruleForIndex(index.getName())
            )
        );
    }

    private static RelDataType withLookupMetadata(RelDataType mappedType, RelDataTypeFactory typeFactory) {
        RelDataTypeFactory.Builder builder = typeFactory.builder();
        mappedType.getFieldList().forEach(field -> builder.add(field.getName(), field.getType()));
        addIfMissing(builder, mappedType, DocumentInput.ROW_ID_FIELD, SqlTypeName.BIGINT, typeFactory);
        addIfMissing(builder, mappedType, "_seq_no", SqlTypeName.BIGINT, typeFactory);
        addIfMissing(builder, mappedType, "_primary_term", SqlTypeName.BIGINT, typeFactory);
        addIfMissing(builder, mappedType, "_version", SqlTypeName.BIGINT, typeFactory);
        addIfMissing(builder, mappedType, "_id", SqlTypeName.VARBINARY, typeFactory);
        return builder.build();
    }

    private static void addIfMissing(
        RelDataTypeFactory.Builder builder,
        RelDataType rowType,
        String field,
        SqlTypeName type,
        RelDataTypeFactory typeFactory
    ) {
        if (rowType.getField(field, true, false) == null) {
            builder.add(field, typeFactory.createSqlType(type));
        }
    }

    private static final class LookupTable extends RelOptAbstractTable {
        private LookupTable(String indexName, RelDataType rowType) {
            super(null, indexName, rowType);
        }
    }
}
