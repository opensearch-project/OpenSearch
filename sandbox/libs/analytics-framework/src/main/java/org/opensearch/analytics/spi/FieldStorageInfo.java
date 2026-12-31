/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.analytics.spi;

import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexVisitorImpl;
import org.apache.calcite.sql.type.SqlTypeName;

import java.util.LinkedHashSet;
import java.util.List;

/**
 * Per-column storage metadata describing where doc values, indices and stored fields live.
 * Flows through the plan tree: each OpenSearchRelNode computes this for its
 * output columns from its input's metadata.
 *
 * @opensearch.internal
 */
public class FieldStorageInfo {

    private final String fieldName;
    private final String mappingType;
    private final FieldType fieldType;
    private final List<String> docValueFormats;
    private final List<String> indexFormats;
    private final List<String> storedFieldFormats;
    private final boolean derived;
    private final boolean masked;
    private final LinkedHashSet<String> dependsOnPhysicalCols;
    /**
     * Subfield to target for exact-match (term) predicates — e.g. a text field's keyword
     * multifield — or {@code null} when the field is queried directly. Resolved from the mapping.
     */
    private final String exactMatchSubfield;

    public FieldStorageInfo(
        String fieldName,
        String mappingType,
        FieldType fieldType,
        List<String> docValueFormats,
        List<String> indexFormats,
        List<String> storedFieldFormats,
        boolean derived
    ) {
        // Default: no physical-col dependencies. Physical fields aren't "derived from"
        // anything; derived fields' deps are supplied by the caller via the 8-arg ctor.
        this(
            fieldName,
            mappingType,
            fieldType,
            docValueFormats,
            indexFormats,
            storedFieldFormats,
            derived,
            new LinkedHashSet<>(),
            null,
            false
        );
    }

    /** Physical-field ctor with an explicit exact-match subfield name (or {@code null} if none). */
    public FieldStorageInfo(
        String fieldName,
        String mappingType,
        FieldType fieldType,
        List<String> docValueFormats,
        List<String> indexFormats,
        List<String> storedFieldFormats,
        boolean derived,
        String exactMatchSubfield
    ) {
        this(
            fieldName,
            mappingType,
            fieldType,
            docValueFormats,
            indexFormats,
            storedFieldFormats,
            derived,
            new LinkedHashSet<>(),
            exactMatchSubfield,
            false
        );
    }

    public FieldStorageInfo(
        String fieldName,
        String mappingType,
        FieldType fieldType,
        List<String> docValueFormats,
        List<String> indexFormats,
        List<String> storedFieldFormats,
        boolean derived,
        LinkedHashSet<String> dependsOnPhysicalCols
    ) {
        this(
            fieldName,
            mappingType,
            fieldType,
            docValueFormats,
            indexFormats,
            storedFieldFormats,
            derived,
            dependsOnPhysicalCols,
            null,
            false
        );
    }

    public FieldStorageInfo(
        String fieldName,
        String mappingType,
        FieldType fieldType,
        List<String> docValueFormats,
        List<String> indexFormats,
        List<String> storedFieldFormats,
        boolean derived,
        LinkedHashSet<String> dependsOnPhysicalCols,
        String exactMatchSubfield
    ) {
        this(
            fieldName,
            mappingType,
            fieldType,
            docValueFormats,
            indexFormats,
            storedFieldFormats,
            derived,
            dependsOnPhysicalCols,
            exactMatchSubfield,
            false
        );
    }

    public FieldStorageInfo(
        String fieldName,
        String mappingType,
        FieldType fieldType,
        List<String> docValueFormats,
        List<String> indexFormats,
        List<String> storedFieldFormats,
        boolean derived,
        LinkedHashSet<String> dependsOnPhysicalCols,
        String exactMatchSubfield,
        boolean masked
    ) {
        this.fieldName = fieldName;
        this.mappingType = mappingType;
        this.fieldType = fieldType;
        this.docValueFormats = docValueFormats;
        this.indexFormats = indexFormats;
        this.storedFieldFormats = storedFieldFormats;
        this.derived = derived;
        this.masked = masked;
        this.dependsOnPhysicalCols = dependsOnPhysicalCols;
        this.exactMatchSubfield = exactMatchSubfield;
    }

    /** Creates a derived column (agg result, expression) with no physical storage and no deps.
     *  FieldType inferred from SqlTypeName. Use {@link #derivedColumn(String, SqlTypeName, LinkedHashSet)}
     *  when the caller can supply the underlying physical-column dependencies. */
    public static FieldStorageInfo derivedColumn(String fieldName, SqlTypeName sqlTypeName) {
        return derivedColumn(fieldName, sqlTypeName, new LinkedHashSet<>());
    }

    /** Creates a derived column with explicit physical-column dependencies — the
     *  TableScan-level fields whose values flow into this column's computation, in
     *  first-appearance order. {@link LinkedHashSet} makes both the ordering invariant
     *  and the no-duplicates invariant explicit at the type level. */
    public static FieldStorageInfo derivedColumn(String fieldName, SqlTypeName sqlTypeName, LinkedHashSet<String> dependsOnPhysicalCols) {
        return new FieldStorageInfo(
            fieldName,
            sqlTypeName.getName(),
            FieldType.fromSqlTypeName(sqlTypeName),
            List.of(),
            List.of(),
            List.of(),
            true,
            dependsOnPhysicalCols
        );
    }

    public String getFieldName() {
        return fieldName;
    }

    /** Subfield to target for exact-match (term) predicates — e.g. a text field's {@code keyword}
     *  multifield — or {@code null} when the field is queried directly. */
    public String getExactMatchSubfield() {
        return exactMatchSubfield;
    }

    public String getMappingType() {
        return mappingType;
    }

    public FieldType getFieldType() {
        return fieldType;
    }

    /** Data formats holding doc values for this field (e.g. ["parquet"], ["parquet", "lucene"]). */
    public List<String> getDocValueFormats() {
        return docValueFormats;
    }

    /** Data formats holding an index for this field (e.g. ["lucene"], ["lucene", "tantivy"]). */
    public List<String> getIndexFormats() {
        return indexFormats;
    }

    /** True for computed columns (agg results, expressions) with no physical storage. */
    public boolean isDerived() {
        return derived;
    }

    /**
     * Whether the values of this physical field are transformed by the read-access policy of the request, for example
     * masked. The backends apply the transformation when they read the values, so all operators see the transformed
     * values. The planner uses the flag for the operations whose semantics differ for transformed fields, such as
     * conditions on them. Derived columns are never marked; their values are computed from the transformed values.
     */
    public boolean isMasked() {
        return masked;
    }

    /**
     * Names of the TableScan-level (physical) columns whose values flow into this column's
     * computation, in first-appearance order. Empty for physical columns (they aren't
     * "derived from" anything — their identity is their own field name) and for derived
     * columns with no physical inputs (e.g. {@code COUNT(*)}, pure-literal projects).
     * For other derived columns it is the union of underlying physical cols across the
     * expression / agg-call tree.
     *
     * <p>Used by the QTF rewriter to derive the fetch list off the topmost operator's FSI
     * without re-walking RexNodes from scratch. {@link LinkedHashSet} makes both the
     * ordering invariant and the no-duplicates invariant explicit at the type level.
     *
     * <p>TODO: today we use string field names because they stay stable across narrowed-scan
     * rewrites and (future) Join/Union plans where int ordinals across multiple TableScans
     * become ambiguous. For very large plans the per-FSI string set can become a memory
     * hotspot — consider switching to int ordinals (rooted to the originating TableScan's
     * rowType) when single-scan throughput dominates and stability across rewrites can be
     * traded off.
     */
    public LinkedHashSet<String> getDependsOnPhysicalCols() {
        return dependsOnPhysicalCols;
    }

    /**
     * Returns the first masked field, see {@link #isMasked()}, that {@code expression} references, or {@code null} if it
     * references none.
     *
     * @param inputFields the storage of the fields that the input references of {@code expression} point to
     */
    public static FieldStorageInfo maskedFieldReferencedBy(RexNode expression, List<FieldStorageInfo> inputFields) {
        FieldStorageInfo[] masked = { null };
        expression.accept(new RexVisitorImpl<Void>(true) {
            @Override
            public Void visitInputRef(RexInputRef inputRef) {
                FieldStorageInfo field = inputFields.get(inputRef.getIndex());
                if (masked[0] == null && field.isMasked()) {
                    masked[0] = field;
                }
                return null;
            }
        });
        return masked[0];
    }

    /**
     * Resolves a field by index from a fieldStorageInfos list, validating bounds and field type.
     * Throws if the index is out of bounds or the field type is unrecognized.
     */
    public static FieldStorageInfo resolve(List<FieldStorageInfo> fieldStorageInfos, int fieldIndex) {
        if (fieldIndex >= fieldStorageInfos.size()) {
            throw new IllegalStateException(
                "Field index [" + fieldIndex + "] out of bounds for fieldStorageInfos of size [" + fieldStorageInfos.size() + "]"
            );
        }
        FieldStorageInfo info = fieldStorageInfos.get(fieldIndex);
        if (info.getFieldType() == null) {
            throw new IllegalStateException(
                "Unrecognized field type [" + info.getMappingType() + "] for field [" + info.getFieldName() + "]"
            );
        }
        return info;
    }
}
