/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.security;

import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.index.query.QueryBuilder;

import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Effective read-access restrictions of a read request for a set of concrete indices.
 *
 * <p>Policy types:
 * <ul>
 *   <li>{@link DocumentLevel}: which documents of an index may be read.</li>
 *   <li>{@link FieldLevel}: which fields of an index may be read.</li>
 *   <li>{@link FieldValueTransformations}: how the values of fields of an index are transformed, for example masked.</li>
 *   <li>{@link Combined}: the policies of all types for the same indices.</li>
 * </ul>
 *
 * <p>A policy returned by a {@link ReadAccessPolicyProvider}:
 * <ul>
 *   <li>covers all concrete indices it was requested for;</li>
 *   <li>retains any request-specific authorization information it needs;</li>
 *   <li>does not depend on the calling thread's context, so it can be used later on another thread during the
 *       same request. However, it must not be reused across different users.</li>
 * </ul>
 *
 * <p>Restrictions may be computed when the policy is created or when its methods are called.
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public interface IndexReadAccessPolicy {

    /** Returns whether at least one covered concrete index is restricted. */
    boolean hasRestrictions();

    /**
     * Returns the names of the concrete indices that are covered by this instance. A policy without restrictions,
     * such as an {@code unrestricted()} policy, may cover no index.
     */
    Set<String> coveredConcreteIndices();

    /**
     * Effective document-level read restrictions, grouped by concrete indices that share the same restrictions.
     *
     * @opensearch.experimental
     */
    @ExperimentalApi
    interface DocumentLevel extends IndexReadAccessPolicy {

        /** Returns an unrestricted document-level policy. */
        static DocumentLevel unrestricted() {
            return UnrestrictedDocumentLevelReadAccessPolicy.INSTANCE;
        }

        /**
         * The documents that may be read from a concrete index.
         *
         * @opensearch.experimental
         */
        @ExperimentalApi
        interface Rule {

            /** Returns a rule that allows every document. */
            static Rule unrestricted() {
                return UnrestrictedDocumentLevelRule.INSTANCE;
            }

            /** Returns a rule that allows the documents matching {@code query}. */
            static Rule of(QueryBuilder query) {
                return new QueryDocumentLevelRule(Objects.requireNonNull(query, "query must not be null"));
            }

            /** Returns whether only some documents may be read. */
            boolean hasRestrictions();

            /**
             * Returns the query that documents must match to be read. An unrestricted rule returns a
             * {@code match_all} query.
             */
            QueryBuilder query();
        }

        /**
         * Restrictions that are shared by a set of concrete indices. This is useful for multi-index reads and avoids
         * splitting up queries into huge unions.
         *
         * @opensearch.experimental
         */
        @ExperimentalApi
        interface IndexGroup {
            Set<String> concreteIndices();

            Rule rule();
        }

        /**
         * Returns just the rule for one concrete index. Implementations may reject a concrete index that is not
         * covered by this instance, so that it cannot be read without its restrictions.
         */
        Rule ruleForIndex(String concreteIndex);

        /**
         * Returns all index groups in this policy. The union of groups is guaranteed to cover all indices listed in
         * coveredConcreteIndices(), no matter whether there are restrictions or not.
         */
        Collection<IndexGroup> indexGroups();
    }

    /**
     * Effective field-level read restrictions, grouped by concrete indices that share the same restrictions.
     *
     * <p>Field-level restrictions apply to the values returned to the caller. For document-level restrictions of the
     * same request that refer to hidden fields, see {@link ReadAccessPolicyProvider}.
     *
     * @opensearch.experimental
     */
    @ExperimentalApi
    interface FieldLevel extends IndexReadAccessPolicy {

        /** Returns a field-level policy that allows every field of every index and covers no index. */
        static FieldLevel unrestricted() {
            return UnrestrictedFieldLevelReadAccessPolicy.INSTANCE;
        }

        /**
         * The fields that may be read from a concrete index.
         *
         * @opensearch.experimental
         */
        @ExperimentalApi
        interface Rule {

            /** Returns a rule that allows every field. */
            static Rule unrestricted() {
                return UnrestrictedFieldLevelRule.INSTANCE;
            }

            /**
             * Returns a rule that allows the fields accepted by {@code fieldAllowed}; see {@link #isFieldAllowed(String)}
             * for the field names it receives.
             */
            static Rule of(Predicate<String> fieldAllowed) {
                return new PredicateFieldLevelRule(Objects.requireNonNull(fieldAllowed, "fieldAllowed must not be null"));
            }

            /** Returns whether at least one field is hidden. */
            boolean hasRestrictions();

            /**
             * Returns whether the value of {@code field} may be returned.
             *
             * <ul>
             *   <li>{@code field} is a fully qualified field name that uses dots for object paths, for example
             *       {@code a.b.c}.</li>
             *   <li>Whether a field inside an object is allowed when a rule names the object itself is up to the
             *       provider.</li>
             *   <li>Metadata fields such as {@code _id} are not specially treated by this method, as the
             *       different indices might be actually using different metadata fields. Thus, it is the
             *       responsibility of the client of this API to properly exempt essential metadata fields.</li>
             * </ul>
             */
            boolean isFieldAllowed(String field);
        }

        /**
         * Restrictions that are shared by a set of concrete indices.
         *
         * @opensearch.experimental
         */
        @ExperimentalApi
        interface IndexGroup {
            Set<String> concreteIndices();

            Rule rule();
        }

        /**
         * Returns just the rule for one concrete index. Implementations may reject a concrete index that is not
         * covered by this instance, so that it cannot be read without its restrictions.
         */
        Rule ruleForIndex(String concreteIndex);

        /**
         * Returns all index groups in this policy. The union of groups is guaranteed to cover all indices listed in
         * coveredConcreteIndices(), no matter whether there are restrictions or not.
         */
        Collection<IndexGroup> indexGroups();
    }

    /**
     * Effective field-value transformations, such as field masking, grouped by concrete indices that share the same
     * transformations.
     *
     * <p>A transformed value replaces the stored value for the caller and for all query operators, such as filters,
     * sorts and aggregations.
     *
     * @opensearch.experimental
     */
    @ExperimentalApi
    interface FieldValueTransformations extends IndexReadAccessPolicy {

        /** Returns a policy that transforms no field of any index and covers no index. */
        static FieldValueTransformations unrestricted() {
            return UnrestrictedFieldValueTransformations.INSTANCE;
        }

        /**
         * The field-value transformations of a concrete index.
         *
         * @opensearch.experimental
         */
        @ExperimentalApi
        interface Rule {

            /** Returns a rule that transforms no field. */
            static Rule unrestricted() {
                return UnrestrictedFieldValueTransformationRule.INSTANCE;
            }

            /** Returns whether the values of at least one field are transformed. */
            boolean hasRestrictions();

            /**
             * Resolves the transformation for a fully qualified mapped leaf field, including any dotted object path.
             * Returns {@link FieldValueTransformation.None} when the field is not transformed.
             */
            FieldValueTransformation resolve(String mappedLeafField);

            /**
             * Resolves every supplied fully qualified mapped leaf field.
             *
             * <ul>
             *   <li>The result contains exactly the fields in {@code mappedLeafFields}, including untransformed fields
             *       with a {@link FieldValueTransformation.None} value.</li>
             *   <li>Each value is non-null and represents the same transformation as {@link #resolve(String)} for that
             *       field.</li>
             *   <li>The returned map may be backed by the supplied set, which must not be modified while the map is in
             *       use.</li>
             * </ul>
             */
            Map<String, FieldValueTransformation> resolve(Set<String> mappedLeafFields);
        }

        /**
         * Transformations that are shared by a set of concrete indices.
         *
         * @opensearch.experimental
         */
        @ExperimentalApi
        interface IndexGroup {
            Set<String> concreteIndices();

            Rule rule();
        }

        /**
         * Returns just the rule for one concrete index. Implementations may reject a concrete index that is not
         * covered by this instance, so that it cannot be read without its transformations.
         */
        Rule ruleForIndex(String concreteIndex);

        /**
         * Returns all index groups in this policy. The union of groups is guaranteed to cover all indices listed in
         * coveredConcreteIndices(), no matter whether there are restrictions or not.
         */
        Collection<IndexGroup> indexGroups();
    }

    /**
     * The policies of all types for the same concrete indices.
     *
     * <p>Every contained policy with restrictions must cover the same concrete indices. Policies without
     * restrictions, such as the {@code unrestricted()} policies, are exempt from this check.
     *
     * @opensearch.experimental
     */
    @ExperimentalApi
    final class Combined implements IndexReadAccessPolicy {

        private static final Combined UNRESTRICTED = new Combined(
            DocumentLevel.unrestricted(),
            FieldLevel.unrestricted(),
            FieldValueTransformations.unrestricted()
        );

        private final DocumentLevel documentLevel;
        private final FieldLevel fieldLevel;
        private final FieldValueTransformations fieldValueTransformations;
        private final Set<String> coveredConcreteIndices;

        private Combined(DocumentLevel documentLevel, FieldLevel fieldLevel, FieldValueTransformations fieldValueTransformations) {
            this.documentLevel = documentLevel;
            this.fieldLevel = fieldLevel;
            this.fieldValueTransformations = fieldValueTransformations;
            this.coveredConcreteIndices = coveredConcreteIndices(List.of(documentLevel, fieldLevel, fieldValueTransformations));
        }

        /** Returns combined policies without any restrictions. */
        public static Combined unrestricted() {
            return UNRESTRICTED;
        }

        /**
         * Returns the combination of the given policies.
         *
         * @throws IllegalArgumentException if policies with restrictions cover different concrete indices
         */
        public static Combined of(DocumentLevel documentLevel, FieldLevel fieldLevel, FieldValueTransformations fieldValueTransformations) {
            return new Combined(documentLevel, fieldLevel, fieldValueTransformations);
        }

        /** Returns the document-level policy. */
        public DocumentLevel documentLevel() {
            return documentLevel;
        }

        /** Returns the field-level policy. */
        public FieldLevel fieldLevel() {
            return fieldLevel;
        }

        /** Returns the field-value transformation policy. */
        public FieldValueTransformations fieldValueTransformations() {
            return fieldValueTransformations;
        }

        /**
         * Returns whether any of the contained policies restricts the read.
         *
         * <p>If so, shortcuts that return unfiltered data, such as realtime reads from the translog, must not be used.
         */
        @Override
        public boolean hasRestrictions() {
            return documentLevel.hasRestrictions() || fieldLevel.hasRestrictions() || fieldValueTransformations.hasRestrictions();
        }

        /**
         * Returns the concrete indices covered by the contained policies with restrictions, or the union of the
         * indices covered by all contained policies if none has restrictions.
         */
        @Override
        public Set<String> coveredConcreteIndices() {
            return coveredConcreteIndices;
        }

        @Override
        public String toString() {
            return "IndexReadAccessPolicy.Combined{documentLevel="
                + documentLevel
                + ", fieldLevel="
                + fieldLevel
                + ", fieldValueTransformations="
                + fieldValueTransformations
                + "}";
        }

        private static Set<String> coveredConcreteIndices(List<IndexReadAccessPolicy> policies) {
            Set<String> restrictedIndices = null;
            Set<String> allIndices = new LinkedHashSet<>();
            for (IndexReadAccessPolicy policy : policies) {
                allIndices.addAll(policy.coveredConcreteIndices());
                if (policy.hasRestrictions() == false) {
                    continue;
                }
                if (restrictedIndices == null) {
                    restrictedIndices = policy.coveredConcreteIndices();
                } else if (restrictedIndices.equals(policy.coveredConcreteIndices()) == false) {
                    throw new IllegalArgumentException(
                        "Read-access policies cover different concrete indices: "
                            + restrictedIndices
                            + " and "
                            + policy.coveredConcreteIndices()
                    );
                }
            }
            return Set.copyOf(restrictedIndices != null ? restrictedIndices : allIndices);
        }
    }
}

final class UnrestrictedDocumentLevelReadAccessPolicy implements IndexReadAccessPolicy.DocumentLevel {
    static final IndexReadAccessPolicy.DocumentLevel INSTANCE = new UnrestrictedDocumentLevelReadAccessPolicy();

    private UnrestrictedDocumentLevelReadAccessPolicy() {}

    @Override
    public boolean hasRestrictions() {
        return false;
    }

    @Override
    public Set<String> coveredConcreteIndices() {
        return Set.of();
    }

    @Override
    public Rule ruleForIndex(String concreteIndex) {
        return Rule.unrestricted();
    }

    @Override
    public Collection<IndexGroup> indexGroups() {
        return List.of();
    }
}

final class UnrestrictedDocumentLevelRule implements IndexReadAccessPolicy.DocumentLevel.Rule {
    static final IndexReadAccessPolicy.DocumentLevel.Rule INSTANCE = new UnrestrictedDocumentLevelRule();

    private UnrestrictedDocumentLevelRule() {}

    @Override
    public boolean hasRestrictions() {
        return false;
    }

    @Override
    public QueryBuilder query() {
        return new MatchAllQueryBuilder();
    }

    @Override
    public String toString() {
        return "unrestricted";
    }
}

record QueryDocumentLevelRule(QueryBuilder query) implements IndexReadAccessPolicy.DocumentLevel.Rule {
    @Override
    public boolean hasRestrictions() {
        return true;
    }
}

final class UnrestrictedFieldLevelReadAccessPolicy implements IndexReadAccessPolicy.FieldLevel {
    static final IndexReadAccessPolicy.FieldLevel INSTANCE = new UnrestrictedFieldLevelReadAccessPolicy();

    private UnrestrictedFieldLevelReadAccessPolicy() {}

    @Override
    public boolean hasRestrictions() {
        return false;
    }

    @Override
    public Set<String> coveredConcreteIndices() {
        return Set.of();
    }

    @Override
    public Rule ruleForIndex(String concreteIndex) {
        return Rule.unrestricted();
    }

    @Override
    public Collection<IndexGroup> indexGroups() {
        return List.of();
    }
}

final class UnrestrictedFieldLevelRule implements IndexReadAccessPolicy.FieldLevel.Rule {
    static final IndexReadAccessPolicy.FieldLevel.Rule INSTANCE = new UnrestrictedFieldLevelRule();

    private UnrestrictedFieldLevelRule() {}

    @Override
    public boolean hasRestrictions() {
        return false;
    }

    @Override
    public boolean isFieldAllowed(String field) {
        return true;
    }

    @Override
    public String toString() {
        return "unrestricted";
    }
}

record PredicateFieldLevelRule(Predicate<String> fieldAllowed) implements IndexReadAccessPolicy.FieldLevel.Rule {
    @Override
    public boolean hasRestrictions() {
        return true;
    }

    @Override
    public boolean isFieldAllowed(String field) {
        return fieldAllowed.test(field);
    }
}

final class UnrestrictedFieldValueTransformations implements IndexReadAccessPolicy.FieldValueTransformations {
    static final IndexReadAccessPolicy.FieldValueTransformations INSTANCE = new UnrestrictedFieldValueTransformations();

    private UnrestrictedFieldValueTransformations() {}

    @Override
    public boolean hasRestrictions() {
        return false;
    }

    @Override
    public Set<String> coveredConcreteIndices() {
        return Set.of();
    }

    @Override
    public Rule ruleForIndex(String concreteIndex) {
        return Rule.unrestricted();
    }

    @Override
    public Collection<IndexGroup> indexGroups() {
        return List.of();
    }
}

final class UnrestrictedFieldValueTransformationRule implements IndexReadAccessPolicy.FieldValueTransformations.Rule {
    static final IndexReadAccessPolicy.FieldValueTransformations.Rule INSTANCE = new UnrestrictedFieldValueTransformationRule();

    private UnrestrictedFieldValueTransformationRule() {}

    @Override
    public boolean hasRestrictions() {
        return false;
    }

    @Override
    public FieldValueTransformation resolve(String mappedLeafField) {
        return FieldValueTransformation.none();
    }

    @Override
    public Map<String, FieldValueTransformation> resolve(Set<String> mappedLeafFields) {
        return new AbstractMap<>() {
            @Override
            public Set<Entry<String, FieldValueTransformation>> entrySet() {
                return new AbstractSet<>() {
                    @Override
                    public Iterator<Entry<String, FieldValueTransformation>> iterator() {
                        Iterator<String> fields = mappedLeafFields.iterator();
                        return new Iterator<>() {
                            @Override
                            public boolean hasNext() {
                                return fields.hasNext();
                            }

                            @Override
                            public Entry<String, FieldValueTransformation> next() {
                                return Map.entry(fields.next(), FieldValueTransformation.none());
                            }
                        };
                    }

                    @Override
                    public int size() {
                        return mappedLeafFields.size();
                    }
                };
            }

            @Override
            public FieldValueTransformation get(Object key) {
                return mappedLeafFields.contains(key) ? FieldValueTransformation.none() : null;
            }

            @Override
            public boolean containsKey(Object key) {
                return mappedLeafFields.contains(key);
            }

            @Override
            public int size() {
                return mappedLeafFields.size();
            }
        };
    }

    @Override
    public String toString() {
        return "unrestricted";
    }
}
