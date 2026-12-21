/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.security;

import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Set;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class IndexReadAccessPolicyTests extends OpenSearchTestCase {

    public void testUnrestrictedPoliciesCoverNoIndex() {
        assertFalse(IndexReadAccessPolicy.DocumentLevel.unrestricted().hasRestrictions());
        assertEquals(Set.of(), IndexReadAccessPolicy.DocumentLevel.unrestricted().coveredConcreteIndices());
        assertSame(
            IndexReadAccessPolicy.DocumentLevel.Rule.unrestricted(),
            IndexReadAccessPolicy.DocumentLevel.unrestricted().ruleForIndex("logs")
        );
        assertFalse(IndexReadAccessPolicy.FieldLevel.unrestricted().hasRestrictions());
        assertEquals(Set.of(), IndexReadAccessPolicy.FieldLevel.unrestricted().coveredConcreteIndices());
        assertSame(
            IndexReadAccessPolicy.FieldLevel.Rule.unrestricted(),
            IndexReadAccessPolicy.FieldLevel.unrestricted().ruleForIndex("logs")
        );
    }

    public void testDocumentLevelRules() {
        QueryBuilder query = QueryBuilders.termQuery("tenant", "blue");
        IndexReadAccessPolicy.DocumentLevel.Rule rule = IndexReadAccessPolicy.DocumentLevel.Rule.of(query);

        assertTrue(rule.hasRestrictions());
        assertSame(query, rule.query());
        assertEquals(rule, IndexReadAccessPolicy.DocumentLevel.Rule.of(QueryBuilders.termQuery("tenant", "blue")));
        assertFalse(IndexReadAccessPolicy.DocumentLevel.Rule.unrestricted().hasRestrictions());
        assertTrue(IndexReadAccessPolicy.DocumentLevel.Rule.unrestricted().query() instanceof MatchAllQueryBuilder);
        expectThrows(NullPointerException.class, () -> IndexReadAccessPolicy.DocumentLevel.Rule.of(null));
    }

    public void testFieldLevelRules() {
        IndexReadAccessPolicy.FieldLevel.Rule rule = IndexReadAccessPolicy.FieldLevel.Rule.of(field -> "secret".equals(field) == false);

        assertTrue(rule.hasRestrictions());
        assertTrue(rule.isFieldAllowed("visible"));
        assertFalse(rule.isFieldAllowed("secret"));
        assertFalse(IndexReadAccessPolicy.FieldLevel.Rule.unrestricted().hasRestrictions());
        assertTrue(IndexReadAccessPolicy.FieldLevel.Rule.unrestricted().isFieldAllowed("secret"));
        expectThrows(NullPointerException.class, () -> IndexReadAccessPolicy.FieldLevel.Rule.of(null));
    }

    public void testCombinedHasRestrictionsIfAnyContainedPolicyHasRestrictions() {
        IndexReadAccessPolicy.DocumentLevel restrictedDocumentLevel = documentLevel(true, Set.of("logs"));
        IndexReadAccessPolicy.FieldLevel restrictedFieldLevel = fieldLevel(true, Set.of("logs"));

        assertFalse(IndexReadAccessPolicy.Combined.unrestricted().hasRestrictions());
        assertTrue(
            IndexReadAccessPolicy.Combined.of(
                restrictedDocumentLevel,
                IndexReadAccessPolicy.FieldLevel.unrestricted(),
                IndexReadAccessPolicy.FieldValueTransformations.unrestricted()
            ).hasRestrictions()
        );
        assertTrue(
            IndexReadAccessPolicy.Combined.of(
                IndexReadAccessPolicy.DocumentLevel.unrestricted(),
                restrictedFieldLevel,
                IndexReadAccessPolicy.FieldValueTransformations.unrestricted()
            ).hasRestrictions()
        );
        expectThrows(
            NullPointerException.class,
            () -> IndexReadAccessPolicy.Combined.of(
                null,
                IndexReadAccessPolicy.FieldLevel.unrestricted(),
                IndexReadAccessPolicy.FieldValueTransformations.unrestricted()
            )
        );
        expectThrows(
            NullPointerException.class,
            () -> IndexReadAccessPolicy.Combined.of(
                IndexReadAccessPolicy.DocumentLevel.unrestricted(),
                null,
                IndexReadAccessPolicy.FieldValueTransformations.unrestricted()
            )
        );
    }

    public void testCombinedHasRestrictionsIfFieldValuesAreTransformed() {
        IndexReadAccessPolicy.Combined combined = IndexReadAccessPolicy.Combined.of(
            IndexReadAccessPolicy.DocumentLevel.unrestricted(),
            IndexReadAccessPolicy.FieldLevel.unrestricted(),
            fieldValueTransformations(true, Set.of("logs"))
        );

        assertTrue(combined.hasRestrictions());
        assertEquals(Set.of("logs"), combined.coveredConcreteIndices());
        expectThrows(
            IllegalArgumentException.class,
            () -> IndexReadAccessPolicy.Combined.of(
                documentLevel(true, Set.of("logs-a")),
                IndexReadAccessPolicy.FieldLevel.unrestricted(),
                fieldValueTransformations(true, Set.of("logs-b"))
            )
        );
    }

    public void testCombinedCoversTheIndicesOfItsRestrictedPolicies() {
        IndexReadAccessPolicy.Combined combined = IndexReadAccessPolicy.Combined.of(
            documentLevel(true, Set.of("logs-a", "logs-b")),
            fieldLevel(true, Set.of("logs-a", "logs-b")),
            IndexReadAccessPolicy.FieldValueTransformations.unrestricted()
        );
        assertEquals(Set.of("logs-a", "logs-b"), combined.coveredConcreteIndices());

        combined = IndexReadAccessPolicy.Combined.of(
            documentLevel(true, Set.of("logs")),
            IndexReadAccessPolicy.FieldLevel.unrestricted(),
            IndexReadAccessPolicy.FieldValueTransformations.unrestricted()
        );
        assertEquals("an unrestricted policy is exempt from the coverage check", Set.of("logs"), combined.coveredConcreteIndices());

        combined = IndexReadAccessPolicy.Combined.of(
            documentLevel(false, Set.of("logs")),
            fieldLevel(false, Set.of("logs")),
            IndexReadAccessPolicy.FieldValueTransformations.unrestricted()
        );
        assertEquals(Set.of("logs"), combined.coveredConcreteIndices());
    }

    public void testCombinedRejectsRestrictedPoliciesForDifferentIndices() {
        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> IndexReadAccessPolicy.Combined.of(
                documentLevel(true, Set.of("logs-a")),
                fieldLevel(true, Set.of("logs-b")),
                IndexReadAccessPolicy.FieldValueTransformations.unrestricted()
            )
        );
        assertTrue(exception.getMessage(), exception.getMessage().startsWith("Read-access policies cover different concrete indices"));
    }

    private static IndexReadAccessPolicy.DocumentLevel documentLevel(boolean restricted, Set<String> coveredIndices) {
        IndexReadAccessPolicy.DocumentLevel policy = mock(IndexReadAccessPolicy.DocumentLevel.class);
        when(policy.hasRestrictions()).thenReturn(restricted);
        when(policy.coveredConcreteIndices()).thenReturn(coveredIndices);
        return policy;
    }

    private static IndexReadAccessPolicy.FieldLevel fieldLevel(boolean restricted, Set<String> coveredIndices) {
        IndexReadAccessPolicy.FieldLevel policy = mock(IndexReadAccessPolicy.FieldLevel.class);
        when(policy.hasRestrictions()).thenReturn(restricted);
        when(policy.coveredConcreteIndices()).thenReturn(coveredIndices);
        return policy;
    }

    private static IndexReadAccessPolicy.FieldValueTransformations fieldValueTransformations(
        boolean restricted,
        Set<String> coveredIndices
    ) {
        IndexReadAccessPolicy.FieldValueTransformations policy = mock(IndexReadAccessPolicy.FieldValueTransformations.class);
        when(policy.hasRestrictions()).thenReturn(restricted);
        when(policy.coveredConcreteIndices()).thenReturn(coveredIndices);
        return policy;
    }
}
