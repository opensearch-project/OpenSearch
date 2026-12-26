/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.security;

import org.opensearch.test.OpenSearchTestCase;

import java.util.List;
import java.util.Map;
import java.util.Set;

public class FieldValueTransformationsTests extends OpenSearchTestCase {

    public void testUnrestrictedPolicyAndTransformationPresence() {
        FieldValueTransformation hash = new FieldValueTransformation.Hash(FieldValueTransformation.HashAlgorithm.SHA_256, new byte[0]);
        FieldValueTransformation regex = new FieldValueTransformation.RegexReplace(
            List.of(new FieldValueTransformation.RegexReplacement("x", "y"))
        );
        IndexReadAccessPolicy.FieldValueTransformations.Rule policy = IndexReadAccessPolicy.FieldValueTransformations.Rule.unrestricted();

        assertFalse(FieldValueTransformation.none().isPresent());
        assertTrue(hash.isPresent());
        assertTrue(regex.isPresent());
        assertSame(FieldValueTransformation.none(), policy.resolve("visible"));
        Map<String, FieldValueTransformation> expected = Map.of(
            "visible",
            FieldValueTransformation.none(),
            "secret",
            FieldValueTransformation.none()
        );
        Map<String, FieldValueTransformation> resolved = policy.resolve(Set.of("visible", "secret"));
        assertEquals(expected, resolved);
        assertEquals(resolved, expected);
        assertNull(resolved.get("missing"));
        assertThrows(UnsupportedOperationException.class, () -> resolved.put("missing", FieldValueTransformation.none()));
        assertEquals(Map.of(), policy.resolve(Set.of()));
        assertFalse(policy.hasRestrictions());
    }

    public void testUnrestrictedPolicyCoversNoIndex() {
        IndexReadAccessPolicy.FieldValueTransformations policy = IndexReadAccessPolicy.FieldValueTransformations.unrestricted();

        assertFalse(policy.hasRestrictions());
        assertEquals(Set.of(), policy.coveredConcreteIndices());
        assertSame(IndexReadAccessPolicy.FieldValueTransformations.Rule.unrestricted(), policy.ruleForIndex("logs"));
        assertEquals(List.of(), policy.indexGroups());
    }
}
