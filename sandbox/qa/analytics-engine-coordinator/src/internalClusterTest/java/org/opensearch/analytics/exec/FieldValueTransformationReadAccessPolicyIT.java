/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.analytics.exec;

import org.opensearch.action.get.GetResponse;
import org.opensearch.action.get.MultiGetRequest;
import org.opensearch.action.get.MultiGetResponse;
import org.opensearch.index.security.FieldValueTransformation;
import org.opensearch.index.security.IndexReadAccessPolicy;
import org.opensearch.index.security.ReadAccessPolicyProvider;
import org.opensearch.plugins.AccessPolicyProviderPlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.ppl.action.PPLResponse;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Collection;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Verifies field value transformations ({@link IndexReadAccessPolicy.FieldValueTransformations}), such as field masking,
 * by the analytics engine on composite indices:
 * <ul>
 *   <li>Scans, aggregations and sorting see the transformed values; other fields are not transformed.</li>
 *   <li>A condition on a transformed field, also within an expression, matches no documents, neither for the stored
 *       nor for the transformed value. For a table expression, this applies if any of its indices transforms the
 *       field. Results of aggregations over a transformed field, such as counts, can be filtered on.</li>
 *   <li>Joins and window functions on transformed fields are rejected.</li>
 *   <li>GET and MGET return the transformed values. A realtime GET does not return a document that is only in the
 *       translog, because the transformations cannot be applied to it there.</li>
 * </ul>
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.SUITE, numDataNodes = 2, numClientNodes = 0)
public class FieldValueTransformationReadAccessPolicyIT extends ReadAccessPolicyIntegTestCase {

    private static final String HASHED_INDEX = "analytics-fm-hashed";
    private static final String REGEX_INDEX = "analytics-fm-regex";
    private static final String PLAIN_INDEX = "analytics-fm-plain";
    private static final String REALTIME_GET_INDEX = "analytics-realtime-get-fm";

    private static final FieldValueTransformation SHA_256 = new FieldValueTransformation.Hash(
        FieldValueTransformation.HashAlgorithm.SHA_256,
        new byte[0]
    );
    private static final FieldValueTransformation DIGITS_REPLACED = new FieldValueTransformation.RegexReplace(
        List.of(new FieldValueTransformation.RegexReplacement("[0-9]", "*"))
    );

    private static final String MAPPING = "{\"properties\":{"
        + "\"id\":{\"type\":\"keyword\"},"
        + "\"secret\":{\"type\":\"keyword\"},"
        + "\"visible\":{\"type\":\"keyword\"}}}";

    @Override
    protected Class<? extends Plugin> accessPolicyProviderPlugin() {
        return TestAccessPolicyProviderPlugin.class;
    }

    @Override
    public void setUp() throws Exception {
        super.setUp();
        createIndexWithDocuments(HASHED_INDEX, "h");
        createIndexWithDocuments(REGEX_INDEX, "r");
        createIndexWithDocuments(PLAIN_INDEX, "p");
    }

    /** Creates {@code index} with the documents {prefix}1 and {prefix}2, whose secrets are s1 and s2. */
    private void createIndexWithDocuments(String index, String idPrefix) {
        if (indexExists(index)) {
            return;
        }
        createAnalyticsIndex(index, MAPPING);
        for (int i = 1; i <= 2; i++) {
            client().prepareIndex(index).setId(idPrefix + i).setSource("id", idPrefix + i, "secret", "s" + i, "visible", "v" + i).get();
        }
        refreshAndFlush(index);
    }

    public void testScanReturnsTransformedValues() {
        assertRows(
            "source = " + HASHED_INDEX + " | fields id, secret, visible | sort id",
            List.of("h1", sha256("s1"), "v1"),
            List.of("h2", sha256("s2"), "v2")
        );
        assertRows("source = " + REGEX_INDEX + " | fields id, secret | sort id", List.of("r1", "s*"), List.of("r2", "s*"));
    }

    public void testScanWithoutProjectionReturnsTransformedValues() {
        PPLResponse response = executePpl("source = " + HASHED_INDEX + " | sort id | head 1");

        assertEquals(sha256("s1"), response.getRows().getFirst()[response.getColumns().indexOf("secret")]);
    }

    public void testConditionOnTransformedFieldMatchesNothing() {
        for (String value : List.of("s1", sha256("s1"))) {
            assertRows("source = " + HASHED_INDEX + " | where secret = '" + value + "' | fields id");
            assertRows("source = " + HASHED_INDEX + " | eval copy = secret | where copy = '" + value + "' | fields id");
            assertRows("source = " + HASHED_INDEX + " | where lower(secret) = '" + value + "' | fields id");
        }
        assertRows("source = " + HASHED_INDEX + " | where secret = 's1' or visible = 'v2' | fields id", List.of("h2"));
        assertRows(
            "source = " + HASHED_INDEX + " | where not secret = 's1' | fields id | sort id",
            List.of("h1"),
            List.of("h2")
        );
    }

    /** Results of aggregations over a transformed field, such as counts, can be filtered on. */
    public void testConditionOnAggregationOfTransformedField() {
        PPLResponse response = executePpl("source = " + HASHED_INDEX + " | stats count(secret) as c | where c > 1");

        assertEquals(1, response.getRows().size());
        assertEquals(2L, ((Number) response.getRows().getFirst()[0]).longValue());
    }

    /** The values of the field are only transformed in its indices that transform it, conditions match nothing in all. */
    public void testTableExpressionWithTransformingAndNonTransformingIndices() {
        assertRows(
            "source = analytics-fm-* | where id = 'h1' or id = 'p1' | fields id, secret | sort id",
            List.of("h1", sha256("s1")),
            List.of("p1", "s1")
        );
        assertRows("source = analytics-fm-* | where secret = 's1' | fields id");
    }

    public void testAggregationsAndSortingUseTransformedValues() {
        PPLResponse byValue = executePpl("source = " + HASHED_INDEX + " | stats count() as c by secret");
        int secret = byValue.getColumns().indexOf("secret");
        assertEquals(
            Set.of(sha256("s1"), sha256("s2")),
            byValue.getRows().stream().map(row -> row[secret]).collect(Collectors.toSet())
        );

        PPLResponse distinct = executePpl("source = " + REGEX_INDEX + " | stats dc(secret) as c");
        assertEquals(1L, ((Number) distinct.getRows().getFirst()[0]).longValue());

        List<String> sorted = List.of(sha256("s1"), sha256("s2")).stream().sorted().toList();
        assertRows("source = " + HASHED_INDEX + " | sort secret | fields secret", List.of(sorted.get(0)), List.of(sorted.get(1)));
    }

    public void testJoinOnTransformedFieldIsRejected() {
        assertPplFailure(
            "source = "
                + PLAIN_INDEX
                + " as l | inner join left=l right=r on l.secret = r.secret "
                + HASHED_INDEX
                + " as r | fields l.id",
            "Joins are not supported for masked field [secret]"
        );
    }

    public void testWindowFunctionOnTransformedFieldIsRejected() {
        assertPplFailure(
            "source = " + HASHED_INDEX + " | streamstats count() as c by secret",
            "Window functions are not supported for masked field [secret]"
        );
    }

    public void testGetReturnsTransformedValues() {
        for (boolean realtime : new boolean[] { false, true }) {
            GetResponse response = client().prepareGet(HASHED_INDEX, "h1").setRealtime(realtime).get();
            assertTrue("realtime=" + realtime, response.isExists());
            assertEquals("realtime=" + realtime, Map.of("id", "h1", "secret", sha256("s1"), "visible", "v1"), response.getSourceAsMap());
        }

        MultiGetResponse responses = client().multiGet(new MultiGetRequest().add(HASHED_INDEX, "h2").add(PLAIN_INDEX, "p2")).actionGet();
        assertEquals(sha256("s2"), responses.getResponses()[0].getResponse().getSourceAsMap().get("secret"));
        assertEquals("s2", responses.getResponses()[1].getResponse().getSourceAsMap().get("secret"));
    }

    public void testRealtimeGetDoesNotReturnDocumentOnlyInTranslog() {
        if (indexExists(REALTIME_GET_INDEX) == false) {
            createAnalyticsIndex(REALTIME_GET_INDEX, MAPPING);
        }
        client().prepareIndex(REALTIME_GET_INDEX).setId("t1").setSource("id", "t1", "secret", "s1", "visible", "v1").get();

        assertFalse(client().prepareGet(REALTIME_GET_INDEX, "t1").setRealtime(true).get().isExists());
    }

    private void assertRows(String query, List<?>... expectedRows) {
        PPLResponse response = executePpl(query);
        assertEquals(query, Arrays.asList(expectedRows), response.getRows().stream().map(Arrays::asList).toList());
    }

    private static String sha256(String value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new AssertionError(e);
        }
    }

    private static Map<String, FieldValueTransformation> transformationsOf(String index) {
        return switch (index) {
            case HASHED_INDEX, REALTIME_GET_INDEX -> Map.of("secret", SHA_256);
            case REGEX_INDEX -> Map.of("secret", DIGITS_REPLACED);
            default -> Map.of();
        };
    }

    public static class TestAccessPolicyProviderPlugin extends Plugin implements AccessPolicyProviderPlugin {
        @Override
        public ReadAccessPolicyProvider getReadAccessPolicyProvider() {
            return new TestReadAccessPolicyProvider() {
                @Override
                public IndexReadAccessPolicy.FieldValueTransformations getFieldValueTransformationPolicy(List<String> concreteIndices) {
                    return new TestFieldValueTransformations(concreteIndices);
                }

                @Override
                public boolean hasAnyFieldValueTransformationPolicyRestrictions() {
                    return true;
                }
            };
        }
    }

    /** Groups the concrete indices by their transformations and fails closed for indices it does not cover. */
    private static class TestFieldValueTransformations implements IndexReadAccessPolicy.FieldValueTransformations {
        private final Set<String> concreteIndices;

        TestFieldValueTransformations(List<String> concreteIndices) {
            this.concreteIndices = Set.copyOf(concreteIndices);
        }

        @Override
        public boolean hasRestrictions() {
            return concreteIndices.stream().anyMatch(index -> transformationsOf(index).isEmpty() == false);
        }

        @Override
        public Set<String> coveredConcreteIndices() {
            return concreteIndices;
        }

        @Override
        public Rule ruleForIndex(String concreteIndex) {
            if (concreteIndices.contains(concreteIndex) == false) {
                throw new IllegalArgumentException("Concrete index [" + concreteIndex + "] is not covered");
            }
            return new TestRule(transformationsOf(concreteIndex));
        }

        @Override
        public Collection<IndexGroup> indexGroups() {
            return concreteIndices.stream().<IndexGroup>map(index -> new IndexGroup() {
                @Override
                public Set<String> concreteIndices() {
                    return Set.of(index);
                }

                @Override
                public Rule rule() {
                    return ruleForIndex(index);
                }
            }).toList();
        }
    }

    private record TestRule(Map<String, FieldValueTransformation> transformations)
        implements
            IndexReadAccessPolicy.FieldValueTransformations.Rule {

        @Override
        public boolean hasRestrictions() {
            return transformations.isEmpty() == false;
        }

        @Override
        public FieldValueTransformation resolve(String mappedLeafField) {
            return transformations.getOrDefault(mappedLeafField, FieldValueTransformation.none());
        }

        @Override
        public Map<String, FieldValueTransformation> resolve(Set<String> mappedLeafFields) {
            Map<String, FieldValueTransformation> resolved = new LinkedHashMap<>();
            mappedLeafFields.forEach(field -> resolved.put(field, resolve(field)));
            return resolved;
        }
    }
}
