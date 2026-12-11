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
import org.opensearch.index.security.IndexReadAccessPolicy;
import org.opensearch.index.security.ReadAccessPolicyProvider;
import org.opensearch.plugins.AccessPolicyProviderPlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Verifies the enforcement of field-level policies ({@link IndexReadAccessPolicy.FieldLevel}) by GET/MGET on composite
 * indices: GET resolves the document ID through Lucene, reads the row from Parquet and removes hidden fields from the
 * returned source.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.SUITE, numDataNodes = 2, numClientNodes = 0)
public class FieldLevelReadAccessPolicyIT extends ReadAccessPolicyIntegTestCase {

    private static final String GET_FIELD_RESTRICTED_INDEX = "analytics-get-fields-restricted";
    private static final String UNRESTRICTED_INDEX = "analytics-fields-unrestricted";
    private static final String GET_DOCUMENT_ID = "get-document";

    @Override
    protected Class<? extends Plugin> accessPolicyProviderPlugin() {
        return TestAccessPolicyProviderPlugin.class;
    }

    @Override
    public void setUp() throws Exception {
        super.setUp();
        if (indexExists(GET_FIELD_RESTRICTED_INDEX) == false) {
            createAnalyticsIndex(
                GET_FIELD_RESTRICTED_INDEX,
                "{\"properties\":{"
                    + "\"visible\":{\"type\":\"keyword\",\"low_cardinality\":true},"
                    + "\"secret\":{\"type\":\"keyword\",\"low_cardinality\":true},"
                    + "\"details\":{\"properties\":{"
                    + "\"visible\":{\"type\":\"keyword\",\"low_cardinality\":true},"
                    + "\"secret\":{\"type\":\"keyword\",\"low_cardinality\":true}}}}}"
            );
            client().prepareIndex(GET_FIELD_RESTRICTED_INDEX)
                .setId(GET_DOCUMENT_ID)
                .setSource(
                    "visible",
                    "get-shown",
                    "secret",
                    "get-hidden",
                    "details",
                    Map.of("visible", "get-object-shown", "secret", "get-object-hidden")
                )
                .get();
            refreshAndFlush(GET_FIELD_RESTRICTED_INDEX);
        }
        if (indexExists(UNRESTRICTED_INDEX) == false) {
            createAnalyticsIndex(
                UNRESTRICTED_INDEX,
                "{\"properties\":{"
                    + "\"tenant\":{\"type\":\"keyword\",\"low_cardinality\":true},"
                    + "\"category\":{\"type\":\"keyword\",\"low_cardinality\":true}}}"
            );
            client().prepareIndex(UNRESTRICTED_INDEX).setId(GET_DOCUMENT_ID).setSource("tenant", "red", "category", "red-visible").get();
            refreshAndFlush(UNRESTRICTED_INDEX);
        }
    }

    public void testGetRemovesFieldsHiddenByFieldLevelPolicy() {
        for (boolean realtime : new boolean[] { false, true }) {
            GetResponse response = client().prepareGet(GET_FIELD_RESTRICTED_INDEX, GET_DOCUMENT_ID).setRealtime(realtime).get();

            assertTrue(response.isExists());
            String source = response.getSourceAsString();
            assertTrue("realtime=" + realtime + ": " + source, source.contains("get-shown"));
            assertTrue("realtime=" + realtime + ": " + source, source.contains("get-object-shown"));
            assertFalse("realtime=" + realtime + ": " + source, source.contains("get-hidden"));
            assertFalse("realtime=" + realtime + ": " + source, source.contains("get-object-hidden"));
        }
    }

    public void testMgetAppliesFieldLevelPolicyPerIndex() {
        MultiGetResponse response = client().prepareMultiGet()
            .add(new MultiGetRequest.Item(GET_FIELD_RESTRICTED_INDEX, GET_DOCUMENT_ID))
            .add(new MultiGetRequest.Item(UNRESTRICTED_INDEX, GET_DOCUMENT_ID))
            .get();

        assertFalse(response.getResponses()[0].isFailed());
        String restrictedSource = response.getResponses()[0].getResponse().getSourceAsString();
        assertTrue(restrictedSource, restrictedSource.contains("get-shown"));
        assertFalse(restrictedSource, restrictedSource.contains("get-hidden"));
        assertFalse(response.getResponses()[1].isFailed());
        Map<String, Object> unrestrictedSource = response.getResponses()[1].getResponse().getSourceAsMap();
        assertEquals(Map.of("tenant", "red", "category", "red-visible"), unrestrictedSource);
    }

    private static boolean isFieldAllowed(String index, String field) {
        return GET_FIELD_RESTRICTED_INDEX.equals(index) == false
            || ("secret".equals(field) == false && "details.secret".equals(field) == false);
    }

    public static class TestAccessPolicyProviderPlugin extends Plugin implements AccessPolicyProviderPlugin {
        @Override
        public ReadAccessPolicyProvider getReadAccessPolicyProvider() {
            return new TestReadAccessPolicyProvider() {
                @Override
                public IndexReadAccessPolicy.FieldLevel getFieldLevelReadAccessPolicy(List<String> concreteIndices) {
                    if (concreteIndices.contains(GET_FIELD_RESTRICTED_INDEX) == false) {
                        return IndexReadAccessPolicy.FieldLevel.unrestricted();
                    }
                    return new TestFieldLevelReadAccessPolicy(concreteIndices);
                }

                @Override
                public boolean hasAnyFieldLevelAccessPolicyRestrictions() {
                    return true;
                }
            };
        }
    }

    /** Groups each concrete index on its own and fails closed for indices it does not cover. */
    private static class TestFieldLevelReadAccessPolicy implements IndexReadAccessPolicy.FieldLevel {
        private final Set<String> concreteIndices;

        TestFieldLevelReadAccessPolicy(List<String> concreteIndices) {
            this.concreteIndices = Set.copyOf(concreteIndices);
        }

        @Override
        public boolean hasRestrictions() {
            return true;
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
            if (GET_FIELD_RESTRICTED_INDEX.equals(concreteIndex) == false) {
                return Rule.unrestricted();
            }
            return Rule.of(field -> isFieldAllowed(concreteIndex, field));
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
}
