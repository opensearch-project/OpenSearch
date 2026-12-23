/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.analytics.exec;

import org.opensearch.action.admin.indices.datastream.CreateDataStreamAction;
import org.opensearch.action.admin.indices.template.put.PutComposableIndexTemplateAction;
import org.opensearch.action.get.GetResponse;
import org.opensearch.action.get.MultiGetRequest;
import org.opensearch.action.get.MultiGetResponse;
import org.opensearch.cluster.metadata.ComposableIndexTemplate;
import org.opensearch.cluster.metadata.DataStream;
import org.opensearch.cluster.metadata.Template;
import org.opensearch.common.compress.CompressedXContent;
import org.opensearch.index.IndexModule;
import org.opensearch.index.security.IndexReadAccessPolicy;
import org.opensearch.index.security.ReadAccessPolicyProvider;
import org.opensearch.plugins.AccessPolicyProviderPlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.ppl.action.PPLResponse;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.FieldMaskingReader;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Verifies the enforcement of field-level policies ({@link IndexReadAccessPolicy.FieldLevel}) by the analytics engine
 * and by GET/MGET on composite indices:
 * <ul>
 *   <li>Hidden fields are removed from wildcard projections and search hits, also for object leaves and through
 *       aliases and data streams.</li>
 *   <li>References to hidden fields fail as if the fields did not exist: in projections, filters and analytics
 *       operators.</li>
 *   <li>Each input of a join, an appended subsearch, a subsearch in a filter and a lookup table only exposes the fields
 *       visible in its own index.</li>
 *   <li>Full-text predicates do not match the values of hidden fields, also if they select them by pattern or name
 *       them in the query string.</li>
 *   <li>GET and MGET remove hidden fields from the returned source. GET resolves the document ID through Lucene and
 *       reads the row from Parquet.</li>
 * </ul>
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.SUITE, numDataNodes = 2, numClientNodes = 0)
public class FieldLevelReadAccessPolicyIT extends ReadAccessPolicyIntegTestCase {

    private static final String FIELD_RESTRICTED_INDEX = "analytics-fields-restricted";
    private static final String OBJECT_FIELD_RESTRICTED_INDEX = "analytics-object-fields-restricted";
    private static final String FIELD_UNRESTRICTED_ALIAS_BACKING = "analytics-fields-alias-backing";
    private static final String FIELD_RESTRICTED_ALIAS = "analytics-fields-alias";
    private static final String FIELD_RESTRICTED_DATA_STREAM = "analytics-fields-stream";
    private static final String FIELD_RESTRICTED_DATA_STREAM_TEMPLATE = "analytics-fields-stream-template";
    private static final String GET_FIELD_RESTRICTED_INDEX = "analytics-get-fields-restricted";
    private static final String UNRESTRICTED_INDEX = "analytics-fields-unrestricted";
    private static final String FULL_TEXT_RESTRICTED_INDEX = "analytics-full-text-restricted";
    private static final String FULL_TEXT_UNRESTRICTED_INDEX = "analytics-full-text-unrestricted";
    private static final String GET_DOCUMENT_ID = "get-document";

    private static final String VISIBLE_AND_SECRET_MAPPING = "{\"properties\":{"
        + "\"visible\":{\"type\":\"keyword\",\"low_cardinality\":true},"
        + "\"secret\":{\"type\":\"keyword\",\"low_cardinality\":true}}}";

    @Override
    protected Class<? extends Plugin> accessPolicyProviderPlugin() {
        return TestAccessPolicyProviderPlugin.class;
    }

    @Override
    public void setUp() throws Exception {
        super.setUp();
        if (indexExists(FIELD_RESTRICTED_INDEX) == false) {
            createAnalyticsIndex(FIELD_RESTRICTED_INDEX, VISIBLE_AND_SECRET_MAPPING);
            client().prepareIndex(FIELD_RESTRICTED_INDEX).setSource("visible", "shown", "secret", "hidden").get();
            refreshAndFlush(FIELD_RESTRICTED_INDEX);
        }
        if (indexExists(OBJECT_FIELD_RESTRICTED_INDEX) == false) {
            createAnalyticsIndex(
                OBJECT_FIELD_RESTRICTED_INDEX,
                "{\"properties\":{"
                    + "\"details\":{\"properties\":{"
                    + "\"visible\":{\"type\":\"keyword\",\"low_cardinality\":true},"
                    + "\"secret\":{\"type\":\"keyword\",\"low_cardinality\":true}}}}}"
            );
            client().prepareIndex(OBJECT_FIELD_RESTRICTED_INDEX)
                .setSource("details", Map.of("visible", "object-shown", "secret", "object-hidden"))
                .get();
            refreshAndFlush(OBJECT_FIELD_RESTRICTED_INDEX);
        }
        if (indexExists(FIELD_UNRESTRICTED_ALIAS_BACKING) == false) {
            createAnalyticsIndex(FIELD_UNRESTRICTED_ALIAS_BACKING, VISIBLE_AND_SECRET_MAPPING);
            client().prepareIndex(FIELD_UNRESTRICTED_ALIAS_BACKING).setSource("visible", "also-shown", "secret", "also-hidden").get();
            refreshAndFlush(FIELD_UNRESTRICTED_ALIAS_BACKING);
        }
        if (clusterService().state().metadata().getIndicesLookup().containsKey(FIELD_RESTRICTED_ALIAS) == false) {
            assertTrue(
                client().admin()
                    .indices()
                    .prepareAliases()
                    .addAlias(FIELD_RESTRICTED_INDEX, FIELD_RESTRICTED_ALIAS)
                    .addAlias(FIELD_UNRESTRICTED_ALIAS_BACKING, FIELD_RESTRICTED_ALIAS)
                    .get()
                    .isAcknowledged()
            );
        }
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
        for (String index : List.of(FULL_TEXT_RESTRICTED_INDEX, FULL_TEXT_UNRESTRICTED_INDEX)) {
            if (indexExists(index) == false) {
                createAnalyticsIndex(index, "{\"properties\":{\"visible\":{\"type\":\"text\"},\"secret\":{\"type\":\"text\"}}}");
                client().prepareIndex(index).setSource("visible", "shown", "secret", "hidden").get();
                refreshAndFlush(index);
            }
        }
        if (clusterService().state().metadata().getIndicesLookup().containsKey(FIELD_RESTRICTED_DATA_STREAM) == false) {
            createFieldRestrictedDataStream();
            client().prepareIndex(FIELD_RESTRICTED_DATA_STREAM)
                .setCreate(true)
                .setSource("@timestamp", "2026-10-05T00:00:00Z", "visible", "stream-shown", "secret", "stream-hidden")
                .get();
            refreshAndFlush(FIELD_RESTRICTED_DATA_STREAM);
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

    public void testFieldFilterRemovesDeniedFieldFromWildcardProjection() {
        PPLResponse response = executePpl("source = " + FIELD_RESTRICTED_INDEX);

        assertEquals(List.of("visible"), response.getColumns());
        assertEquals(1, response.getRows().size());
        assertArrayEquals(new Object[] { "shown" }, response.getRows().getFirst());
    }

    public void testFieldFilterRedactsDeniedFieldFromSearchHitSource() {
        SearchHit hit = executeSearch(FIELD_RESTRICTED_INDEX, new SearchSourceBuilder());

        assertEquals(Map.of("visible", "shown"), hit.getSourceAsMap());
    }

    public void testSourceIncludesCannotReintroduceDeniedField() {
        SearchSourceBuilder source = new SearchSourceBuilder().fetchSource(new String[] { "visible", "secret" }, null);
        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> executeSearch(FIELD_RESTRICTED_INDEX, source)
        );

        assertEquals("Field 'secret' not found in schema", exception.getMessage());
    }

    public void testFieldFilterRedactsDeniedObjectLeafFromSearchHitSource() {
        SearchHit hit = executeSearch(OBJECT_FIELD_RESTRICTED_INDEX, new SearchSourceBuilder());

        assertEquals(Map.of("details", Map.of("visible", "object-shown")), hit.getSourceAsMap());
    }

    public void testFieldFilterRejectsDeniedFieldReferences() {
        assertDeniedFieldFailure("source = " + FIELD_RESTRICTED_INDEX + " | fields secret");
    }

    public void testFieldFilterRejectsDeniedFieldInWhereCriterion() {
        assertDeniedFieldFailure("source = " + FIELD_RESTRICTED_INDEX + " | where secret = 'hidden' | fields visible");
    }

    public void testFieldFilterRejectsDeniedFieldInAnalyticsOperators() {
        assertDeniedFieldFailure("source = " + FIELD_RESTRICTED_INDEX + " | stats count() as c by secret");
        assertDeniedFieldFailure("source = " + FIELD_RESTRICTED_INDEX + " | stats dc(secret) as c");
        assertDeniedFieldFailure("source = " + FIELD_RESTRICTED_INDEX + " | sort secret | fields visible");
        assertDeniedFieldFailure("source = " + FIELD_RESTRICTED_INDEX + " | eval derived = upper(secret) | fields derived");
    }

    public void testFieldFilterAppliesToObjectLeavesByDottedPath() {
        PPLResponse response = executePpl("source = " + OBJECT_FIELD_RESTRICTED_INDEX + " | fields details.visible");

        assertEquals(List.of("details.visible"), response.getColumns());
        assertEquals(1, response.getRows().size());
        assertArrayEquals(new Object[] { "object-shown" }, response.getRows().getFirst());
        assertDeniedFieldFailure("source = " + OBJECT_FIELD_RESTRICTED_INDEX + " | fields details.secret", "details.secret");
        assertDeniedFieldFailure(
            "source = " + OBJECT_FIELD_RESTRICTED_INDEX + " | where details.secret = 'object-hidden' | fields details.visible",
            "details.secret"
        );
        assertDeniedFieldFailure("source = " + OBJECT_FIELD_RESTRICTED_INDEX + " | stats dc(details.secret) as c", "details.secret");
    }

    /** An alias hides a field when any concrete backing containing that field denies it. */
    public void testFieldFilterAppliesToAliasBackings() {
        PPLResponse response = executePpl("source = " + FIELD_RESTRICTED_ALIAS);

        assertEquals(List.of("visible"), response.getColumns());
        assertEquals(2, response.getRows().size());
        assertDeniedFieldFailure("source = " + FIELD_RESTRICTED_ALIAS + " | fields secret");
    }

    /** A data-stream query applies the field filter to its concrete hidden backing index. */
    public void testFieldFilterAppliesToDataStreamBackings() {
        PPLResponse response = executePpl("source = " + FIELD_RESTRICTED_DATA_STREAM);

        assertEquals(Set.of("@timestamp", "visible"), Set.copyOf(response.getColumns()));
        assertEquals(1, response.getRows().size());
        assertDeniedFieldFailure("source = " + FIELD_RESTRICTED_DATA_STREAM + " | fields secret");
    }

    /** Each input of a join only exposes the fields visible in its own index. */
    public void testFieldLevelPolicyAppliesToEachInputOfJoin() {
        String selfJoin = "source = " + FIELD_RESTRICTED_INDEX + " as l | inner join left=l right=r on l.visible = r.visible "
            + FIELD_RESTRICTED_INDEX + " as r";
        PPLResponse response = executePpl(selfJoin);
        assertEquals(1, response.getRows().size());
        assertFalse(response.getColumns().toString(), response.getColumns().stream().anyMatch(column -> column.contains("secret")));
        assertPplFailure(selfJoin.replace("l.visible = r.visible", "l.secret = r.secret"), "secret");
        assertPplFailure(selfJoin + " | fields r.secret", "secret");

        // The unrestricted input still exposes its secret.
        PPLResponse unrestricted = executePpl(
            "source = " + FIELD_UNRESTRICTED_ALIAS_BACKING + " as l | left join left=l right=r on l.visible = r.visible "
                + FIELD_RESTRICTED_INDEX + " as r | fields l.secret"
        );
        assertEquals("also-hidden", unrestricted.getRows().getFirst()[0]);
    }

    /** The rows of an appended restricted index have no value for the hidden field. */
    public void testFieldLevelPolicyAppliesToAppendedSubsearch() {
        PPLResponse response = executePpl(
            "source = "
                + FIELD_UNRESTRICTED_ALIAS_BACKING
                + " | append [ source = "
                + FIELD_RESTRICTED_INDEX
                + " ] | fields visible, secret | sort visible"
        );
        assertEquals(2, response.getRows().size());
        assertArrayEquals(new Object[] { "also-shown", "also-hidden" }, response.getRows().get(0));
        assertArrayEquals(new Object[] { "shown", null }, response.getRows().get(1));

        assertDeniedFieldFailure(
            "source = " + FIELD_UNRESTRICTED_ALIAS_BACKING + " | append [ source = " + FIELD_RESTRICTED_INDEX + " | fields secret ]"
        );
    }

    /**
     * Inside a subsearch, a hidden field is treated like a missing field: without a field of that name in the outer
     * search, the query fails; otherwise, the name refers to the field of the outer search, as for any correlated
     * subsearch. The hidden value {@code hidden} therefore matches nothing.
     */
    public void testFieldLevelPolicyAppliesToSubsearchInFilter() {
        assertDeniedFieldFailure(
            "source = " + UNRESTRICTED_INDEX + " | where category in [ source = " + FIELD_RESTRICTED_INDEX + " | fields secret ]"
        );
        PPLResponse response = executePpl(
            "source = " + FIELD_UNRESTRICTED_ALIAS_BACKING + " | eval x = 'hidden' | where x in [ source = " + FIELD_RESTRICTED_INDEX
                + " | fields secret ] | fields visible"
        );
        assertEquals(0, response.getRows().size());
    }

    public void testFieldLevelPolicyAppliesToLookupTable() {
        assertPplFailure(
            "source = "
                + FIELD_UNRESTRICTED_ALIAS_BACKING
                + " | fields visible | lookup "
                + FIELD_RESTRICTED_INDEX
                + " visible REPLACE secret AS looked_up",
            "secret"
        );
    }

    /**
     * Full-text predicates can select fields by pattern, against the mapping of the index. The Lucene backend evaluates
     * them on readers wrapped by the reader wrapper of the shard, which hides the fields, so the values of hidden fields
     * match nothing. The unrestricted index with the same document shows that the predicates match the value without the
     * restriction. A hidden field named in the query string fails as if it did not exist.
     */
    @AwaitsFix(bugUrl = "https://github.com/opensearch-project/OpenSearch/issues/22797")
    public void testFullTextPredicatesDoNotMatchHiddenFields() {
        for (String fields : List.of("'*'", "'sec*'")) {
            String predicate = "query_string([" + fields + "], 'hidden')";
            assertEquals(predicate, 0, countFullTextMatches(FULL_TEXT_RESTRICTED_INDEX, predicate));
            assertEquals(predicate, 1, countFullTextMatches(FULL_TEXT_UNRESTRICTED_INDEX, predicate));
        }
        assertEquals(1, countFullTextMatches(FULL_TEXT_RESTRICTED_INDEX, "query_string(['*'], 'shown')"));

        String namedInQueryString = "query_string(['visible'], 'secret:hidden')";
        assertDeniedFieldFailure("source = " + FULL_TEXT_RESTRICTED_INDEX + " | where " + namedInQueryString + " | fields visible");
        assertEquals(1, countFullTextMatches(FULL_TEXT_UNRESTRICTED_INDEX, namedInQueryString));
    }

    private int countFullTextMatches(String index, String predicate) {
        return executePpl("source = " + index + " | where " + predicate + " | fields visible").getRows().size();
    }

    private void createFieldRestrictedDataStream() throws Exception {
        ComposableIndexTemplate template = new ComposableIndexTemplate(
            List.of(FIELD_RESTRICTED_DATA_STREAM),
            new Template(
                analyticsIndexSettings().build(),
                new CompressedXContent(
                    "{\"properties\":{"
                        + "\"@timestamp\":{\"type\":\"date\"},"
                        + "\"visible\":{\"type\":\"keyword\",\"low_cardinality\":true},"
                        + "\"secret\":{\"type\":\"keyword\",\"low_cardinality\":true}}}"
                ),
                null
            ),
            null,
            null,
            null,
            null,
            new ComposableIndexTemplate.DataStreamTemplate(new DataStream.TimestampField("@timestamp"))
        );
        PutComposableIndexTemplateAction.Request templateRequest = new PutComposableIndexTemplateAction.Request(
            FIELD_RESTRICTED_DATA_STREAM_TEMPLATE
        ).indexTemplate(template);
        assertTrue(client().execute(PutComposableIndexTemplateAction.INSTANCE, templateRequest).get().isAcknowledged());
        assertTrue(
            client().admin()
                .indices()
                .createDataStream(new CreateDataStreamAction.Request(FIELD_RESTRICTED_DATA_STREAM))
                .get()
                .isAcknowledged()
        );
        ensureGreen(FIELD_RESTRICTED_DATA_STREAM);
    }

    private void assertDeniedFieldFailure(String query) {
        assertDeniedFieldFailure(query, "secret");
    }

    private void assertDeniedFieldFailure(String query, String field) {
        assertPplFailure(query, "Field [" + field + "] not found.");
    }

    private static boolean hasFieldRestrictions(String index) {
        return FIELD_RESTRICTED_INDEX.equals(index)
            || OBJECT_FIELD_RESTRICTED_INDEX.equals(index)
            || GET_FIELD_RESTRICTED_INDEX.equals(index)
            || FULL_TEXT_RESTRICTED_INDEX.equals(index)
            || index.startsWith(DataStream.BACKING_INDEX_PREFIX + FIELD_RESTRICTED_DATA_STREAM + "-");
    }

    private static boolean isFieldAllowed(String index, String field) {
        return hasFieldRestrictions(index) == false || ("secret".equals(field) == false && "details.secret".equals(field) == false);
    }

    public static class TestAccessPolicyProviderPlugin extends Plugin implements AccessPolicyProviderPlugin {
        /** Hides the fields that {@link #isFieldAllowed} denies from the readers of the shards, as the security plugin does. */
        @Override
        public void onIndexModule(IndexModule indexModule) {
            if (hasFieldRestrictions(indexModule.getIndex().getName())) {
                indexModule.setReaderWrapper(
                    indexService -> reader -> new FieldMaskingReader("details.secret", new FieldMaskingReader("secret", reader))
                );
            }
        }

        @Override
        public ReadAccessPolicyProvider getReadAccessPolicyProvider() {
            return new TestReadAccessPolicyProvider() {
                @Override
                public IndexReadAccessPolicy.FieldLevel getFieldLevelReadAccessPolicy(List<String> concreteIndices) {
                    if (concreteIndices.stream().noneMatch(FieldLevelReadAccessPolicyIT::hasFieldRestrictions)) {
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
            return concreteIndices.stream().anyMatch(FieldLevelReadAccessPolicyIT::hasFieldRestrictions);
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
            if (hasFieldRestrictions(concreteIndex) == false) {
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
