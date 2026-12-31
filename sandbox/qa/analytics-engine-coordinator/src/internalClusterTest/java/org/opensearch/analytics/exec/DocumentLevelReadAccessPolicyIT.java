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
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.security.IndexReadAccessPolicy;
import org.opensearch.index.security.ReadAccessPolicyProvider;
import org.opensearch.plugins.AccessPolicyProviderPlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.ppl.action.PPLResponse;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Verifies the enforcement of document-level policies ({@link IndexReadAccessPolicy.DocumentLevel}) by the analytics
 * engine on composite indices:
 * <ul>
 *   <li>Scans, aggregations and searches only return the documents that match the rule of their index.</li>
 *   <li>Aliases, wildcards and comma lists apply the rule of each concrete index behind them, also if the indices
 *       have different fields.</li>
 *   <li>Each input of a join, an appended subsearch, a subsearch in a filter and a lookup table is restricted by the
 *       rule of its own index.</li>
 *   <li>Rules that the analytics engine cannot translate fail the query instead of being left out.</li>
 *   <li>GET and MGET return a document that the rule of its index does not allow as not found. GET resolves the
 *       document ID through Lucene and reads the row from Parquet with a plan that also filters by the rule.</li>
 *   <li>A realtime GET does not return a document that is only in the translog, because the rule cannot be applied
 *       to it there.</li>
 * </ul>
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.SUITE, numDataNodes = 2, numClientNodes = 0)
public class DocumentLevelReadAccessPolicyIT extends ReadAccessPolicyIntegTestCase {

    private static final String BLUE_INDEX = "analytics-dls-blue";
    private static final String GREEN_INDEX = "analytics-dls-green";
    private static final String UNRESTRICTED_INDEX = "analytics-dls-unrestricted";
    private static final String ALIAS = "analytics-dls-alias";
    private static final String UNSUPPORTED_RULE_INDEX = "analytics-unsupported-dls-rule";
    private static final String REALTIME_GET_INDEX = "analytics-realtime-get-dls";
    private static final String COLORED_INDEX = "analytics-mapping-dls-colored";
    private static final String PLAIN_INDEX = "analytics-mapping-dls-plain";

    private static final QueryBuilder BLUE_RULE = QueryBuilders.termQuery("tenant", "blue");
    private static final QueryBuilder GREEN_RULE = QueryBuilders.termQuery("tenant", "green");
    private static final QueryBuilder UNSUPPORTED_RULE = QueryBuilders.matchQuery("tenant", "blue");

    private static final String MAPPING = "{\"properties\":{"
        + "\"tenant\":{\"type\":\"keyword\",\"low_cardinality\":true},"
        + "\"category\":{\"type\":\"keyword\",\"low_cardinality\":true}}}";
    private static final String MAPPING_WITH_COLOR = "{\"properties\":{"
        + "\"tenant\":{\"type\":\"keyword\",\"low_cardinality\":true},"
        + "\"category\":{\"type\":\"keyword\",\"low_cardinality\":true},"
        + "\"color\":{\"type\":\"keyword\",\"low_cardinality\":true}}}";

    @Override
    protected Class<? extends Plugin> accessPolicyProviderPlugin() {
        return TestAccessPolicyProviderPlugin.class;
    }

    @Override
    public void setUp() throws Exception {
        super.setUp();
        createIndexWithDocuments(BLUE_INDEX, "blue", "blue-visible", "red", "blue-index-hidden");
        createIndexWithDocuments(GREEN_INDEX, "green", "green-visible", "red", "green-index-hidden");
        createIndexWithDocuments(UNRESTRICTED_INDEX, "blue", "blue-unrestricted", "red", "red-unrestricted");
        createIndexWithDocuments(UNSUPPORTED_RULE_INDEX, "blue", "blue-unsupported", "red", "red-unsupported");
        if (clusterService().state().metadata().getIndicesLookup().containsKey(ALIAS) == false) {
            assertTrue(
                client().admin()
                    .indices()
                    .prepareAliases()
                    .addAlias(new String[] { BLUE_INDEX, GREEN_INDEX, UNRESTRICTED_INDEX }, ALIAS)
                    .get()
                    .isAcknowledged()
            );
        }
    }

    private void createIndexWithDocuments(String index, String... tenantsAndCategories) {
        if (indexExists(index)) {
            return;
        }
        createAnalyticsIndex(index, MAPPING);
        for (int i = 0; i < tenantsAndCategories.length; i += 2) {
            // The category is unique, and is the ID of the document.
            client().prepareIndex(index)
                .setId(tenantsAndCategories[i + 1])
                .setSource("tenant", tenantsAndCategories[i], "category", tenantsAndCategories[i + 1])
                .get();
        }
        refreshAndFlush(index);
    }

    public void testRuleRestrictsScan() {
        assertCategories("source = " + BLUE_INDEX + " | fields category | sort category", "blue-visible");
        assertCategories("source = " + BLUE_INDEX + " | where tenant = 'red' | fields category");
    }

    public void testUnrestrictedIndexReturnsAllDocuments() {
        assertCategories("source = " + UNRESTRICTED_INDEX + " | fields category | sort category", "blue-unrestricted", "red-unrestricted");
    }

    public void testRuleRestrictsAggregations() {
        PPLResponse count = executePpl("source = " + BLUE_INDEX + " | stats count() as c");
        assertEquals(1L, ((Number) count.getRows().getFirst()[0]).longValue());

        PPLResponse byTenant = executePpl("source = " + BLUE_INDEX + " | stats count() as c by tenant");
        assertEquals(1, byTenant.getRows().size());
        assertEquals("blue", byTenant.getRows().getFirst()[byTenant.getColumns().indexOf("tenant")]);
    }

    /** The indices behind an alias, a wildcard or a comma list are restricted by their own rules. */
    public void testRulesApplyToEachIndexOfTableExpression() {
        String[] expected = { "blue-unrestricted", "blue-visible", "green-visible", "red-unrestricted" };
        for (String tableExpression : List.of(ALIAS, "analytics-dls-*", BLUE_INDEX + "," + GREEN_INDEX + "," + UNRESTRICTED_INDEX)) {
            assertCategories("source = " + tableExpression + " | fields category | sort category", expected);
        }
    }

    /**
     * The rewritten scan reads the indices of each rule separately. Each of them keeps all fields of the table
     * expression, including fields that only the indices of another rule have.
     */
    public void testRulesApplyToIndicesWithDifferentFields() {
        if (indexExists(COLORED_INDEX) == false) {
            createAnalyticsIndex(COLORED_INDEX, MAPPING_WITH_COLOR);
            client().prepareIndex(COLORED_INDEX)
                .setId("1")
                .setSource("tenant", "blue", "category", "colored-visible", "color", "red")
                .get();
            client().prepareIndex(COLORED_INDEX)
                .setId("2")
                .setSource("tenant", "red", "category", "colored-hidden", "color", "green")
                .get();
            refreshAndFlush(COLORED_INDEX);
        }
        createIndexWithDocuments(PLAIN_INDEX, "blue", "plain-blue", "red", "plain-red");

        PPLResponse response = executePpl("source = analytics-mapping-dls-* | fields category, color | sort category");

        assertEquals(3, response.getRows().size());
        assertArrayEquals(new Object[] { "colored-visible", "red" }, response.getRows().get(0));
        assertArrayEquals(new Object[] { "plain-blue", null }, response.getRows().get(1));
        assertArrayEquals(new Object[] { "plain-red", null }, response.getRows().get(2));
    }

    public void testRuleRestrictsEachInputOfJoin() {
        assertCategories(
            "source = "
                + UNRESTRICTED_INDEX
                + " as l | inner join left=l right=r on l.tenant = r.tenant "
                + BLUE_INDEX
                + " as r | fields r.category",
            "blue-visible"
        );
    }

    public void testRuleRestrictsAppendedSubsearch() {
        assertCategories(
            "source = " + UNRESTRICTED_INDEX + " | append [ source = " + BLUE_INDEX + " ] | fields category | sort category",
            "blue-unrestricted",
            "blue-visible",
            "red-unrestricted"
        );
    }

    public void testRuleRestrictsSubsearchInFilter() {
        assertCategories(
            "source = " + UNRESTRICTED_INDEX + " | where tenant in [ source = " + BLUE_INDEX + " | fields tenant ] | fields category",
            "blue-unrestricted"
        );
    }

    public void testRuleRestrictsLookupTable() {
        PPLResponse response = executePpl(
            "source = "
                + UNRESTRICTED_INDEX
                + " | fields tenant, category | lookup "
                + BLUE_INDEX
                + " tenant REPLACE category AS looked_up | fields category, looked_up | sort category"
        );
        assertEquals(2, response.getRows().size());
        assertArrayEquals(new Object[] { "blue-unrestricted", "blue-visible" }, response.getRows().get(0));
        assertArrayEquals(new Object[] { "red-unrestricted", null }, response.getRows().get(1));
    }

    public void testRuleRestrictsSearch() {
        SearchHit hit = executeSearch(BLUE_INDEX, new SearchSourceBuilder());

        assertEquals(Map.of("tenant", "blue", "category", "blue-visible"), hit.getSourceAsMap());
    }

    public void testUntranslatableRuleFailsQuery() {
        assertPplFailure(
            "source = " + UNSUPPORTED_RULE_INDEX + " | fields category",
            "The document-level read access policy cannot be applied by the analytics engine"
        );
    }

    public void testGetReturnsDocumentNotAllowedByRuleAsNotFound() {
        for (boolean realtime : new boolean[] { false, true }) {
            GetResponse allowed = client().prepareGet(BLUE_INDEX, "blue-visible").setRealtime(realtime).get();
            assertTrue("realtime=" + realtime, allowed.isExists());
            assertEquals(Map.of("tenant", "blue", "category", "blue-visible"), allowed.getSourceAsMap());
            assertFalse(
                "realtime=" + realtime,
                client().prepareGet(BLUE_INDEX, "blue-index-hidden").setRealtime(realtime).get().isExists()
            );
            assertTrue(
                "realtime=" + realtime,
                client().prepareGet(UNRESTRICTED_INDEX, "red-unrestricted").setRealtime(realtime).get().isExists()
            );
        }
    }

    public void testMgetAppliesRuleOfEachItem() {
        MultiGetResponse response = client().prepareMultiGet()
            .add(new MultiGetRequest.Item(BLUE_INDEX, "blue-visible"))
            .add(new MultiGetRequest.Item(BLUE_INDEX, "blue-index-hidden"))
            .add(new MultiGetRequest.Item(GREEN_INDEX, "green-visible"))
            .add(new MultiGetRequest.Item(UNRESTRICTED_INDEX, "red-unrestricted"))
            .get();

        boolean[] expectedExists = { true, false, true, true };
        for (int i = 0; i < expectedExists.length; i++) {
            assertFalse("item " + i, response.getResponses()[i].isFailed());
            assertEquals("item " + i, expectedExists[i], response.getResponses()[i].getResponse().isExists());
        }
    }

    public void testRealtimeGetDoesNotReturnDocumentOnlyInTranslog() {
        createAnalyticsIndex(REALTIME_GET_INDEX, MAPPING);
        client().prepareIndex(REALTIME_GET_INDEX).setId("blue-realtime").setSource("tenant", "blue", "category", "blue-realtime").get();

        assertFalse(client().prepareGet(REALTIME_GET_INDEX, "blue-realtime").setRealtime(true).get().isExists());

        refresh(REALTIME_GET_INDEX);
        assertTrue(client().prepareGet(REALTIME_GET_INDEX, "blue-realtime").setRealtime(true).get().isExists());
    }

    private void assertCategories(String query, String... expectedCategories) {
        PPLResponse response = executePpl(query);
        assertEquals(
            query,
            Arrays.asList(expectedCategories),
            response.getRows().stream().map(row -> row[0]).toList()
        );
    }

    private static QueryBuilder ruleOf(String index) {
        return switch (index) {
            case BLUE_INDEX -> BLUE_RULE;
            case GREEN_INDEX -> GREEN_RULE;
            case UNSUPPORTED_RULE_INDEX -> UNSUPPORTED_RULE;
            case REALTIME_GET_INDEX -> BLUE_RULE;
            case COLORED_INDEX -> BLUE_RULE;
            default -> null;
        };
    }

    public static class TestAccessPolicyProviderPlugin extends Plugin implements AccessPolicyProviderPlugin {
        @Override
        public ReadAccessPolicyProvider getReadAccessPolicyProvider() {
            return new TestReadAccessPolicyProvider() {
                @Override
                public IndexReadAccessPolicy.DocumentLevel getDocumentLevelReadAccessPolicy(List<String> concreteIndices) {
                    return new TestDocumentLevelReadAccessPolicy(concreteIndices);
                }

                @Override
                public boolean hasAnyDocumentLevelAccessPolicyRestrictions() {
                    return true;
                }
            };
        }
    }

    /** Groups the concrete indices by their rules and fails closed for indices it does not cover. */
    private static class TestDocumentLevelReadAccessPolicy implements IndexReadAccessPolicy.DocumentLevel {
        private final Set<String> concreteIndices;

        TestDocumentLevelReadAccessPolicy(List<String> concreteIndices) {
            this.concreteIndices = Set.copyOf(concreteIndices);
        }

        @Override
        public boolean hasRestrictions() {
            return concreteIndices.stream().anyMatch(index -> ruleOf(index) != null);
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
            QueryBuilder rule = ruleOf(concreteIndex);
            return rule == null ? Rule.unrestricted() : Rule.of(rule);
        }

        @Override
        public Collection<IndexGroup> indexGroups() {
            Map<Rule, Set<String>> indicesByRule = new LinkedHashMap<>();
            for (String index : concreteIndices) {
                indicesByRule.computeIfAbsent(ruleForIndex(index), rule -> new LinkedHashSet<>()).add(index);
            }
            return indicesByRule.entrySet().stream().<IndexGroup>map(entry -> new IndexGroup() {
                @Override
                public Set<String> concreteIndices() {
                    return Set.copyOf(entry.getValue());
                }

                @Override
                public Rule rule() {
                    return entry.getKey();
                }
            }).toList();
        }
    }
}
