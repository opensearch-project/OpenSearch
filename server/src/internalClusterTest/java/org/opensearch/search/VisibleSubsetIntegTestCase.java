/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search;

import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchType;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.internal.VisibleSubsetQueryBuilder;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertNoFailures;

/**
 * Compares scores through a declared visible subset of the index {@link #DOCS} with scores on the index
 * {@link #REFERENCE}, which holds only the visible documents with the same shards and routing.
 */
public abstract class VisibleSubsetIntegTestCase extends OpenSearchIntegTestCase {

    /** The index with every document. */
    protected static final String DOCS = "docs";
    /** The index with only the visible documents. */
    protected static final String REFERENCE = "reference";
    /** The tenant of the visible documents. */
    protected static final String VISIBLE = "one";

    @Override
    protected Settings featureFlagSettings() {
        return Settings.builder().put(super.featureFlagSettings()).put(FeatureFlags.VISIBLE_SUBSET_STATISTICS, true).build();
    }

    /**
     * Creates both indices with the same settings and mapping.
     *
     * @param settings the index settings
     * @param mapping the mapping as field and definition pairs
     */
    protected void createIndices(Settings settings, String... mapping) {
        for (String index : List.of(DOCS, REFERENCE)) {
            assertAcked(prepareCreate(index).setSettings(settings).setMapping(mapping));
        }
    }

    /**
     * Indexes a document into {@link #DOCS} and, when its tenant is {@link #VISIBLE}, into {@link #REFERENCE}.
     *
     * @param id the id, or null for a generated one
     * @param routing the routing
     * @param source the source, with the field tenant
     */
    protected void index(String id, String routing, Map<String, Object> source) {
        for (String index : VISIBLE.equals(source.get("tenant")) ? List.of(DOCS, REFERENCE) : List.of(DOCS)) {
            client().prepareIndex(index).setId(id).setRouting(routing).setSource(source).get();
        }
    }

    /**
     * The query, with the subset declared as a mandatory filter.
     *
     * @param text the query to score with
     * @param subset the filter that admits the visible documents
     * @return the scoped query
     */
    protected static QueryBuilder scoped(QueryBuilder text, QueryBuilder subset) {
        return QueryBuilders.boolQuery().must(text).filter(new VisibleSubsetQueryBuilder(subset));
    }

    /**
     * The query, scoped to the documents of tenant {@link #VISIBLE}.
     *
     * @param text the query to score with
     * @return the scoped query
     */
    protected static QueryBuilder scoped(QueryBuilder text) {
        return scoped(text, QueryBuilders.termQuery("tenant", VISIBLE));
    }

    /**
     * Searches without failures.
     *
     * @param index the index
     * @param type the search type
     * @param query the query
     * @return the score of each hit, by id
     */
    protected Map<String, Float> scores(String index, SearchType type, QueryBuilder query) {
        SearchResponse response = client().prepareSearch(index).setSearchType(type).setQuery(query).setSize(100).get();
        assertNoFailures(response);
        Map<String, Float> scores = new HashMap<>();
        response.getHits().forEach(hit -> scores.put(hit.getId(), hit.getScore()));
        return scores;
    }

    /**
     * Asserts the same hits, each with the same score up to 1e-5.
     *
     * @param label describes the comparison
     * @param expected the scores on {@link #REFERENCE}
     * @param actual the scores through the subset
     */
    protected static void assertSameScores(String label, Map<String, Float> expected, Map<String, Float> actual) {
        assertEquals(label + ": same documents", expected.keySet(), actual.keySet());
        for (Map.Entry<String, Float> hit : expected.entrySet()) {
            assertEquals(label + ": score of document " + hit.getKey(), hit.getValue(), actual.get(hit.getKey()), 1e-5f);
        }
    }
}
