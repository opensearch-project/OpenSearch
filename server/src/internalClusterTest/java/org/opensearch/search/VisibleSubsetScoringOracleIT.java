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
import org.opensearch.index.query.MultiMatchQueryBuilder;
import org.opensearch.index.query.Operator;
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
 * Compares, through the REST query builders, scores of random queries through a declared visible subset with scores
 * on an index that holds only the visible documents, with the same shards and routing. The query types and exclusions
 * are those of {@code VisibleSubsetScoringOracleTests}, which covers them at the Lucene level with more variation.
 */
public class VisibleSubsetScoringOracleIT extends OpenSearchIntegTestCase {

    private static final String[] WORDS = { "ab", "ac", "ad", "ba", "bb", "ca" };
    private static final String[] FIELDS = { "title", "body", "notes" };

    @Override
    protected Settings featureFlagSettings() {
        return Settings.builder().put(super.featureFlagSettings()).put(FeatureFlags.VISIBLE_SUBSET_STATISTICS, true).build();
    }

    public void testScoresMatchAPhysicallyFilteredIndex() {
        Settings settings = Settings.builder().put("index.number_of_shards", 2).put("index.number_of_routing_shards", 2).build();
        for (String index : List.of("docs", "reference")) {
            assertAcked(
                prepareCreate(index).setSettings(settings)
                    .setMapping("tenant", "type=keyword", "title", "type=text", "body", "type=text", "notes", "type=text,norms=false")
            );
        }
        int count = 20 + random().nextInt(30);
        for (int i = 0; i < count; i++) {
            boolean visible = randomBoolean();
            Map<String, Object> source = new HashMap<>();
            source.put("tenant", visible ? "one" : "two");
            for (String field : FIELDS) {
                if (randomBoolean()) {
                    StringBuilder text = new StringBuilder();
                    for (int t = random().nextInt(6); t >= 0; t--) {
                        text.append(randomFrom(WORDS)).append(' ');
                    }
                    source.put(field, text.toString());
                }
            }
            String routing = randomFrom("a", "b");
            for (String index : visible ? List.of("docs", "reference") : List.of("docs")) {
                client().prepareIndex(index).setId("d" + i).setRouting(routing).setSource(source).get();
            }
        }
        refresh();

        for (int q = 0; q < 20; q++) {
            boolean dfs = randomBoolean();
            QueryBuilder query = randomQuery(dfs);
            SearchType type = dfs ? SearchType.DFS_QUERY_THEN_FETCH : SearchType.QUERY_THEN_FETCH;
            Map<String, Float> expected = scores("reference", type, query);
            Map<String, Float> actual = scores(
                "docs",
                type,
                QueryBuilders.boolQuery().must(query).filter(new VisibleSubsetQueryBuilder(QueryBuilders.termQuery("tenant", "one")))
            );
            assertEquals(type + " " + query, expected.keySet(), actual.keySet());
            for (Map.Entry<String, Float> hit : expected.entrySet()) {
                assertEquals(type + " " + query + " " + hit.getKey(), hit.getValue(), actual.get(hit.getKey()), 1e-5f);
            }
        }
    }

    private QueryBuilder randomQuery(boolean dfs) {
        String text = randomFrom(WORDS) + " " + randomFrom(WORDS);
        // match_phrase and combined_fields are excluded under dfs, as in the unit test.
        switch (random().nextInt(dfs ? 7 : 9)) {
            case 0:
                return QueryBuilders.termQuery(randomFrom(FIELDS), randomFrom(WORDS));
            case 1:
                return QueryBuilders.matchQuery(randomFrom(FIELDS), text).operator(randomFrom(Operator.OR, Operator.AND));
            case 2:
                return QueryBuilders.multiMatchQuery(text, FIELDS).type(MultiMatchQueryBuilder.Type.BEST_FIELDS).tieBreaker(0.3f);
            case 3:
                return QueryBuilders.multiMatchQuery(text, "title^2", "body", "notes").type(MultiMatchQueryBuilder.Type.MOST_FIELDS);
            case 4:
                return QueryBuilders.boolQuery()
                    .should(QueryBuilders.matchQuery("title", text))
                    .should(QueryBuilders.termQuery("body", randomFrom(WORDS)))
                    .mustNot(QueryBuilders.termQuery("notes", randomFrom(WORDS)));
            case 5:
                return QueryBuilders.prefixQuery(randomFrom(FIELDS), randomFrom("a", "b"));
            case 6:
                return QueryBuilders.wildcardQuery(randomFrom(FIELDS), randomFrom("?b", "a*"));
            case 7:
                return QueryBuilders.matchPhraseQuery(randomFrom("title", "body"), text);
            default:
                return QueryBuilders.combinedFieldsQuery(text, "title^2", "body");
        }
    }

    private Map<String, Float> scores(String index, SearchType type, QueryBuilder query) {
        SearchResponse response = client().prepareSearch(index).setSearchType(type).setQuery(query).setSize(100).get();
        assertNoFailures(response);
        Map<String, Float> scores = new HashMap<>();
        response.getHits().forEach(hit -> scores.put(hit.getId(), hit.getScore()));
        return scores;
    }
}
