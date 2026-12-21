/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search;

import org.opensearch.action.search.SearchType;
import org.opensearch.common.settings.Settings;
import org.opensearch.index.query.MultiMatchQueryBuilder;
import org.opensearch.index.query.Operator;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;

import java.util.HashMap;
import java.util.Map;

/**
 * Compares, through the REST query builders, scores of random queries through a declared visible subset with scores
 * on an index that holds only the visible documents, with the same shards and routing. The query types and exclusions
 * are those of {@code VisibleSubsetScoringOracleTests}, which covers them at the Lucene level with more variation.
 */
public class VisibleSubsetScoringOracleIT extends VisibleSubsetIntegTestCase {

    private static final String[] WORDS = { "ab", "ac", "ad", "ba", "bb", "ca" };
    private static final String[] FIELDS = { "title", "body", "notes" };

    public void testScoresMatchAPhysicallyFilteredIndex() {
        createIndices(
            Settings.builder().put("index.number_of_shards", 2).put("index.number_of_routing_shards", 2).build(),
            "tenant",
            "type=keyword",
            "title",
            "type=text",
            "body",
            "type=text",
            "notes",
            "type=text,norms=false"
        );
        int count = 20 + random().nextInt(30);
        for (int i = 0; i < count; i++) {
            Map<String, Object> source = new HashMap<>();
            source.put("tenant", randomBoolean() ? VISIBLE : "two");
            for (String field : FIELDS) {
                if (randomBoolean()) {
                    StringBuilder text = new StringBuilder();
                    for (int t = random().nextInt(6); t >= 0; t--) {
                        text.append(randomFrom(WORDS)).append(' ');
                    }
                    source.put(field, text.toString());
                }
            }
            index("d" + i, randomFrom("a", "b"), source);
        }
        refresh();

        for (int q = 0; q < 20; q++) {
            boolean dfs = randomBoolean();
            QueryBuilder query = randomQuery(dfs);
            SearchType type = dfs ? SearchType.DFS_QUERY_THEN_FETCH : SearchType.QUERY_THEN_FETCH;
            assertSameScores(type + " " + query, scores(REFERENCE, type, query), scores(DOCS, type, scoped(query)));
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
}
