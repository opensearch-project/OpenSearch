/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search;

import org.opensearch.ExceptionsHelper;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.internal.VisibleSubsetQueryBuilder;
import org.opensearch.test.OpenSearchIntegTestCase;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertHitCount;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertNoFailures;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.containsString;

/** With the experimental feature flag at its default, off, a search cannot declare a visible subset. */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 2)
public class VisibleSubsetDisabledIT extends OpenSearchIntegTestCase {

    public void testTheMarkerIsRejectedAndSearchesAreUnchanged() {
        assertFalse(FeatureFlags.isEnabled(FeatureFlags.VISIBLE_SUBSET_STATISTICS_SETTING));
        assertAcked(prepareCreate("docs").setMapping("tenant", "type=keyword", "body", "type=text"));
        client().prepareIndex("docs").setSource("tenant", "one", "body", "blue").get();
        client().prepareIndex("docs").setSource("tenant", "two", "body", "blue").get();
        refresh();

        QueryBuilder text = QueryBuilders.termQuery("body", "blue");
        SearchResponse plain = client().prepareSearch("docs").setQuery(QueryBuilders.boolQuery().must(text)).get();
        assertNoFailures(plain);
        assertHitCount(plain, 2);

        QueryBuilder marked = QueryBuilders.boolQuery()
            .must(text)
            .filter(new VisibleSubsetQueryBuilder(QueryBuilders.termQuery("tenant", "one")));
        Exception e = expectThrows(Exception.class, () -> client().prepareSearch("docs").setQuery(marked).get());
        // A node that receives the marker over the wire cannot read it; a node that runs it locally rejects it.
        assertThat(
            ExceptionsHelper.stackTrace(e),
            anyOf(containsString("[" + VisibleSubsetQueryBuilder.NAME + "]"), containsString(FeatureFlags.VISIBLE_SUBSET_STATISTICS))
        );
    }
}
