/* SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.profile;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchType;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.test.MockLogAppender;
import org.opensearch.test.OpenSearchSingleNodeTestCase;

import java.util.function.Supplier;

import static org.opensearch.action.support.WriteRequest.RefreshPolicy.IMMEDIATE;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

public class SearchQueueWaitProfilerIT extends OpenSearchSingleNodeTestCase {

    private static final String QUERY_LOGGER = "index.search.slowlog.query";
    private static final String FETCH_LOGGER = "index.search.slowlog.fetch";
    private static final String NO_QUEUE_WAIT = ".*queue_wait\\[-1\\], queue_wait_millis\\[-1\\].*";
    private static final String MEASURED_QUEUE_WAIT = ".*queue_wait\\[[0-9][^\\]]*\\], queue_wait_millis\\[[0-9]+\\].*";

    public void testSingleShardFetchRunsInlineWithoutItsOwnQueueWait() throws Exception {
        SearchResponse response = searchWithSlowLog(1, NO_QUEUE_WAIT);

        assertEquals(1, response.getProfileResults().size());
        ProfileShardResult profile = response.getProfileResults().values().iterator().next();
        assertFalse(profile.getFetchProfileResult().getFetchProfileResults().isEmpty());
        assertThat(profile.getQueryQueueWaitNanos(), greaterThanOrEqualTo(0L));
        assertEquals(-1L, profile.getFetchQueueWaitNanos());
    }

    public void testSeparateFetchQueueWaitSurvivesProfileMerge() throws Exception {
        SearchResponse response = searchWithSlowLog(2, MEASURED_QUEUE_WAIT);

        assertEquals(2, response.getProfileResults().size());
        int shardsWithFetchProfile = 0;
        for (ProfileShardResult profile : response.getProfileResults().values()) {
            assertThat(profile.getQueryQueueWaitNanos(), greaterThanOrEqualTo(0L));
            if (profile.getFetchProfileResult().getFetchProfileResults().isEmpty()) {
                assertEquals(-1L, profile.getFetchQueueWaitNanos());
            } else {
                shardsWithFetchProfile++;
                assertThat(profile.getFetchQueueWaitNanos(), greaterThanOrEqualTo(0L));
            }
        }
        assertEquals(1, shardsWithFetchProfile);
    }

    public void testSingleShardScrollContinuationFetchRunsInline() throws Exception {
        createSlowLogIndex(1, 2);
        TimeValue keepAlive = TimeValue.timeValueMinutes(1);
        SearchResponse firstPage = client().prepareSearch("test").setSize(1).setScroll(keepAlive).get();
        String scrollId = firstPage.getScrollId();
        try {
            assertEquals(1, firstPage.getHits().getHits().length);
            // Only capture logs for the continuation, which uses the combined query+fetch scroll action.
            SearchResponse secondPage = assertSlowLog(
                NO_QUEUE_WAIT,
                () -> client().prepareSearchScroll(firstPage.getScrollId()).setScroll(keepAlive).get()
            );
            scrollId = secondPage.getScrollId();
            assertNotEquals(firstPage.getHits().getAt(0).getId(), secondPage.getHits().getAt(0).getId());
        } finally {
            client().prepareClearScroll().addScrollId(scrollId).get();
        }
    }

    private SearchResponse searchWithSlowLog(int shards, String fetchPattern) throws Exception {
        createSlowLogIndex(shards, 1);
        return assertSlowLog(
            fetchPattern,
            () -> client().prepareSearch("test").setProfile(true).setSearchType(SearchType.QUERY_THEN_FETCH).get()
        );
    }

    private void createSlowLogIndex(int shards, int documents) throws Exception {
        createIndex(
            "test",
            Settings.builder()
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, shards)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                .put("index.search.slowlog.threshold.query.trace", "0ms")
                .put("index.search.slowlog.threshold.fetch.trace", "0ms")
                .put("index.search.slowlog.level", "TRACE")
                .build()
        );
        ensureGreen();
        for (int i = 0; i < documents; i++) {
            client().prepareIndex("test").setId(Integer.toString(i)).setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();
        }
    }

    private SearchResponse assertSlowLog(String fetchPattern, Supplier<SearchResponse> search) throws Exception {
        try (
            MockLogAppender appender = MockLogAppender.createForLoggers(
                LogManager.getLogger(QUERY_LOGGER),
                LogManager.getLogger(FETCH_LOGGER)
            )
        ) {
            appender.addExpectation(
                new MockLogAppender.PatternSeenEventExpectation("query queue wait", QUERY_LOGGER, Level.TRACE, MEASURED_QUEUE_WAIT)
            );
            appender.addExpectation(
                new MockLogAppender.PatternSeenEventExpectation("fetch queue wait", FETCH_LOGGER, Level.TRACE, fetchPattern)
            );
            SearchResponse response = search.get();
            assertEquals(0, response.getFailedShards());
            assertEquals(1, response.getHits().getHits().length);
            appender.assertAllExpectationsMatched();
            return response;
        }
    }
}
