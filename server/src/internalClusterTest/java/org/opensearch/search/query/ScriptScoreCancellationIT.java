/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.query;

import org.opensearch.action.search.SearchResponse;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.plugins.Plugin;
import org.opensearch.script.MockScriptPlugin;
import org.opensearch.script.Script;
import org.opensearch.script.ScriptType;
import org.opensearch.search.SearchService;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

import static org.opensearch.index.query.QueryBuilders.matchAllQuery;
import static org.opensearch.index.query.QueryBuilders.scriptScoreQuery;

/**
 * Integration test for cancelling and timing out a {@code script_score} search that reads doc values. Without the
 * {@link org.opensearch.search.internal.ExitableDirectoryReader} vector/binary-doc-value wrapping, a timed-out or
 * cancelled search keeps scoring to the end of core's current scoring window (the first is 4,096 docs). With the
 * wrapping the search stops within about 1,000 docs, wherever the deadline lands.
 *
 * The index is one shard force-merged to one segment, and the script spins briefly per doc so the deadline falls
 * early in the segment. With {@code track_total_hits}, the reported total is the number of docs scored before the
 * search stopped.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.SUITE, numDataNodes = 1, supportsDedicatedMasters = false)
public class ScriptScoreCancellationIT extends OpenSearchIntegTestCase {

    private static final String INDEX = "script-score-cancel";
    private static final String FIELD = "f";
    private static final int NUM_DOCS = 20000;
    // core's first scoring window; without the fix a timeout/cancel is noticed no earlier than this.
    private static final int FIRST_WINDOW = 4096;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return Collections.singleton(SlowScriptPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal) {
        // The test framework randomizes low-level cancellation; pin it on so the reader-level check is active.
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal))
            .put(SearchService.LOW_LEVEL_CANCELLATION_SETTING.getKey(), true)
            .build();
    }

    public static class SlowScriptPlugin extends MockScriptPlugin {
        static final String SLOW = "slow_score";

        @Override
        protected Map<String, Function<Map<String, Object>, Object>> pluginScripts() {
            Map<String, Function<Map<String, Object>, Object>> scripts = new HashMap<>();
            scripts.put(SLOW, vars -> {
                // Spin about 1ms per doc so the deadline lands early in the segment, forcing many in-window docs.
                long end = System.nanoTime() + 1_000_000L;
                while (System.nanoTime() < end) {
                    // busy wait
                }
                return 1.0d;
            });
            return scripts;
        }
    }

    private void createSingleSegmentIndex() throws Exception {
        assertAcked(
            prepareCreate(INDEX).setSettings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            ).setMapping(FIELD, "type=double")
        );
        for (int i = 0; i < NUM_DOCS; i++) {
            client().prepareIndex(INDEX).setId(Integer.toString(i)).setSource(FIELD, (double) i).get();
        }
        client().admin().indices().prepareForceMerge(INDEX).setMaxNumSegments(1).get();
        refresh(INDEX);
    }

    private Script slowScript() {
        return new Script(ScriptType.INLINE, SlowScriptPlugin.NAME, SlowScriptPlugin.SLOW, Collections.emptyMap());
    }

    public void testTimeoutStopsWithinInterval() throws Exception {
        createSingleSegmentIndex();
        SearchResponse resp = client().prepareSearch(INDEX)
            .setQuery(scriptScoreQuery(matchAllQuery(), slowScript()))
            .setSize(0)
            .setTrackTotalHits(true)
            .setTimeout(TimeValue.timeValueMillis(200))
            .get();
        assertTrue("search should have timed out", resp.isTimedOut());
        long scored = resp.getHits().getTotalHits().value();
        assertTrue(
            "timed-out search scored " + scored + " docs; should stop well before core's first window of " + FIRST_WINDOW,
            scored < FIRST_WINDOW
        );
    }

    public void testTimeoutWithMinScoreStopsWithinInterval() throws Exception {
        createSingleSegmentIndex();
        SearchResponse resp = client().prepareSearch(INDEX)
            .setQuery(scriptScoreQuery(matchAllQuery(), slowScript()).setMinScore(0.0f))
            .setSize(0)
            .setTrackTotalHits(true)
            .setTimeout(TimeValue.timeValueMillis(200))
            .get();
        assertTrue("search should have timed out", resp.isTimedOut());
        long scored = resp.getHits().getTotalHits().value();
        assertTrue(
            "timed-out (min_score) search scored " + scored + " docs; should stop well before " + FIRST_WINDOW,
            scored < FIRST_WINDOW
        );
    }

    public void testNoTimeoutScoresAllDocs() throws Exception {
        createSingleSegmentIndex();
        SearchResponse resp = client().prepareSearch(INDEX)
            .setQuery(scriptScoreQuery(matchAllQuery(), slowScript()))
            .setSize(0)
            .setTrackTotalHits(true)
            .get();
        assertFalse("search without a timeout should not report timed_out", resp.isTimedOut());
        assertEquals("all docs should be scored when nothing is cancelled", NUM_DOCS, resp.getHits().getTotalHits().value());
    }
}
