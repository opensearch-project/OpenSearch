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
import org.opensearch.index.fielddata.ScriptDocValues;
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
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;

/**
 * Integration test for cancelling and timing out a {@code script_score} search whose script reads binary doc values.
 * Without the {@link org.opensearch.search.internal.ExitableDirectoryReader} binary-doc-value wrapping, a timed-out or
 * cancelled search keeps scoring to the end of core's current scoring window (the first is 4,096 docs). With the
 * wrapping the search stops within about 1,000 docs, wherever the deadline lands.
 *
 * The index is one shard force-merged to one segment, and the script spins briefly per doc so the deadline falls
 * early in the segment. With {@code track_total_hits}, the reported total is the number of docs scored before the
 * search stopped. A binary field is used because that is one of the reads the fix wraps (k-NN's older vector formats
 * store vectors in binary doc values); a plain numeric script would only hit core's window check, which is out of
 * scope for this change.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.SUITE, numDataNodes = 1, supportsDedicatedMasters = false)
public class ScriptScoreCancellationIT extends OpenSearchIntegTestCase {

    private static final String INDEX = "script-score-cancel";
    private static final String FIELD = "bdv";
    private static final int NUM_DOCS = 20000;
    // core's first scoring window; without the fix a timeout/cancel is noticed no earlier than this.
    private static final int FIRST_WINDOW = 4096;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return Collections.singleton(SlowBinaryScriptPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal) {
        // The test framework randomizes low-level cancellation; pin it on so the reader-level check is active.
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal))
            .put(SearchService.LOW_LEVEL_CANCELLATION_SETTING.getKey(), true)
            .build();
    }

    public static class SlowBinaryScriptPlugin extends MockScriptPlugin {
        static final String SLOW = "slow_binary_score";

        @Override
        protected Map<String, Function<Map<String, Object>, Object>> pluginScripts() {
            Map<String, Function<Map<String, Object>, Object>> scripts = new HashMap<>();
            scripts.put(SLOW, vars -> {
                // Touch the binary doc values so the read goes through the (wrapped) reader, then spin ~1ms per doc so
                // the deadline lands early in the segment, forcing many in-window docs.
                Map<?, ?> doc = (Map<?, ?>) vars.get("doc");
                ScriptDocValues.BytesRefs values = (ScriptDocValues.BytesRefs) doc.get(FIELD);
                // Touch the binary doc values so the read goes through the wrapped reader, and spin ~2ms per doc with a
                // side effect the JIT can't elide, so a 20,000-doc scan (~40s) cannot finish before the 100ms deadline.
                long acc = values.size();
                long end = System.nanoTime() + 2_000_000L;
                while (System.nanoTime() < end) {
                    acc += System.nanoTime();
                }
                return 1.0d + (acc & 1L);
            });
            return scripts;
        }
    }

    private void createSingleSegmentIndex() throws Exception {
        assertAcked(
            prepareCreate(INDEX).setSettings(
                Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1).put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            ).setMapping(FIELD, "type=binary,doc_values=true")
        );
        for (int i = 0; i < NUM_DOCS; i++) {
            // store a small base64 payload so the field has a binary doc value per doc
            client().prepareIndex(INDEX).setId(Integer.toString(i)).setSource(FIELD, "AQID").get();
        }
        client().admin().indices().prepareForceMerge(INDEX).setMaxNumSegments(1).get();
        refresh(INDEX);
    }

    private Script slowScript() {
        return new Script(ScriptType.INLINE, SlowBinaryScriptPlugin.NAME, SlowBinaryScriptPlugin.SLOW, Collections.emptyMap());
    }

    public void testTimeoutStopsWithinInterval() throws Exception {
        createSingleSegmentIndex();
        SearchResponse resp = client().prepareSearch(INDEX)
            .setQuery(scriptScoreQuery(matchAllQuery(), slowScript()))
            .setSize(10)
            .setTrackTotalHits(true)
            .setTimeout(TimeValue.timeValueMillis(100))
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
            .setSize(10)
            .setTrackTotalHits(true)
            .setTimeout(TimeValue.timeValueMillis(100))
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
