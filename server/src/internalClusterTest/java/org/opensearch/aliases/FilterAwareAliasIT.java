/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.aliases;

import org.apache.lucene.search.join.ScoreMode;
import org.opensearch.action.admin.indices.alias.Alias;
import org.opensearch.action.admin.indices.alias.IndicesAliasesRequest.AliasActions;
import org.opensearch.action.bulk.BulkRequestBuilder;
import org.opensearch.action.search.CreatePitAction;
import org.opensearch.action.search.CreatePitRequest;
import org.opensearch.action.search.CreatePitResponse;
import org.opensearch.action.search.DeletePitAction;
import org.opensearch.action.search.DeletePitRequest;
import org.opensearch.action.search.SearchRequestBuilder;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchType;
import org.opensearch.action.support.WriteRequest.RefreshPolicy;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.builder.PointInTimeBuilder;
import org.opensearch.search.internal.VisibleSubsetQueryBuilder;
import org.opensearch.search.profile.ProfileResult;
import org.opensearch.search.profile.ProfileShardResult;
import org.opensearch.search.profile.query.QueryProfileShardResult;
import org.opensearch.search.rescore.QueryRescorerBuilder;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertHitCount;

/**
 * End-to-end verification of the filter-aware alias feature.
 * <p>
 * A term that appears only in documents outside an alias's filter still contributes to that term's
 * corpus-wide document frequency, which affects its BM25 IDF. With the default mode
 * ({@code scoring_mode: unfiltered_stats}) the query is scored over every document in the
 * shard before the alias filter is applied, so a term's score reflects documents the alias excludes.
 * <p>
 * With {@code scoring_mode: no_stats} every hit takes a constant score, so no corpus statistics are read. With
 * {@code scoring_mode: filtered_stats} the statistics are counted over only the documents the alias admits, so a
 * term confined to excluded documents scores the same as a term that appears nowhere, and scores equal those of a
 * physically filtered index.
 */
public class FilterAwareAliasIT extends OpenSearchIntegTestCase {

    @Override
    protected Settings featureFlagSettings() {
        return Settings.builder().put(super.featureFlagSettings()).put(FeatureFlags.VISIBLE_SUBSET_STATISTICS, true).build();
    }

    private static final String INDEX = "patients";
    private static final String VISIBLE_DEPT = "cardiology";
    private static final String RESTRICTED_DEPT = "oncology";
    // A term placed only in the restricted (filtered-out) subset.
    private static final String RESTRICTED_TERM = "infarction";
    // A term that appears in no document at all.
    private static final String ABSENT_TERM = "zzqxkjpwvbm";

    /** Build a corpus where RESTRICTED_TERM appears only in filtered-out docs, plus a single visible
     *  sample doc that contains both the restricted term and the absent term. */
    private void buildCorpus() throws Exception {
        buildCorpus(200);
    }

    /**
     * As {@link #buildCorpus()}, with the number of restricted documents under the caller's control. The visible
     * subset stays at 21 documents, so {@code restrictedDocs} sets how selective the view is.
     */
    private void buildCorpus(int restrictedDocs) throws Exception {
        assertAcked(
            prepareCreate(INDEX).setMapping("dept", "type=keyword", "content", "type=text")
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
        );

        // Many restricted docs carrying the restricted term -> raises its corpus-wide df.
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < restrictedDocs; i++) {
            bulk.add(
                client().prepareIndex(INDEX).setSource("dept", RESTRICTED_DEPT, "content", "filler " + RESTRICTED_TERM + " noise" + i)
            );
        }
        assertFalse(bulk.get().hasFailures());
        // A handful of visible docs (without the restricted term of their own).
        for (int i = 0; i < 20; i++) {
            client().prepareIndex(INDEX).setSource("dept", VISIBLE_DEPT, "content", "cardio note " + i).get();
        }
        // One visible sample doc containing BOTH the restricted term and the absent term.
        client().prepareIndex(INDEX)
            .setSource("dept", VISIBLE_DEPT, "content", "sample " + RESTRICTED_TERM + " " + ABSENT_TERM)
            .setRefreshPolicy(RefreshPolicy.IMMEDIATE)
            .get();
        refresh(INDEX);
    }

    private void addAlias(String alias, String scoringMode) {
        AliasActions add = AliasActions.add().index(INDEX).alias(alias).filter(QueryBuilders.termQuery("dept", VISIBLE_DEPT));
        if (scoringMode != null) {
            add.scoringMode(scoringMode);
        }
        assertAcked(client().admin().indices().prepareAliases().addAliasAction(add));
    }

    /** Score of the visible sample doc when the given view is queried for {@code term}. */
    private float sampleScore(String view, String term) {
        SearchResponse resp = client().prepareSearch(view).setQuery(QueryBuilders.matchQuery("content", term)).setSize(1).get();
        if (resp.getHits().getTotalHits().value() == 0) {
            return 0f;
        }
        return resp.getHits().getHits()[0].getScore();
    }

    public void testNoStatsScoresOverVisibleSubsetOnly() throws Exception {
        buildCorpus();
        addAlias("view_post", "unfiltered_stats"); // today's behavior (default)
        addAlias("view_pre", "no_stats");   // filter-aware

        // Both views expose exactly the visible cardiology subset (21 docs).
        assertHitCount(client().prepareSearch("view_post").setSize(0).get(), 21);
        assertHitCount(client().prepareSearch("view_pre").setSize(0).get(), 21);

        // --- UNFILTERED_STATS: the restricted term scores LOWER than the absent term, because the
        // filtered-out docs raise its df and lower its IDF. Scores depend on excluded docs.
        float postRestricted = sampleScore("view_post", RESTRICTED_TERM);
        float postAbsent = sampleScore("view_post", ABSENT_TERM);
        assertTrue("sample must be found for the restricted term via the unfiltered_stats alias", postRestricted > 0f);
        assertTrue("sample must be found for the absent term via the unfiltered_stats alias", postAbsent > 0f);
        assertTrue(
            "unfiltered_stats: restricted-term score (" + postRestricted + ") sits below absent-term score (" + postAbsent + ")",
            postRestricted < postAbsent
        );

        // --- NO_STATS: the restricted term now scores the SAME as the absent term, because scoring
        // only ever saw the visible subset. Scores are independent of the excluded docs.
        float preRestricted = sampleScore("view_pre", RESTRICTED_TERM);
        float preAbsent = sampleScore("view_pre", ABSENT_TERM);
        assertTrue("sample must be found for the restricted term via the no_stats alias", preRestricted > 0f);
        assertTrue("sample must be found for the absent term via the no_stats alias", preAbsent > 0f);
        assertEquals(
            "no_stats: restricted and absent terms must score the same over the visible subset",
            preAbsent,
            preRestricted,
            0.0001f
        );

        // And concretely: the score difference present under unfiltered_stats is gone under no_stats.
        float postGap = postAbsent - postRestricted;
        float preGap = Math.abs(preAbsent - preRestricted);
        assertTrue("no_stats score gap (" + preGap + ") must be far smaller than unfiltered_stats gap (" + postGap + ")", preGap < postGap);
    }

    /** Score of the visible sample doc for a match_phrase_prefix query on {@code prefix}. */
    private float prefixSampleScore(String view, String prefix) {
        SearchResponse resp = client().prepareSearch(view)
            .setQuery(QueryBuilders.matchPhrasePrefixQuery("content", prefix))
            .setSize(1)
            .get();
        if (resp.getHits().getTotalHits().value() == 0) {
            return 0f;
        }
        return resp.getHits().getHits()[0].getScore();
    }

    /**
     * Prefix scoring over the visible subset. A {@code match_phrase_prefix} query expands a prefix
     * against the term dictionary and scores the result; under unfiltered_stats that score reflects the
     * expanded term's whole-shard {@code df}, so a prefix that resolves to a term common in the
     * restricted subset (here "infarc" -&gt; "infarction", in 200 restricted docs) scores measurably
     * lower than a prefix that resolves only within the visible sample ("zzqxk" -&gt; the absent term).
     * <p>
     * Under no_stats (constant_score) the prefix expansion is scored without whole-shard IDF, so the
     * two prefixes score identically -- prefix scoring is a function of the visible subset alone.
     * (Term-dictionary <em>enumeration</em> APIs that surface raw terms -- terms/suggest/_termvectors --
     * are a separate surface and are not covered here.)
     */
    public void testNoStatsPrefixScoresOverVisibleSubsetOnly() throws Exception {
        buildCorpus();
        addAlias("pv_post", "unfiltered_stats");
        addAlias("pv_pre", "no_stats");

        // The visible sample doc contains both "infarction" (common in the restricted subset) and the absent term.
        String restrictedPrefix = "infarc";  // -> infarction (df raised by 200 restricted docs)
        String absentPrefix = "zzqxk";        // -> absent term, present only in the visible sample

        // unfiltered_stats: the restricted-subset prefix scores below the absent prefix.
        float postRestricted = prefixSampleScore("pv_post", restrictedPrefix);
        float postAbsent = prefixSampleScore("pv_post", absentPrefix);
        assertTrue("sample found for restricted prefix via unfiltered_stats", postRestricted > 0f);
        assertTrue("sample found for absent prefix via unfiltered_stats", postAbsent > 0f);
        assertTrue(
            "unfiltered_stats prefix scoring: restricted-prefix (" + postRestricted + ") < absent-prefix (" + postAbsent + ")",
            postRestricted < postAbsent
        );

        // no_stats: the two prefixes score identically -- whole-shard df does not enter the score.
        float preRestricted = prefixSampleScore("pv_pre", restrictedPrefix);
        float preAbsent = prefixSampleScore("pv_pre", absentPrefix);
        assertTrue("sample found for restricted prefix via no_stats", preRestricted > 0f);
        assertTrue("sample found for absent prefix via no_stats", preAbsent > 0f);
        assertEquals("no_stats prefix scoring: restricted and absent prefixes must score the same", preAbsent, preRestricted, 0.0001f);
    }

    /**
     * The BM25 score through a {@code filtered_stats} alias must equal the score of the same query against a
     * physically filtered index that holds only the visible documents: the same {@code N} and {@code df}, not
     * merely lower ones.
     */
    public void testFilteredStatisticsMatchPhysicallyFilteredIndex() throws Exception {
        assertFilteredStatisticsMatchPhysicallyFilteredIndex(200);   // 21 visible of 221 documents
    }

    /**
     * The same equivalence, on a highly selective view: 21 visible of 2,021 documents, about 1%. Cost scales with
     * the size of the view rather than the size of the index, so a selective view exercises a very different ratio
     * of visible to total documents, and the statistics must come out identical either way.
     */
    public void testFilteredStatisticsMatchPhysicallyFilteredIndexForSelectiveView() throws Exception {
        assertFilteredStatisticsMatchPhysicallyFilteredIndex(2000);
    }

    private void assertFilteredStatisticsMatchPhysicallyFilteredIndex(int restrictedDocs) throws Exception {
        buildCorpus(restrictedDocs);
        addAlias("fs_pre", "filtered_stats");

        // Build a physical "visible-only" index: reindex just the cardiology docs. This is the
        // ground truth for what visible-subset statistics should be.
        assertAcked(
            prepareCreate("patients_visible_only").setMapping("dept", "type=keyword", "content", "type=text")
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
        );
        SearchResponse all = client().prepareSearch(INDEX).setQuery(QueryBuilders.termQuery("dept", VISIBLE_DEPT)).setSize(100).get();
        for (org.opensearch.search.SearchHit hit : all.getHits().getHits()) {
            client().prepareIndex("patients_visible_only").setSource(hit.getSourceAsMap()).get();
        }
        refresh("patients_visible_only");

        // Score the sample doc for the restricted-subset term through the filtered-stats alias...
        float aliasScore = sampleScore("fs_pre", RESTRICTED_TERM);
        // ...vs the same query against the physically-filtered index.
        float physicalScore = sampleScore("patients_visible_only", RESTRICTED_TERM);

        assertTrue("sample found via filtered-stats alias", aliasScore > 0f);
        assertTrue("sample found via physical visible-only index", physicalScore > 0f);
        assertEquals("filtered_stats score must equal the physically-filtered index score (same N, df)", physicalScore, aliasScore, 0.01f);
    }

    /**
     * Visible-subset statistics are summed per segment, so a multi-segment shard exercises a different code path than
     * the effectively single-segment corpora the other tests build. This indexes in batches with a refresh after each
     * so the shard holds many segments, then asserts the same equivalence: filtered_stats must equal a physically
     * filtered index. Without this, dropping or double-counting one segment's contribution goes undetected.
     */
    public void testFilteredStatisticsAcrossManySegments() throws Exception {
        assertAcked(
            prepareCreate(INDEX).setMapping("dept", "type=keyword", "content", "type=text")
                .setSettings(
                    // The tiered merge policy collapses tiny segments immediately, which would make this test
                    // silently single-segment. A high segments-per-tier and a 1-byte floor keep the batches apart.
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put("index.merge.policy.segments_per_tier", 100)
                        .put("index.merge.policy.max_merge_at_once", 2)
                        .put("index.merge.policy.floor_segment", "1b")
                )
        );
        assertAcked(
            prepareCreate("patients_visible_only").setMapping("dept", "type=keyword", "content", "type=text")
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
        );
        // 10 batches, each flushed to its own segment by an explicit refresh
        for (int batch = 0; batch < 10; batch++) {
            BulkRequestBuilder bulk = client().prepareBulk();
            for (int i = 0; i < 50; i++) {
                int id = batch * 50 + i;
                bulk.add(
                    client().prepareIndex(INDEX).setSource("dept", RESTRICTED_DEPT, "content", "filler " + RESTRICTED_TERM + " n" + id)
                );
                bulk.add(client().prepareIndex(INDEX).setSource("dept", VISIBLE_DEPT, "content", "cardio note " + id));
                bulk.add(client().prepareIndex("patients_visible_only").setSource("dept", VISIBLE_DEPT, "content", "cardio note " + id));
            }
            assertFalse(bulk.get().hasFailures());
            refresh(INDEX);
            refresh("patients_visible_only");
        }
        client().prepareIndex(INDEX)
            .setSource("dept", VISIBLE_DEPT, "content", "sample " + RESTRICTED_TERM + " " + ABSENT_TERM)
            .setRefreshPolicy(RefreshPolicy.IMMEDIATE)
            .get();
        client().prepareIndex("patients_visible_only")
            .setSource("dept", VISIBLE_DEPT, "content", "sample " + RESTRICTED_TERM + " " + ABSENT_TERM)
            .setRefreshPolicy(RefreshPolicy.IMMEDIATE)
            .get();

        int segments = client().admin().indices().prepareSegments(INDEX).get().getIndices().get(INDEX).getShards().get(0).getShards()[0]
            .getSegments()
            .size();
        assertTrue("corpus must span several segments for this test to mean anything, got " + segments, segments > 1);

        addAlias("fs_multiseg", "filtered_stats");
        float aliasScore = sampleScore("fs_multiseg", RESTRICTED_TERM);
        float physicalScore = sampleScore("patients_visible_only", RESTRICTED_TERM);
        assertTrue("sample found via filtered-stats alias", aliasScore > 0f);
        assertEquals(
            "filtered_stats must equal the physically-filtered index across " + segments + " segments",
            physicalScore,
            aliasScore,
            0.01f
        );
    }

    /**
     * A term that exists in the index but in no visible document must return no hits, not fail the shard. Visible
     * statistics for such a term are zero, and reporting that to Lucene as "absent" is not equivalent: absent means
     * absent from the segment, so TermQuery.TermWeight leaves its scorer null while still building a scorer supplier
     * from the term's real postings, and the supplier throws when asked. Any tenant searching for a term they do not
     * have hits this, so it needs a test rather than only the equivalence assertions above.
     */
    public void testTermPresentInIndexButNotInViewReturnsNoHits() throws Exception {
        // Own index, not the shared one: this test writes thousands of documents, so keeping its corpus separate
        // stops it perturbing its neighbours.
        final String index = "patients_view_absent";
        assertAcked(
            prepareCreate(index).setMapping("dept", "type=keyword", "content", "type=text")
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
        );
        assertAcked(
            client().admin()
                .indices()
                .prepareAliases()
                .addAliasAction(
                    AliasActions.add()
                        .index(index)
                        .alias("fs_absent")
                        .filter(QueryBuilders.termQuery("dept", VISIBLE_DEPT))
                        .scoringMode("filtered_stats")
                )
        );
        // hidden_only_term is planted exclusively in filtered-out documents, so it is present in the index and
        // has zero visible occurrences. The corpus is spread over many segments and the view is large enough that
        // Lucene builds a bulk scorer for the term: that is the path which asks the scorer supplier for a scorer,
        // and a single-segment toy corpus never reaches it. size > 0 is required for the same reason.
        for (int batch = 0; batch < 8; batch++) {
            BulkRequestBuilder bulk = client().prepareBulk();
            for (int i = 0; i < 200; i++) {
                bulk.add(client().prepareIndex(index).setSource("dept", VISIBLE_DEPT, "content", "cardio bulk " + i));
                bulk.add(client().prepareIndex(index).setSource("dept", RESTRICTED_DEPT, "content", "hidden_only_term " + i));
            }
            assertFalse(bulk.get().hasFailures());
            refresh(index);
        }
        SearchResponse resp = client().prepareSearch("fs_absent")
            .setQuery(QueryBuilders.matchQuery("content", "hidden_only_term"))
            .setSize(10)
            .get();
        assertEquals("a term with no visible occurrences must match nothing", 0, resp.getHits().getHits().length);
        assertEquals("and must not fail the shard", 0, resp.getFailedShards());

        // Same shape with the absent term alongside a visible one, which is the multi-clause path.
        SearchResponse mixed = client().prepareSearch("fs_absent")
            .setQuery(QueryBuilders.matchQuery("content", "cardio hidden_only_term"))
            .setSize(10)
            .get();
        assertEquals("mixed visible and view-absent terms must not fail the shard", 0, mixed.getFailedShards());
        assertTrue("the visible term should still match", mixed.getHits().getHits().length > 0);

        // And under dfs, where per-shard statistics are summed on the coordinator. The floor the local path
        // substitutes must not be what the dfs phase reports, or the aggregated docFreq would move with the
        // number of shards holding the term in filtered-out documents.
        SearchResponse dfs = client().prepareSearch("fs_absent")
            .setSearchType(SearchType.DFS_QUERY_THEN_FETCH)
            .setQuery(QueryBuilders.matchQuery("content", "hidden_only_term"))
            .setSize(10)
            .get();
        assertEquals("dfs must not fail the shard either", 0, dfs.getFailedShards());
        assertEquals("and must still match nothing", 0, dfs.getHits().getHits().length);
    }

    /**
     * Small-view guardrail: filtered statistics cost O(visible postings) to build, so above a configured
     * visible-doc budget the request falls back to the default constant_score behavior instead of paying that
     * cost. Asserts both sides of the switch on the same corpus and alias: with a generous budget the sample
     * scores with real BM25 (not 1.0), and with a budget below the visible-subset size every hit scores exactly
     * 1.0, still scoped to the alias, just unranked.
     */
    public void testFilteredStatisticsGuardrailFallsBackToConstantScore() throws Exception {
        buildCorpus();
        addAlias("fs_guard", "filtered_stats");

        // Unlimited by default, so filtered_stats applies and the restricted-only term is scored with real
        // visible-subset BM25 rather than flattened.
        float rankedScore = sampleScore("fs_guard", RESTRICTED_TERM);
        assertTrue("sample found with no ceiling configured", rankedScore > 0f);
        assertNotEquals(
            "with filtered_stats applied the score should be real BM25, not the constant_score 1.0",
            1.0f,
            rankedScore,
            0.0001f
        );

        // A ceiling below the visible-subset size trips the guardrail, and the request falls back to
        // constant_score, which scores every hit exactly 1.0.
        setMaxVisibleDocs(1L);
        float guardedScore = sampleScore("fs_guard", RESTRICTED_TERM);
        assertEquals("guardrail should fall back to constant_score (flat 1.0)", 1.0f, guardedScore, 0.0001f);

        // The fallback still does not expose the filtered-out documents: a term confined to them is
        // indistinguishable from a term that exists nowhere.
        assertEquals(
            "fallback keeps scores independent of filtered-out documents",
            sampleScore("fs_guard", ABSENT_TERM),
            guardedScore,
            0.0001f
        );

        // A ceiling equal to the view's size still keeps ranking.
        setMaxVisibleDocs(21L); // the cardiology subset is 21 documents
        assertNotEquals("a ceiling of exactly the view's size keeps BM25 scoring", 1.0f, sampleScore("fs_guard", RESTRICTED_TERM), 0.0001f);

        // And removing the ceiling restores ranking, so the setting is live rather than read once at startup.
        setMaxVisibleDocs(-1L);
        assertNotEquals("clearing the ceiling should restore real BM25 scoring", 1.0f, sampleScore("fs_guard", RESTRICTED_TERM), 0.0001f);
    }

    private void setMaxVisibleDocs(long value) {
        assertAcked(
            client().admin()
                .indices()
                .prepareUpdateSettings(INDEX)
                .setSettings(Settings.builder().put("index.filter_aware_alias.filtered_stats.max_visible_docs", value))
        );
    }

    /** Build a multi-shard corpus for the dfs test. Same shape as {@link #buildCorpus()} but spread
     *  across several shards so dfs_query_then_fetch must aggregate per-shard statistics. */
    private void buildMultiShardCorpus(String index, int shards) throws Exception {
        assertAcked(
            prepareCreate(index).setMapping("dept", "type=keyword", "content", "type=text")
                .setSettings(Settings.builder().put("index.number_of_shards", shards).put("index.number_of_replicas", 0))
        );
        for (int i = 0; i < 200; i++) {
            client().prepareIndex(index).setSource("dept", RESTRICTED_DEPT, "content", "filler " + RESTRICTED_TERM + " noise" + i).get();
        }
        for (int i = 0; i < 20; i++) {
            client().prepareIndex(index).setSource("dept", VISIBLE_DEPT, "content", "cardio note " + i).get();
        }
        client().prepareIndex(index)
            .setSource("dept", VISIBLE_DEPT, "content", "sample " + RESTRICTED_TERM + " " + ABSENT_TERM)
            .setRefreshPolicy(RefreshPolicy.IMMEDIATE)
            .get();
        refresh(index);
    }

    /**
     * A6 - filtered statistics under {@code dfs_query_then_fetch} across multiple shards. In the DFS
     * search type the coordinator pre-aggregates term/collection statistics from every shard before the
     * query phase. For filtered_stats to be correct there, each shard's DFS-phase statistics must already
     * be restricted to the alias-filter subset, so the coordinator sums visible-only numbers rather than
     * whole-shard numbers. This test spreads the corpus across shards and asserts that, under
     * {@code DFS_QUERY_THEN_FETCH}, a term confined to the filtered-out subset still scores the same as an
     * absent term through a no_stats/filtered_stats alias -- i.e. the aggregated statistics reflect only
     * the visible subset.
     */
    public void testFilteredStatisticsUnderDfsAcrossShards() throws Exception {
        final String index = "patients_dfs";
        buildMultiShardCorpus(index, 3);
        assertAcked(
            client().admin()
                .indices()
                .prepareAliases()
                .addAliasAction(
                    AliasActions.add()
                        .index(index)
                        .alias("dfs_pre")
                        .filter(QueryBuilders.termQuery("dept", VISIBLE_DEPT))
                        .scoringMode("filtered_stats")
                )
                // Control view over the same corpus, scoring over the whole shard, so the assertion below is
                // comparing two aggregation paths rather than relying on a mode toggle.
                .addAliasAction(
                    AliasActions.add()
                        .index(index)
                        .alias("dfs_post")
                        .filter(QueryBuilders.termQuery("dept", VISIBLE_DEPT))
                        .scoringMode("unfiltered_stats")
                )
        );

        // DFS across 3 shards: the restricted-subset term and the absent term must score identically
        // through the filtered_stats alias -- only true if per-shard filtered stats aggregate correctly.
        float dfsRestricted = dfsSampleScore("dfs_pre", RESTRICTED_TERM);
        float dfsAbsent = dfsSampleScore("dfs_pre", ABSENT_TERM);
        assertTrue("sample found for restricted term under dfs", dfsRestricted > 0f);
        assertTrue("sample found for absent term under dfs", dfsAbsent > 0f);
        assertEquals(
            "dfs_query_then_fetch: aggregated filtered statistics must reflect only the visible subset",
            dfsAbsent,
            dfsRestricted,
            0.0001f
        );

        // Control: over the same corpus, a unfiltered_stats view aggregates whole-shard statistics, so the two terms
        // score differently. Without this the assertion above would also pass if filtered statistics were simply
        // never computed and both terms happened to tie.
        float ctrlRestricted = dfsSampleScore("dfs_post", RESTRICTED_TERM);
        float ctrlAbsent = dfsSampleScore("dfs_post", ABSENT_TERM);
        assertTrue("control view under dfs still resolves both terms", ctrlRestricted > 0f && ctrlAbsent > 0f);
        assertNotEquals(
            "control: whole-shard aggregated statistics must make the restricted and absent terms differ",
            ctrlAbsent,
            ctrlRestricted,
            0.0001f
        );
    }

    /** Score of the visible sample doc for {@code term}, forcing dfs_query_then_fetch. */
    private float dfsSampleScore(String view, String term) {
        SearchResponse resp = client().prepareSearch(view)
            .setSearchType(SearchType.DFS_QUERY_THEN_FETCH)
            .setQuery(QueryBuilders.matchQuery("content", term))
            .setSize(1)
            .get();
        if (resp.getHits().getTotalHits().value() == 0) {
            return 0f;
        }
        return resp.getHits().getHits()[0].getScore();
    }

    /**
     * A rescore query scores separately from the main query, so it must read no corpus statistics either: the visible
     * sample rescored on a term confined to excluded documents scores the same as on a term found only in the sample.
     */
    public void testNoStatsRescoreReadsNoCorpusStatistics() throws Exception {
        buildCorpus();
        addAlias("rescored", "no_stats");
        assertEquals(rescoredSampleScore("rescored", RESTRICTED_TERM), rescoredSampleScore("rescored", ABSENT_TERM), 0.0001f);
    }

    private float rescoredSampleScore(String view, String term) {
        SearchResponse response = client().prepareSearch(view)
            .setQuery(QueryBuilders.matchQuery("content", term))
            .addRescorer(new QueryRescorerBuilder(QueryBuilders.matchQuery("content", term)).windowSize(10))
            .get();
        assertHitCount(response, 1);
        return response.getHits().getAt(0).getScore();
    }

    /**
     * Under filtered_stats a rescore query reads the same scoped statistics as the main query: rescored on a term confined
     * to excluded documents, the visible sample scores like a term found only in the sample, and the score is real BM25.
     */
    public void testFilteredStatsRescoreUsesScopedStatistics() throws Exception {
        buildCorpus();
        addAlias("rescored_fs", "filtered_stats");
        float restricted = rescoredSampleScore("rescored_fs", RESTRICTED_TERM);
        assertEquals(rescoredSampleScore("rescored_fs", ABSENT_TERM), restricted, 0.0001f);
        assertNotEquals("filtered_stats keeps BM25 scoring rather than a constant", 2.0f, restricted, 0.0001f);
    }

    public void testCreateIndexAndTemplateKeepTheScoringMode() {
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate("created_scoped")
                .addAlias(new Alias("created_view").filter(QueryBuilders.termQuery("f", "v")).scoringMode("no_stats"))
        );
        assertAcked(
            client().admin()
                .indices()
                .preparePutTemplate("scoped_template")
                .setPatterns(List.of("templated_*"))
                .addAlias(new Alias("templated_view").filter(QueryBuilders.termQuery("f", "v")).scoringMode("no_stats"))
                .get()
        );
        assertAcked(client().admin().indices().prepareCreate("templated_1"));
        Metadata metadata = client().admin().cluster().prepareState().get().getState().metadata();
        assertEquals("no_stats", metadata.index("created_scoped").getAliases().get("created_view").scoringMode());
        assertEquals("no_stats", metadata.index("templated_1").getAliases().get("templated_view").scoringMode());
    }

    /**
     * A nested child is visible exactly when its root document is, so a nested query through a {@code filtered_stats}
     * alias must score as it does on a physically filtered index holding the visible documents and their children.
     */
    public void testNestedQueryScoresLikeAPhysicallyFilteredIndex() throws Exception {
        final String mapping = "{\"properties\":{\"dept\":{\"type\":\"keyword\"},"
            + "\"notes\":{\"type\":\"nested\",\"properties\":{\"text\":{\"type\":\"text\"}}}}}";
        for (String index : List.of("nested_all", "nested_visible_only")) {
            assertAcked(
                prepareCreate(index).setMapping(mapping)
                    .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
            );
        }
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < 30; i++) {
            boolean visible = i % 3 == 0;
            String note = visible ? "routine check " + i : "rare_finding rare_finding note " + i;
            for (String index : visible ? List.of("nested_all", "nested_visible_only") : List.of("nested_all")) {
                bulk.add(
                    client().prepareIndex(index)
                        .setId("d" + i)
                        .setSource(
                            Map.of(
                                "dept",
                                visible ? VISIBLE_DEPT : RESTRICTED_DEPT,
                                "notes",
                                List.of(Map.of("text", note), Map.of("text", "rare_finding once " + i))
                            )
                        )
                );
            }
        }
        assertFalse(bulk.get().hasFailures());
        assertAcked(
            client().admin()
                .indices()
                .prepareAliases()
                .addAliasAction(
                    AliasActions.add()
                        .index("nested_all")
                        .alias("nested_view")
                        .filter(QueryBuilders.termQuery("dept", VISIBLE_DEPT))
                        .scoringMode("filtered_stats")
                )
        );
        for (SearchType searchType : List.of(SearchType.QUERY_THEN_FETCH, SearchType.DFS_QUERY_THEN_FETCH)) {
            float alias = nestedTopScore("nested_view", searchType);
            float physical = nestedTopScore("nested_visible_only", searchType);
            assertTrue("real BM25, not a constant", alias != 1.0f);
            assertEquals(searchType + ": nested scores must equal the physically filtered index", physical, alias, 0.0001f);
        }
    }

    private float nestedTopScore(String target, SearchType searchType) {
        SearchResponse resp = client().prepareSearch(target)
            .setSearchType(searchType)
            .setQuery(QueryBuilders.nestedQuery("notes", QueryBuilders.matchQuery("notes.text", "rare_finding"), ScoreMode.Max))
            .setSize(1)
            .get();
        assertEquals(0, resp.getFailedShards());
        return resp.getHits().getHits()[0].getScore();
    }

    /** Scoping the statistics must not add the visible-subset filter to the profile a caller gets back. */
    public void testProfileShowsOnlyTheQueryTree() throws Exception {
        buildCorpus();
        addAlias("fs_profiled", "filtered_stats");
        SearchResponse resp = client().prepareSearch("fs_profiled")
            .setQuery(QueryBuilders.matchQuery("content", RESTRICTED_TERM))
            .setProfile(true)
            .get();
        assertEquals(0, resp.getFailedShards());
        for (ProfileShardResult shard : resp.getProfileResults().values()) {
            for (QueryProfileShardResult search : shard.getQueryProfileResults()) {
                assertEquals("one root: the query itself", 1, search.getQueryResults().size());
                assertEquals(
                    "the alias filter appears once, as a clause of the query",
                    1,
                    countDescriptions(search.getQueryResults().get(0), "dept:" + VISIBLE_DEPT)
                );
            }
        }
    }

    private static int countDescriptions(ProfileResult result, String description) {
        int count = description.equals(result.getLuceneDescription()) ? 1 : 0;
        for (ProfileResult child : result.getProfiledChildren()) {
            count += countDescriptions(child, description);
        }
        return count;
    }

    /**
     * Phrase weights dereference the statistics they are given, unlike a term weight, so under dfs a term or a field
     * with no admitted document on a shard must not reach them as null. Two shards, because a search of one shard
     * skips the dfs phase.
     */
    public void testDfsPhraseOnTermsAndFieldsOutsideTheViewReturnsNoHits() throws Exception {
        final String index = "patients_dfs_phrase";
        assertAcked(
            prepareCreate(index).setMapping("dept", "type=keyword", "content", "type=text", "outside_only", "type=text")
                .setSettings(Settings.builder().put("index.number_of_shards", 2).put("index.number_of_replicas", 0))
        );
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < 40; i++) {
            bulk.add(client().prepareIndex(index).setSource("dept", VISIBLE_DEPT, "content", "cardio note " + i));
            bulk.add(
                client().prepareIndex(index)
                    .setSource("dept", RESTRICTED_DEPT, "content", "hidden_only_term phrase " + i, "outside_only", "alpha beta")
            );
        }
        assertFalse(bulk.get().hasFailures());
        assertAcked(
            client().admin()
                .indices()
                .prepareAliases()
                .addAliasAction(
                    AliasActions.add()
                        .index(index)
                        .alias("fs_dfs_phrase")
                        .filter(QueryBuilders.termQuery("dept", VISIBLE_DEPT))
                        .scoringMode("filtered_stats")
                )
        );
        for (QueryBuilder query : List.of(
            QueryBuilders.matchPhraseQuery("content", "hidden_only_term phrase"),
            QueryBuilders.matchPhraseQuery("outside_only", "alpha beta")
        )) {
            SearchResponse resp = client().prepareSearch("fs_dfs_phrase")
                .setSearchType(SearchType.DFS_QUERY_THEN_FETCH)
                .setQuery(query)
                .setSize(10)
                .get();
            assertEquals(query + " must not fail a shard under dfs", 0, resp.getFailedShards());
            assertEquals(query + " must match nothing", 0, resp.getHits().getHits().length);
        }
    }

    /**
     * A filtered_stats alias and a filter that the request declares with {@link VisibleSubsetQueryBuilder}, as a plugin
     * does, combine: the statistics cover the documents that both admit, and the scores equal those of an index that
     * holds only those documents, under query_then_fetch and dfs_query_then_fetch.
     */
    public void testADeclaredFilterAndAFilteredStatsAliasScoreLikeTheirIntersection() throws Exception {
        buildIntersectionCorpus();
        for (SearchType type : List.of(SearchType.QUERY_THEN_FETCH, SearchType.DFS_QUERY_THEN_FETCH)) {
            Map<String, Float> expected = scores(client().prepareSearch("both_ref").setSearchType(type).setQuery(INTERSECTION_TEXT));
            Map<String, Float> actual = scores(client().prepareSearch("both_view").setSearchType(type).setQuery(declaredTenant()));
            assertSameScores(type.toString(), expected, actual);
            assertNotEquals(
                "control: the alias alone scores over more documents",
                expected,
                scores(client().prepareSearch("both_view").setSearchType(type).setQuery(tenantFilter()))
            );
        }
    }

    /** A point in time opened through the alias keeps the alias filter, so the declared filter combines with it there too. */
    public void testAPointInTimeThroughTheAliasCombinesWithADeclaredFilter() throws Exception {
        buildIntersectionCorpus();
        CreatePitRequest request = new CreatePitRequest(TimeValue.timeValueMinutes(5), true);
        request.setIndices(new String[] { "both_view" });
        CreatePitResponse pit = client().execute(CreatePitAction.INSTANCE, request).get();
        try {
            Map<String, Float> expected = scores(client().prepareSearch("both_ref").setQuery(INTERSECTION_TEXT));
            Map<String, Float> actual = scores(
                client().prepareSearch().setPointInTime(new PointInTimeBuilder(pit.getId())).setQuery(declaredTenant())
            );
            assertSameScores("point in time", expected, actual);
            assertNotEquals(
                "control: the tenant alone scores over more documents",
                expected,
                scores(client().prepareSearch("both_docs").setQuery(declaredTenant()))
            );
        } finally {
            client().execute(DeletePitAction.INSTANCE, new DeletePitRequest(pit.getId())).get();
        }
    }

    private static final QueryBuilder INTERSECTION_TEXT = QueryBuilders.matchQuery("content", "blue sky");

    // The text query with tenant one declared as the population, as the security plugin declares its filter.
    private static QueryBuilder declaredTenant() {
        return QueryBuilders.boolQuery()
            .must(INTERSECTION_TEXT)
            .filter(new VisibleSubsetQueryBuilder(QueryBuilders.termQuery("tenant", "one")));
    }

    private static QueryBuilder tenantFilter() {
        return QueryBuilders.boolQuery().must(INTERSECTION_TEXT).filter(QueryBuilders.termQuery("tenant", "one"));
    }

    /**
     * Index both_docs with a filtered_stats alias both_view on the visible department, and index both_ref with only
     * the documents of the visible department and tenant one.
     */
    private void buildIntersectionCorpus() {
        Settings settings = Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0).build();
        for (String index : List.of("both_docs", "both_ref")) {
            assertAcked(
                prepareCreate(index).setSettings(settings)
                    .setMapping("dept", "type=keyword", "tenant", "type=keyword", "content", "type=text")
            );
        }
        // Department, tenant, content. The intersection, the alias alone and the tenant alone admit different documents,
        // with different document frequencies for "blue" and "sky".
        String[][] rows = {
            { VISIBLE_DEPT, "one", "blue sky" },
            { VISIBLE_DEPT, "one", "grey sky" },
            { VISIBLE_DEPT, "two", "blue blue sky" },
            { RESTRICTED_DEPT, "one", "blue" },
            { RESTRICTED_DEPT, "two", "sky blue" },
            { VISIBLE_DEPT, "one", "blue water" },
            { VISIBLE_DEPT, "one", "sky" },
            { VISIBLE_DEPT, "two", "sky" },
            { RESTRICTED_DEPT, "one", "blue sky sky" },
            { RESTRICTED_DEPT, "one", "blue" } };
        for (int i = 0; i < rows.length; i++) {
            Map<String, Object> source = Map.of("dept", rows[i][0], "tenant", rows[i][1], "content", rows[i][2]);
            client().prepareIndex("both_docs").setId("d" + i).setSource(source).get();
            if (rows[i][0].equals(VISIBLE_DEPT) && rows[i][1].equals("one")) {
                client().prepareIndex("both_ref").setId("d" + i).setSource(source).get();
            }
        }
        refresh("both_docs", "both_ref");
        assertAcked(
            client().admin()
                .indices()
                .prepareAliases()
                .addAliasAction(
                    AliasActions.add()
                        .index("both_docs")
                        .alias("both_view")
                        .filter(QueryBuilders.termQuery("dept", VISIBLE_DEPT))
                        .scoringMode("filtered_stats")
                )
        );
    }

    private static Map<String, Float> scores(SearchRequestBuilder search) {
        SearchResponse response = search.setSize(20).get();
        assertEquals(0, response.getFailedShards());
        Map<String, Float> scores = new HashMap<>();
        response.getHits().forEach(hit -> scores.put(hit.getId(), hit.getScore()));
        return scores;
    }

    private static void assertSameScores(String label, Map<String, Float> expected, Map<String, Float> actual) {
        assertFalse(label + ": no hits", expected.isEmpty());
        assertEquals(label + ": same documents", expected.keySet(), actual.keySet());
        for (Map.Entry<String, Float> hit : expected.entrySet()) {
            assertEquals(label + ": score of document " + hit.getKey(), hit.getValue(), actual.get(hit.getKey()), 1e-5f);
        }
    }
}
