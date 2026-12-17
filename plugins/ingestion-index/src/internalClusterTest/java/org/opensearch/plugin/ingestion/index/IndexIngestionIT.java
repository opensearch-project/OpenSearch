/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.index;

import org.opensearch.action.admin.indices.stats.ShardStats;
import org.opensearch.action.admin.indices.streamingingestion.state.GetIngestionStateResponse;
import org.opensearch.action.admin.indices.streamingingestion.state.ShardIngestionState;
import org.opensearch.action.search.PutSearchPipelineRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.plugins.Plugin;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.transport.client.Requests;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;

/**
 * Multi node tests: several shards and replicas, and restarts.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
public class IndexIngestionIT extends OpenSearchIntegTestCase {
    private static final String SRC = "src";
    private static final String DST = "dst";
    private static final String PIPELINE = "source-from-src";
    private static final int SHARDS = 2;

    @Override
    protected Settings nodeSettings(int nodeOrdinal) {
        return Settings.builder().put(super.nodeSettings(nodeOrdinal)).putList(IndexPlugin.ALLOWED_SOURCE_INDICES.getKey(), SRC).build();
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return Collections.singleton(IndexPlugin.class);
    }

    private void createIndices(int replicas) throws Exception {
        createSource(replicas);
        createTarget(replicas);
    }

    private void createSource(int replicas) {
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(SRC)
                .setSettings(Settings.builder().put("index.number_of_shards", SHARDS).put("index.number_of_replicas", replicas))
                .setMapping("{\"enabled\":false}")
        );
        // a target poller whose source primary is not active yet fails its initialization (counted as a consumer error)
        // and retries it only 10 seconds later
        ensureGreen(SRC);
    }

    private void createTarget(int replicas) throws Exception {
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(DST)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", SHARDS)
                        .put("index.number_of_replicas", replicas)
                        .put("index.replication.type", "SEGMENT")
                        .put("ingestion_source.type", "INDEX")
                        .put("ingestion_source.pointer.init.reset", "earliest")
                        .put("ingestion_source.param.source_index", SRC)
                )
                .setMapping(
                    "{\"_source\":{\"excludes\":[\"*\"]},\"properties\":{\"name\":{\"type\":\"keyword\"},\"num\":{\"type\":\"integer\"}}}"
                )
        );
        String pipeline = "{\"response_processors\":[{\"source_from_index\":{\"source_index\":\"" + SRC + "\"}}]}";
        assertAcked(
            client().admin()
                .cluster()
                .putSearchPipeline(new PutSearchPipelineRequest(PIPELINE, new BytesArray(pipeline), MediaTypeRegistry.JSON))
                .actionGet()
        );
        ensureGreen(SRC, DST);
    }

    private void indexSource(int from, int to) {
        for (int i = from; i < to; i++) {
            client().prepareIndex(SRC)
                .setId("id" + i)
                .setSource("{\"name\":\"n" + i + "\",\"num\":" + i + ",\"extra\":\"e" + i + "\"}", MediaTypeRegistry.JSON)
                .get();
        }
        client().admin().indices().prepareRefresh(SRC).get();
    }

    private void awaitTargetCount(long expected) throws Exception {
        // generous: a poller whose source primary is not yet available retries its initialization every 10 seconds
        assertBusy(() -> {
            client().admin().indices().prepareRefresh(DST).get();
            assertEquals(expected, client().prepareSearch(DST).setSize(0).setTrackTotalHits(true).get().getHits().getTotalHits().value());
        }, 60, TimeUnit.SECONDS);
    }

    private long processedByPrimaries() {
        long processed = 0;
        for (ShardStats shard : client().admin().indices().prepareStats(DST).get().getIndex(DST).getShards()) {
            if (shard.getShardRouting().primary()) {
                processed += shard.getPollingIngestStats().getMessageProcessorStats().totalProcessedCount();
            }
        }
        return processed;
    }

    private void assertSourcesServedFromTheSourceIndex(int expectedDocs) throws Exception {
        // with segment replication a replica can briefly trail the primary
        assertBusy(() -> assertSourcesServed(expectedDocs));
    }

    private void assertSourcesServed(int expectedDocs) {
        SearchResponse response = client().search(
            new SearchRequest(DST).source(new SearchSourceBuilder().query(QueryBuilders.matchAllQuery()).size(1000)).pipeline(PIPELINE)
        ).actionGet();
        assertEquals(expectedDocs, response.getHits().getHits().length);
        for (SearchHit hit : response.getHits().getHits()) {
            int i = Integer.parseInt(hit.getId().substring(2));
            assertEquals(Map.of("name", "n" + i, "num", i, "extra", "e" + i), hit.getSourceAsMap());
        }
    }

    public void testIngestsAllSourceShardsWithReplicas() throws Exception {
        internalCluster().startNodes(2);
        createIndices(1);
        indexSource(0, 100);

        awaitTargetCount(100);
        assertSourcesServedFromTheSourceIndex(100);
        // every document is in the target shard that matches its source shard
        waitForReplication(DST);
        assertBusy(
            () -> assertEquals(
                1,
                client().prepareSearch(DST).setQuery(QueryBuilders.termQuery("name", "n42")).get().getHits().getTotalHits().value()
            )
        );
    }

    public void testIngestsSourceThatIsNeverRefreshedByItself() throws Exception {
        internalCluster().startNodes(2);
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(SRC)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", SHARDS)
                        .put("index.number_of_replicas", 1)
                        .put("index.refresh_interval", "-1")
                )
                .setMapping("{\"enabled\":false}")
        );
        createTarget(1);
        // concurrent writes, no refresh policy and no manual refresh
        Thread[] writers = new Thread[4];
        for (int t = 0; t < writers.length; t++) {
            final int offset = t * 50;
            writers[t] = new Thread(() -> {
                for (int i = offset; i < offset + 50; i++) {
                    client().prepareIndex(SRC)
                        .setId("id" + i)
                        .setSource("{\"name\":\"n" + i + "\",\"num\":" + i + ",\"extra\":\"e" + i + "\"}", MediaTypeRegistry.JSON)
                        .get();
                }
            });
            writers[t].start();
        }
        for (Thread writer : writers) {
            writer.join();
        }
        awaitTargetCount(200);
    }

    public void testCorrectingASourceThatCouldNotBeReadTakesEffect() throws Exception {
        internalCluster().startNodes(2);
        createSource(1);
        indexSource(0, 20);
        // a misspelled source that the allowlist does not match: the poller cannot create a consumer and retries
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(DST)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", SHARDS)
                        .put("index.number_of_replicas", 1)
                        .put("index.replication.type", "SEGMENT")
                        .put("ingestion_source.type", "INDEX")
                        .put("ingestion_source.pointer.init.reset", "earliest")
                        .put("ingestion_source.param.source_index", "srx")
                )
                .setMapping("{\"properties\":{\"name\":{\"type\":\"keyword\"}}}")
        );
        ensureGreen(DST);
        assertBusy(() -> assertTrue(consumerErrorsOfPrimaries() >= SHARDS), 60, TimeUnit.SECONDS);

        // the corrected setting must reach the poller even though it has no consumer
        assertAcked(
            client().admin()
                .indices()
                .prepareUpdateSettings(DST)
                .setSettings(Settings.builder().put("index.ingestion_source.param.source_index", SRC))
        );
        awaitTargetCount(20);
    }

    public void testRevokingTheSourceStopsRunningShards() throws Exception {
        internalCluster().startNodes(2);
        createIndices(1);
        indexSource(0, 20);
        awaitTargetCount(20);
        // errors before the revocation (e.g. an initialization retried while a source primary was starting) are not the
        // subject of this test; only the failures caused by the revocation are counted
        long errorsBeforeRevocation = consumerErrorsOfPrimaries();

        setAllowedSources();
        // every primary notices the revocation at its next read, which fails and pauses its poller
        assertBusy(() -> {
            assertPrimariesPaused();
            assertEquals(errorsBeforeRevocation + SHARDS, consumerErrorsOfPrimaries());
        }, 60, TimeUnit.SECONDS);

        // a paused poller does not read, so documents indexed now cannot arrive: no need to wait for them
        indexSource(20, 40);
        assertPrimariesPaused();
        assertEquals(20, processedByPrimaries());
        client().admin().indices().prepareRefresh(DST).get();
        assertEquals(20, client().prepareSearch(DST).setSize(0).setTrackTotalHits(true).get().getHits().getTotalHits().value());

        // control: allowing the source again and resuming ingests exactly the documents that were held back
        setAllowedSources(SRC);
        client().admin().indices().resumeIngestion(Requests.resumeIngestionRequest(DST)).get();
        awaitTargetCount(40);
        assertSourcesServedFromTheSourceIndex(40);
    }

    private void setAllowedSources(String... patterns) {
        assertAcked(
            client().admin()
                .cluster()
                .prepareUpdateSettings()
                .setPersistentSettings(Settings.builder().putList(IndexPlugin.ALLOWED_SOURCE_INDICES.getKey(), patterns))
        );
    }

    private long consumerErrorsOfPrimaries() {
        long errors = 0;
        for (ShardStats shard : client().admin().indices().prepareStats(DST).get().getIndex(DST).getShards()) {
            if (shard.getShardRouting().primary()) {
                errors += shard.getPollingIngestStats().getConsumerStats().totalConsumerErrorCount();
            }
        }
        return errors;
    }

    private void assertPrimariesPaused() throws Exception {
        GetIngestionStateResponse state = client().admin().indices().getIngestionState(Requests.getIngestionStateRequest(DST)).get();
        assertEquals(0, state.getFailedShards());
        ShardIngestionState[] primaries = Arrays.stream(state.getShardStates())
            .filter(ShardIngestionState::isPrimary)
            .toArray(ShardIngestionState[]::new);
        assertEquals(SHARDS, primaries.length);
        for (ShardIngestionState primary : primaries) {
            assertTrue("shard " + primary.getShardId() + " is not paused", primary.isPollerPaused());
            assertEquals("paused", primary.getPollerState().toLowerCase(Locale.ROOT));
        }
    }

    public void testDocumentsExistingBeforeTheTargetIsCreatedAreIngested() throws Exception {
        internalCluster().startNodes(2);
        createSource(1);
        indexSource(0, 30);
        createTarget(1);
        awaitTargetCount(30);
        assertSourcesServedFromTheSourceIndex(30);
    }

    public void testPointerSurvivesFullClusterRestartWithoutReingesting() throws Exception {
        internalCluster().startNodes(2);
        createIndices(1);
        indexSource(0, 40);
        awaitTargetCount(40);
        // The pointer is persisted with the Lucene commit; without a flush the restart resumes from the last periodic one
        // and replays everything since, which is correct (same _id) but not what this test measures.
        client().admin().indices().prepareFlush(DST).setForce(true).setWaitIfOngoing(true).get();
        internalCluster().fullRestart();
        ensureGreen(SRC, DST);
        awaitTargetCount(40);

        // only the documents appended after the restart are consumed, from the persisted pointer
        indexSource(40, 60);
        awaitTargetCount(60);
        assertSourcesServedFromTheSourceIndex(60);
        // The poller counters restart with the node. Resuming is at-least-once: the boundary message of each shard can be
        // replayed (harmless, the same _id is ingested again), but the 40 documents read before the restart are not.
        assertBusy(() -> {
            long processed = processedByPrimaries();
            assertTrue(
                "expected the 20 new documents plus a few replayed, got " + processed,
                processed >= 20 && processed < 20 + 2 * SHARDS
            );
        });
    }

    public void testIngestionContinuesAfterANodeRestartWhileSourceKeepsGrowing() throws Exception {
        internalCluster().startNodes(2);
        createIndices(1);
        indexSource(0, 20);
        awaitTargetCount(20);

        internalCluster().restartRandomDataNode();
        indexSource(20, 50);
        ensureGreen(SRC, DST);
        awaitTargetCount(50);
        assertSourcesServedFromTheSourceIndex(50);
    }

    public void testOverwriteInSourceIsAppliedToTarget() throws Exception {
        internalCluster().startNodes(2);
        createIndices(1);
        indexSource(0, 10);
        awaitTargetCount(10);

        client().prepareIndex(SRC)
            .setId("id3")
            .setSource("{\"name\":\"renamed\",\"num\":3,\"extra\":\"e3\"}", MediaTypeRegistry.JSON)
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
        assertBusy(() -> {
            client().admin().indices().prepareRefresh(DST).get();
            assertEquals(
                1,
                client().prepareSearch(DST).setQuery(QueryBuilders.termQuery("name", "renamed")).get().getHits().getTotalHits().value()
            );
            assertEquals(
                0,
                client().prepareSearch(DST).setQuery(QueryBuilders.termQuery("name", "n3")).get().getHits().getTotalHits().value()
            );
        });
        awaitTargetCount(10);
    }
}
