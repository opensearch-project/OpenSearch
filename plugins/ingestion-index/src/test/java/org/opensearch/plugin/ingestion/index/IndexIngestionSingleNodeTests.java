/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.index;

import org.opensearch.action.search.PutSearchPipelineRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.plugins.Plugin;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchSingleNodeTestCase;

import java.util.Collection;
import java.util.Collections;
import java.util.Map;

/**
 * End to end: a mapping-less source index feeds a mapped target index, and the response processor serves the original
 * documents back from the source index.
 */
public class IndexIngestionSingleNodeTests extends OpenSearchSingleNodeTestCase {
    private static final String SRC = "src";
    private static final String DST = "dst";
    private static final String PIPELINE = "source-from-src";

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return Collections.singleton(IndexIngestionPlugin.class);
    }

    private void indexSource(String id, String json) {
        client().prepareIndex(SRC)
            .setId(id)
            .setSource(json, MediaTypeRegistry.JSON)
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
    }

    private void createSourceAndTarget() throws Exception {
        createSourceIndex();
        createTargetIndexAndPipeline();
    }

    private void createSourceIndex() {
        // source: nothing is mapped or indexed, documents are only stored
        createIndexWithMappingSource(
            SRC,
            Settings.builder()
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                .put(IndexIngestionPlugin.ALLOW_AS_SOURCE.getKey(), true)
                .build(),
            "{\"enabled\":false}"
        );
    }

    private void createTargetIndexAndPipeline() throws Exception {
        // target: only the fields to search on are mapped, and the stored _source is emptied
        // (the processor brings the real one back from the source index)
        createIndexWithMappingSource(
            DST,
            Settings.builder()
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                .put("index.replication.type", "SEGMENT")
                .put("ingestion_source.type", "INDEX")
                .put("ingestion_source.pointer.init.reset", "earliest")
                .put("ingestion_source.param.source_index", SRC)
                .build(),
            "{\"_source\":{\"excludes\":[\"*\"]},\"properties\":{\"name\":{\"type\":\"keyword\"},\"age\":{\"type\":\"integer\"}}}"
        );
        ensureGreen(DST);
        String pipeline = "{\"response_processors\":[{\"source_from_index\":{\"source_index\":\"" + SRC + "\"}}]}";
        assertTrue(
            client().admin()
                .cluster()
                .putSearchPipeline(new PutSearchPipelineRequest(PIPELINE, new BytesArray(pipeline), MediaTypeRegistry.JSON))
                .get()
                .isAcknowledged()
        );
    }

    private void awaitTargetCount(long expected) throws Exception {
        assertBusy(() -> {
            client().admin().indices().prepareRefresh(DST).get();
            assertEquals(expected, client().prepareSearch(DST).setSize(0).setTrackTotalHits(true).get().getHits().getTotalHits().value());
        });
    }

    private SearchResponse searchTargetThroughPipeline(SearchSourceBuilder source) {
        return client().search(new SearchRequest(DST).source(source.size(100)).pipeline(PIPELINE)).actionGet();
    }

    public void testIngestsExistingAndNewDocumentsAndServesSourceFromTheSourceIndex() throws Exception {
        createSourceIndex();
        // a document that exists before the target index is created is ingested too (pointer.init.reset = earliest)
        indexSource("0", "{\"name\":\"zero\",\"age\":1}");
        createTargetIndexAndPipeline();
        indexSource("1", "{\"name\":\"alice\",\"age\":30,\"city\":\"paris\",\"nested\":{\"k\":\"v\"}}");
        indexSource("2", "{\"name\":\"bob\",\"age\":35}");
        awaitTargetCount(3);

        // the target does not keep the source
        SearchResponse plain = client().prepareSearch(DST).setQuery(QueryBuilders.termQuery("name", "alice")).get();
        assertEquals(1, plain.getHits().getTotalHits().value());
        assertTrue(plain.getHits().getAt(0).getSourceAsMap().isEmpty());

        // the response processor brings it back from the source index, including fields that were not mapped up front
        SearchResponse response = searchTargetThroughPipeline(new SearchSourceBuilder().query(QueryBuilders.termQuery("name", "alice")));
        assertEquals(1, response.getHits().getHits().length);
        SearchHit hit = response.getHits().getAt(0);
        assertEquals("1", hit.getId());
        assertEquals(Map.of("name", "alice", "age", 30, "city", "paris", "nested", Map.of("k", "v")), hit.getSourceAsMap());

        // "city" and "nested" are not in the target mapping: not searchable there, but part of the returned _source

        assertEquals(
            3,
            searchTargetThroughPipeline(new SearchSourceBuilder().query(QueryBuilders.matchAllQuery())).getHits().getHits().length
        );
    }

    public void testSourceFilteringOfTheSearchRequestIsHonoured() throws Exception {
        createSourceAndTarget();
        indexSource("1", "{\"name\":\"alice\",\"age\":30,\"city\":\"paris\"}");
        awaitTargetCount(1);

        SearchResponse response = searchTargetThroughPipeline(
            new SearchSourceBuilder().query(QueryBuilders.matchAllQuery())
                .fetchSource(new String[] { "name", "city" }, new String[] { "age" })
        );
        assertEquals(Map.of("name", "alice", "city", "paris"), response.getHits().getAt(0).getSourceAsMap());

        response = searchTargetThroughPipeline(new SearchSourceBuilder().query(QueryBuilders.matchAllQuery()).fetchSource(false));
        assertFalse(response.getHits().getAt(0).hasSource());
    }

    public void testUpdatesInTheSourceAreAppliedAndDeletesAreNot() throws Exception {
        createSourceAndTarget();
        indexSource("1", "{\"name\":\"alice\",\"age\":30}");
        indexSource("2", "{\"name\":\"bob\",\"age\":35}");
        awaitTargetCount(2);

        // an overwrite in the source is picked up (the latest version of an _id wins)
        indexSource("1", "{\"name\":\"alicia\",\"age\":31}");
        assertBusy(() -> {
            client().admin().indices().prepareRefresh(DST).get();
            assertEquals(
                1,
                client().prepareSearch(DST).setQuery(QueryBuilders.termQuery("name", "alicia")).get().getHits().getTotalHits().value()
            );
        });
        assertEquals(
            0,
            client().prepareSearch(DST).setQuery(QueryBuilders.termQuery("name", "alice")).get().getHits().getTotalHits().value()
        );

        // deletes are NOT supported: the document stays in the target (its _source can no longer be resolved, so the empty stored one is
        // returned)
        client().prepareDelete(SRC, "2").setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        indexSource("3", "{\"name\":\"carol\",\"age\":40}");
        awaitTargetCount(3);
        SearchResponse response = searchTargetThroughPipeline(new SearchSourceBuilder().query(QueryBuilders.termQuery("name", "bob")));
        assertEquals(1, response.getHits().getHits().length);
        assertTrue(response.getHits().getAt(0).getSourceAsMap().isEmpty());
    }

    public void testDefaultSearchPipelineOfTheTargetIndex() throws Exception {
        createSourceAndTarget();
        indexSource("1", "{\"name\":\"alice\",\"age\":30}");
        awaitTargetCount(1);
        client().admin()
            .indices()
            .prepareUpdateSettings(DST)
            .setSettings(Settings.builder().put("index.search.default_pipeline", PIPELINE))
            .get();

        SearchResponse response = client().search(new SearchRequest(DST).source(new SearchSourceBuilder())).actionGet();
        assertEquals(Map.of("name", "alice", "age", 30), response.getHits().getAt(0).getSourceAsMap());
    }

    public void testIngestionProgressesInBatches() throws Exception {
        createSourceAndTarget();
        for (int i = 0; i < 50; i++) {
            indexSource(Integer.toString(i), "{\"name\":\"n" + i + "\",\"age\":" + i + "}");
        }
        awaitTargetCount(50);
        for (int i = 50; i < 60; i++) {
            indexSource(Integer.toString(i), "{\"name\":\"n" + i + "\",\"age\":" + i + "}");
        }
        awaitTargetCount(60);
    }

    public void testCustomRoutingIsKeptSoTheSourceIsFound() throws Exception {
        // several shards, so that a routing value places a document on another shard than its _id would
        Settings shards = Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 3)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .build();
        createIndexWithMappingSource(
            SRC,
            Settings.builder().put(shards).put(IndexIngestionPlugin.ALLOW_AS_SOURCE.getKey(), true).build(),
            "{\"enabled\":false}"
        );
        createIndexWithMappingSource(
            DST,
            Settings.builder()
                .put(shards)
                .put("index.replication.type", "SEGMENT")
                .put("ingestion_source.type", "INDEX")
                .put("ingestion_source.pointer.init.reset", "earliest")
                .put("ingestion_source.param.source_index", SRC)
                .build(),
            "{\"_source\":{\"excludes\":[\"*\"]},\"properties\":{\"name\":{\"type\":\"keyword\"}}}"
        );
        ensureGreen(DST);
        String pipeline = "{\"response_processors\":[{\"source_from_index\":{\"source_index\":\"" + SRC + "\"}}]}";
        client().admin()
            .cluster()
            .putSearchPipeline(new PutSearchPipelineRequest(PIPELINE, new BytesArray(pipeline), MediaTypeRegistry.JSON))
            .get();
        int docs = 20;
        for (int i = 0; i < docs; i++) {
            client().prepareIndex(SRC)
                .setId(Integer.toString(i))
                .setRouting("r" + (i % 7))
                .setSource("{\"name\":\"n" + i + "\"}", MediaTypeRegistry.JSON)
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
                .get();
        }
        awaitTargetCount(docs);

        SearchResponse response = searchTargetThroughPipeline(new SearchSourceBuilder().query(QueryBuilders.matchAllQuery()));
        assertEquals(docs, response.getHits().getHits().length);
        for (SearchHit hit : response.getHits().getHits()) {
            assertEquals(Map.of("name", "n" + hit.getId()), hit.getSourceAsMap());
        }
        // the target keeps the routing too, so a get by _id finds its documents
        assertTrue(client().prepareGet(DST, "3").setRouting("r3").get().isExists());
    }

}
