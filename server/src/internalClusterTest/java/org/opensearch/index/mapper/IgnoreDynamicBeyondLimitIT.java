/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.mapper;

import org.opensearch.action.DocWriteResponse;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.ClusterStateUpdateTask;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.routing.OperationRouting;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.action.ActionFuture;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import static org.opensearch.index.mapper.MapperService.INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING;
import static org.opensearch.index.mapper.MapperService.INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertHitCount;
import static org.hamcrest.Matchers.equalTo;

/**
 * Documents that compete for the last free fields of an index with {@link MapperService#INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING}.
 * Whichever document loses must be indexed without the field, not rejected.
 */
public class IgnoreDynamicBeyondLimitIT extends OpenSearchIntegTestCase {

    private void createIndexWithLimit(int limit) {
        createIndexWithLimit(limit, 2);
    }

    private void createIndexWithLimit(int limit, int shards) {
        createIndexWithLimit(limit, shards, 0);
    }

    private void createIndexWithLimit(int limit, int shards, int replicas) {
        createIndex(
            "index",
            Settings.builder()
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, shards)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, replicas)
                .put(INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), limit)
                .put(INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.getKey(), true)
                .build()
        );
        ensureGreen("index");
    }

    @SuppressWarnings("unchecked")
    private Set<String> mappedFields() {
        Map<String, Object> mapping = client().admin().indices().prepareGetMappings("index").get().mappings().get("index").sourceAsMap();
        Map<String, Object> properties = (Map<String, Object>) mapping.get("properties");
        return properties == null ? Set.of() : properties.keySet();
    }

    /** Every document is there. A field is either mapped and searchable, or named in {@code _ignored} of its document. */
    private void assertEachFieldIsMappedOrIgnored(int docs, int limit) {
        assertEachFieldIsMappedOrIgnored(docs, limit, "_primary");
    }

    /** The same, on each of the given copies of the shards: they must agree on every field of every document. */
    private void assertEachFieldIsMappedOrIgnored(int docs, int limit, String... copies) {
        refresh("index");
        final Set<String> mapped = mappedFields();
        assertThat(mapped.size(), equalTo(limit));
        for (String copy : copies) {
            assertHitCount(client().prepareSearch("index").setPreference(copy).setSize(0).setTrackTotalHits(true).get(), docs);
            for (int i = 0; i < docs; i++) {
                final String field = "field" + i;
                final boolean isMapped = mapped.contains(field);
                assertHitCount(
                    client().prepareSearch("index").setPreference(copy).setQuery(QueryBuilders.existsQuery(field)).get(),
                    isMapped ? 1 : 0
                );
                assertHitCount(
                    client().prepareSearch("index")
                        .setPreference(copy)
                        .setQuery(QueryBuilders.termQuery(IgnoredFieldMapper.NAME, field))
                        .get(),
                    isMapped ? 0 : 1
                );
            }
        }
    }

    public void testTwoShardsAskForTheLastFieldAtTheSameTime() throws Exception {
        createIndexWithLimit(1);

        // one document for each shard, each with a field of its own
        final ClusterService clusterManager = internalCluster().getInstance(
            ClusterService.class,
            internalCluster().getClusterManagerName()
        );
        final IndexMetadata indexMetadata = clusterManager.state().metadata().index("index");
        final String[] ids = new String[2];
        for (int i = 0; ids[0] == null || ids[1] == null; i++) {
            final String id = Integer.toString(i);
            ids[OperationRouting.generateShardId(indexMetadata, id, null)] = id;
        }

        // Hold the cluster-manager, so that both shards parse their document and ask for their field while the slot is free.
        final CountDownLatch clusterManagerBlocked = new CountDownLatch(1);
        final CountDownLatch bothShardsHaveAsked = new CountDownLatch(1);
        clusterManager.submitStateUpdateTask("block-state-updates", new ClusterStateUpdateTask() {
            @Override
            public ClusterState execute(ClusterState currentState) throws Exception {
                clusterManagerBlocked.countDown();
                bothShardsHaveAsked.await();
                return currentState;
            }

            @Override
            public void onFailure(String source, Exception e) {
                throw new AssertionError("unexpected", e);
            }
        });
        clusterManagerBlocked.await();

        final ActionFuture<IndexResponse> first;
        final ActionFuture<IndexResponse> second;
        try {
            first = client().prepareIndex("index").setId(ids[0]).setSource("field0", 0).execute();
            second = client().prepareIndex("index").setId(ids[1]).setSource("field1", 1).execute();
            assertBusy(
                () -> assertThat(
                    clusterManager.getClusterManagerService()
                        .pendingTasks()
                        .stream()
                        .filter(task -> task.getSource().string().startsWith("put-mapping"))
                        .count(),
                    equalTo(2L)
                )
            );
        } finally {
            bothShardsHaveAsked.countDown();
        }

        // one field is mapped. The other shard reads its document again and leaves its field out.
        assertThat(first.actionGet(TimeValue.timeValueSeconds(30)).getResult(), equalTo(DocWriteResponse.Result.CREATED));
        assertThat(second.actionGet(TimeValue.timeValueSeconds(30)).getResult(), equalTo(DocWriteResponse.Result.CREATED));
        assertEachFieldIsMappedOrIgnored(2, 1);
    }

    public void testNewCopyOfAShardAfterTheLimitWasRaised() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        createIndexWithLimit(1, 1);
        client().prepareIndex("index").setId("1").setSource("a", 1).get();
        // [b] does not fit and is left out
        client().prepareIndex("index").setId("2").setSource("a", 2, "b", 3).get();

        // Now there is room for [b]. A new copy of the shard parses the second document again. It must leave [b] out as the
        // primary did, and not ask for a mapping change, which would fail the recovery.
        assertAcked(
            client().admin()
                .indices()
                .prepareUpdateSettings("index")
                .setSettings(Settings.builder().put(INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), 10))
        );
        assertAcked(
            client().admin()
                .indices()
                .prepareUpdateSettings("index")
                .setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1))
        );
        ensureGreen("index");

        refresh("index");
        assertEquals(Set.of("a"), mappedFields());
        for (String copy : new String[] { "_primary", "_replica" }) {
            assertHitCount(client().prepareSearch("index").setPreference(copy).setSize(0).setTrackTotalHits(true).get(), 2);
            assertHitCount(
                client().prepareSearch("index").setPreference(copy).setQuery(QueryBuilders.termQuery(IgnoredFieldMapper.NAME, "b")).get(),
                1
            );
            assertHitCount(client().prepareSearch("index").setPreference(copy).setQuery(QueryBuilders.existsQuery("b")).get(), 0);
        }
    }

    public void testManyDocumentsCompeteForFewFields() throws Throwable {
        final int limit = 8;
        createIndexWithLimit(limit);
        indexDocumentsWithAFieldOfTheirOwn(32);
        assertEachFieldIsMappedOrIgnored(32, limit);
    }

    public void testManyDocumentsCompeteForFewFieldsWithReplicas() throws Throwable {
        internalCluster().ensureAtLeastNumDataNodes(2);
        final int limit = 8;
        createIndexWithLimit(limit, 2, 1);
        indexDocumentsWithAFieldOfTheirOwn(32);
        // a replica has indexed and left out the same fields as its primary
        assertEachFieldIsMappedOrIgnored(32, limit, "_primary", "_replica");
    }

    private void indexDocumentsWithAFieldOfTheirOwn(int docs) throws Throwable {
        final Thread[] indexThreads = new Thread[docs];
        final CountDownLatch startLatch = new CountDownLatch(1);
        final AtomicReference<Throwable> error = new AtomicReference<>();
        for (int i = 0; i < indexThreads.length; ++i) {
            final int doc = i;
            indexThreads[i] = new Thread(() -> {
                try {
                    startLatch.await();
                    assertEquals(
                        DocWriteResponse.Result.CREATED,
                        client().prepareIndex("index").setId(Integer.toString(doc)).setSource("field" + doc, doc).get().getResult()
                    );
                } catch (Throwable e) {
                    error.compareAndSet(null, e);
                }
            });
            indexThreads[i].start();
        }
        startLatch.countDown();
        for (Thread thread : indexThreads) {
            thread.join();
        }
        if (error.get() != null) {
            throw error.get();
        }
    }
}
