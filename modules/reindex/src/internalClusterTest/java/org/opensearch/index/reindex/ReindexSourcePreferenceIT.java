/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.reindex;

import org.opensearch.action.search.SearchResponse;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.indices.replication.SegmentReplicationSourceService;
import org.opensearch.indices.replication.common.ReplicationType;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.transport.TransportService;

import java.io.IOException;
import java.util.Collection;
import java.util.concurrent.CountDownLatch;

import static java.util.Arrays.asList;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertHitCount;

/**
 * With segment replication a replica searches the segments it last copied from its primary. These tests block
 * replication to the replica, so it misses the latest documents, and check that the reindex scroll reads the
 * shard copy the source preference selects.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 2)
public class ReindexSourcePreferenceIT extends OpenSearchIntegTestCase {

    private static final String SOURCE_INDEX = "source_index";
    private static final String DEST_INDEX = "dest_index";
    // Documents both shard copies hold.
    private static final int REPLICATED_DOCS = 5;
    // Documents only the primary holds, because replication to the replica is blocked.
    private static final int PRIMARY_ONLY_DOCS = 7;

    private Releasable replicationBlock;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return asList(ReindexModulePlugin.class, MockTransportService.TestPlugin.class);
    }

    @Override
    public void setUp() throws Exception {
        super.setUp();
        createIndex(
            SOURCE_INDEX,
            Settings.builder()
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
                .put(IndexMetadata.SETTING_REPLICATION_TYPE, ReplicationType.SEGMENT)
                .build()
        );
        // Without a replica, blocking the source's replication cannot hold up writes to the destination.
        createIndex(
            DEST_INDEX,
            Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1).put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0).build()
        );
        ensureGreen(SOURCE_INDEX, DEST_INDEX);

        indexDocuments(0, REPLICATED_DOCS);
        assertBusy(() -> assertHitCount(searchSource("_replica"), REPLICATED_DOCS));

        replicationBlock = blockReplicationTo(replicaNodeName(SOURCE_INDEX));
        indexDocuments(REPLICATED_DOCS, PRIMARY_ONLY_DOCS);
    }

    @Override
    public void tearDown() throws Exception {
        if (replicationBlock != null) {
            replicationBlock.close();
        }
        super.tearDown();
    }

    // The control for the tests below: the replica misses the documents written after replication was blocked.
    public void testReplicaMissesTheLatestDocuments() {
        assertHitCount(searchSource("_primary"), REPLICATED_DOCS + PRIMARY_ONLY_DOCS);
        assertHitCount(searchSource("_replica"), REPLICATED_DOCS);
    }

    // The control for the next tests: a reindex from the stale replica copies only what the replica holds, so the
    // preference reaches the reindex scroll.
    public void testReindexFromTheReplicaCopiesOnlyItsDocuments() throws IOException {
        assertEquals(REPLICATED_DOCS, reindex("_replica", 1).getCreated());
        assertHitCount(client().prepareSearch(DEST_INDEX).setSize(0).get(), REPLICATED_DOCS);
    }

    public void testReindexFromThePrimaryCopiesEveryDocument() throws IOException {
        assertEquals(REPLICATED_DOCS + PRIMARY_ONLY_DOCS, reindex("_primary", 1).getCreated());
        assertHitCount(client().prepareSearch(DEST_INDEX).setSize(0).get(), REPLICATED_DOCS + PRIMARY_ONLY_DOCS);
    }

    // Each slice runs its own scroll, and every one of them must read the primary.
    public void testSlicedReindexFromThePrimaryCopiesEveryDocument() throws IOException {
        assertEquals(REPLICATED_DOCS + PRIMARY_ONLY_DOCS, reindex("_primary", 2).getCreated());
        assertHitCount(client().prepareSearch(DEST_INDEX).setSize(0).get(), REPLICATED_DOCS + PRIMARY_ONLY_DOCS);
    }

    private void indexDocuments(int firstId, int count) {
        for (int id = firstId; id < firstId + count; id++) {
            client().prepareIndex(SOURCE_INDEX).setId(Integer.toString(id)).setSource("n", id).get();
        }
        refresh(SOURCE_INDEX);
    }

    private SearchResponse searchSource(String preference) {
        return client().prepareSearch(SOURCE_INDEX).setPreference(preference).setSize(0).get();
    }

    /**
     * Hold the replica's requests for segment files from its primary until the returned block is closed. The replica
     * then keeps searching the segments it held before.
     */
    private Releasable blockReplicationTo(String replicaNode) {
        CountDownLatch release = new CountDownLatch(1);
        MockTransportService transportService = (MockTransportService) internalCluster().getInstance(TransportService.class, replicaNode);
        transportService.addSendBehavior((connection, requestId, action, request, options) -> {
            if (action.equals(SegmentReplicationSourceService.Actions.GET_SEGMENT_FILES)) {
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
            connection.sendRequest(requestId, action, request, options);
        });
        return () -> {
            release.countDown();
            transportService.clearAllRules();
        };
    }

    /**
     * Reindex the source into the destination. The body is parsed as the REST layer parses it, so the test also
     * covers the "preference" field of the source.
     */
    private BulkByScrollResponse reindex(String preference, int slices) throws IOException {
        String body = "{\"source\":{\"index\":\""
            + SOURCE_INDEX
            + "\",\"preference\":\""
            + preference
            + "\"},\"dest\":{\"index\":\""
            + DEST_INDEX
            + "\"}}";
        ReindexRequest request;
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, body)) {
            request = ReindexRequest.fromXContent(parser);
        }
        request.setSlices(slices);
        request.setRefresh(true);
        return client().execute(ReindexAction.INSTANCE, request).actionGet();
    }
}
