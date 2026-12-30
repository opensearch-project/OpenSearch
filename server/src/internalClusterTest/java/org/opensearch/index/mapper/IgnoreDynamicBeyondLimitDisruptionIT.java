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
import org.opensearch.action.support.clustermanager.AcknowledgedResponse;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.action.ActionFuture;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.index.Index;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.indices.IndicesService;
import org.opensearch.indices.recovery.PeerRecoveryTargetService;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.test.disruption.BlockClusterStateProcessing;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.transport.TransportService;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.opensearch.index.mapper.MapperService.INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING;
import static org.opensearch.index.mapper.MapperService.INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertHitCount;
import static org.hamcrest.Matchers.equalTo;

/**
 * With {@link MapperService#INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING} only the primary decides whether a dynamic field
 * is kept. These tests hold the cluster state back on one node, so that the primary and another copy of the shard do not have
 * the same settings or the same mapping when they parse a document, and check that the other copy still follows the primary.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0, numClientNodes = 0)
public class IgnoreDynamicBeyondLimitDisruptionIT extends OpenSearchIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(MockTransportService.TestPlugin.class);
    }

    /**
     * The index starts with one mapped field, [a]. An index with no mapping at all asks for a mapping update with its first
     * document whatever the document holds, which would hide what these tests look at.
     */
    private void createIndexOnTheOnlyDataNode(int limit) {
        assertAcked(
            prepareCreate("index").setSettings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), limit)
                    .put(INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.getKey(), true)
            ).setMapping("a", "type=long")
        );
        ensureGreen("index");
    }

    private static Settings oneReplica() {
        return Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1).build();
    }

    @SuppressWarnings("unchecked")
    private Set<String> mappedFields() {
        Map<String, Object> mapping = client().admin().indices().prepareGetMappings("index").get().mappings().get("index").sourceAsMap();
        Map<String, Object> properties = (Map<String, Object>) mapping.get("properties");
        return properties == null ? Set.of() : properties.keySet();
    }

    private long totalFieldsLimitOn(String node, Index index) {
        return internalCluster().getInstance(IndicesService.class, node)
            .indexServiceSafe(index)
            .getIndexSettings()
            .getMappingTotalFieldsLimit();
    }

    /** On both copies: {@code docs} documents, of which {@code with} have the field indexed and {@code without} have it left out. */
    private void assertFieldOnBothCopies(String field, int docs, int with, int without) {
        refresh("index");
        for (String copy : new String[] { "_primary", "_replica" }) {
            assertHitCount(client().prepareSearch("index").setPreference(copy).setSize(0).setTrackTotalHits(true).get(), docs);
            assertHitCount(client().prepareSearch("index").setPreference(copy).setQuery(QueryBuilders.existsQuery(field)).get(), with);
            assertHitCount(
                client().prepareSearch("index").setPreference(copy).setQuery(QueryBuilders.termQuery(IgnoredFieldMapper.NAME, field)).get(),
                without
            );
        }
    }

    /**
     * The primary leaves out a field because its mapping is full. The limit has been raised, and the replica knows, but the
     * primary does not yet. A replica that counted for itself would see room for the field, ask for a mapping update that
     * nobody has requested, and wait for it without a timeout.
     */
    public void testLimitRaisedWhileAWriteIsOnItsWayToTheReplica() throws Exception {
        final String clusterManager = internalCluster().startClusterManagerOnlyNode();
        final String primaryNode = internalCluster().startDataOnlyNode();
        createIndexOnTheOnlyDataNode(1);
        final String replicaNode = internalCluster().startDataOnlyNode();
        assertAcked(client().admin().indices().prepareUpdateSettings("index").setSettings(oneReplica()));
        ensureGreen("index");
        // [a] fills the mapping
        client().prepareIndex("index").setId("1").setSource("a", 1).get();
        assertEquals(Set.of("a"), mappedFields());
        final Index index = resolveIndex("index");

        // the node of the primary stops applying cluster states, so it does not learn that the limit is raised
        final BlockClusterStateProcessing disruption = new BlockClusterStateProcessing(primaryNode, random());
        internalCluster().setDisruptionScheme(disruption);
        disruption.startDisrupting();
        final ActionFuture<AcknowledgedResponse> limitRaised = client(clusterManager).admin()
            .indices()
            .prepareUpdateSettings("index")
            .setSettings(Settings.builder().put(INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), 10))
            .execute();
        assertBusy(() -> assertThat(totalFieldsLimitOn(replicaNode, index), equalTo(10L)));
        assertThat(totalFieldsLimitOn(primaryNode, index), equalTo(1L));

        // the primary has no room for [b]. The replica has.
        final IndexResponse response = client(primaryNode).prepareIndex("index")
            .setId("2")
            .setSource("a", 2, "b", 3)
            .execute()
            .actionGet(TimeValue.timeValueSeconds(30));
        assertThat(response.getResult(), equalTo(DocWriteResponse.Result.CREATED));
        assertThat(response.getShardInfo().getSuccessful(), equalTo(2));

        disruption.stopDisrupting();
        limitRaised.actionGet(TimeValue.timeValueSeconds(30));
        ensureGreen("index");

        assertEquals(Set.of("a"), mappedFields());
        assertFieldOnBothCopies("a", 2, 2, 0);
        assertFieldOnBothCopies("b", 2, 0, 1);
    }

    /**
     * A new copy of a shard is built while its node is behind on the mapping. The primary has mapped a field that the node
     * of the new copy does not know yet. The new copy never adds a field itself, so it has to wait for that mapping. If it
     * did not, it would leave out a field that the primary has indexed.
     */
    public void testNewCopyWaitsForTheMappingOfThePrimary() throws Exception {
        internalCluster().startClusterManagerOnlyNode();
        final String primaryNode = internalCluster().startDataOnlyNode();
        createIndexOnTheOnlyDataNode(5);
        final String targetNode = internalCluster().startDataOnlyNode();

        // hold the recovery before the primary takes the operations that it will send to the new copy
        final CountDownLatch recoveryHeld = new CountDownLatch(1);
        final CountDownLatch releaseRecovery = new CountDownLatch(1);
        final MockTransportService primaryTransport = (MockTransportService) internalCluster().getInstance(
            TransportService.class,
            primaryNode
        );
        final MockTransportService targetTransport = (MockTransportService) internalCluster().getInstance(
            TransportService.class,
            targetNode
        );
        primaryTransport.addSendBehavior(targetTransport, (connection, requestId, action, request, options) -> {
            if (PeerRecoveryTargetService.Actions.PREPARE_TRANSLOG.equals(action)) {
                recoveryHeld.countDown();
                try {
                    releaseRecovery.await();
                } catch (InterruptedException e) {
                    throw new IOException(e);
                }
            }
            connection.sendRequest(requestId, action, request, options);
        });
        // tells when the new copy has dealt with the operations for the first time
        final CountDownLatch operationsReceived = new CountDownLatch(1);
        targetTransport.addRequestHandlingBehavior(PeerRecoveryTargetService.Actions.TRANSLOG_OPS, (handler, request, channel, task) -> {
            try {
                handler.messageReceived(request, channel, task);
            } finally {
                operationsReceived.countDown();
            }
        });

        try {
            client().admin().indices().prepareUpdateSettings("index").setSettings(oneReplica()).execute();
            assertTrue(recoveryHeld.await(30, TimeUnit.SECONDS));

            // the node of the new copy stops applying cluster states, and the primary maps a new field
            final BlockClusterStateProcessing disruption = new BlockClusterStateProcessing(targetNode, random());
            internalCluster().setDisruptionScheme(disruption);
            disruption.startDisrupting();
            final IndexResponse response = client(primaryNode).prepareIndex("index")
                .setId("1")
                .setSource("b", 1)
                .execute()
                .actionGet(TimeValue.timeValueSeconds(30));
            assertThat(response.getResult(), equalTo(DocWriteResponse.Result.CREATED));

            // the new copy receives the document while it does not have the mapping for [b]
            releaseRecovery.countDown();
            assertTrue(operationsReceived.await(30, TimeUnit.SECONDS));
            disruption.stopDisrupting();
        } finally {
            releaseRecovery.countDown();
            primaryTransport.clearAllRules();
            targetTransport.clearAllRules();
        }
        ensureGreen("index");

        assertEquals(Set.of("a", "b"), mappedFields());
        assertFieldOnBothCopies("b", 1, 1, 0);
    }
}
