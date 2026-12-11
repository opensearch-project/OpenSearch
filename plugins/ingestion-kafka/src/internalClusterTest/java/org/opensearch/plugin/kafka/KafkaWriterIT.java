/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.kafka;

import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.routing.OperationRouting;
import org.opensearch.common.settings.Settings;
import org.opensearch.index.IngestionShardPointer;
import org.opensearch.index.IngestionWriter;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Writes to a Kafka topic with {@link KafkaWriterFactory} and checks that each shard indexes what was written to its
 * partition, on one node and on two data nodes.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
public class KafkaWriterIT extends KafkaIngestionBaseIT {

    {
        numKafkaPartitions = 3;
    }

    public void testWritesAreIndexedByTheShardReadingTheirPartition() throws Exception {
        internalCluster().startNode();
        writeAndCheck(List.of(internalCluster().getNodeNames()[0]));
    }

    public void testWritesAreIndexedAcrossDataNodes() throws Exception {
        internalCluster().startClusterManagerOnlyNode();
        String nodeA = internalCluster().startDataOnlyNode();
        String nodeB = internalCluster().startDataOnlyNode();
        writeAndCheck(List.of(nodeA, nodeB));
    }

    public void testATopicWithFewerPartitionsThanShardsIsRejected() throws Exception {
        internalCluster().startNode();
        createWriteEnabledIndex(4);
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new KafkaWriterFactory().createWriter(indexMetadata())
        );
        assertEquals(
            "topic [" + topicName + "] has [3] partitions but index [" + indexName + "] has [4] shards; each shard needs its own partition",
            e.getMessage()
        );
    }

    private void writeAndCheck(List<String> nodes) throws Exception {
        createWriteEnabledIndex(3);
        IndexMetadata indexMetadata = indexMetadata();
        Map<Integer, Long> lastOffsets = new HashMap<>();
        try (IngestionWriter writer = new KafkaWriterFactory().createWriter(indexMetadata)) {
            for (int i = 0; i < 30; i++) {
                String id = "doc-" + i;
                int partition = OperationRouting.generateShardId(indexMetadata, id, null);
                String message = "{\"_id\":\"" + id + "\",\"_op_type\":\"index\",\"_source\":{\"name\":\"n" + i + "\",\"age\":" + i + "}}";
                PlainActionFuture<IngestionShardPointer> future = new PlainActionFuture<>();
                writer.write(partition, id, message.getBytes(StandardCharsets.UTF_8), future);
                long offset = ((KafkaOffset) future.get()).getOffset();
                // offsets grow within each partition
                assertTrue(offset > lastOffsets.getOrDefault(partition, -1L));
                lastOffsets.put(partition, offset);
            }
        }
        assertEquals("all three partitions were written to", 3, lastOffsets.size());

        refresh(indexName);
        waitForState(() -> {
            refresh(indexName);
            return client().prepareSearch(indexName).setSize(0).get().getHits().getTotalHits().value() == 30;
        });
        // GET routes by id, so it finds each document only if it was written to its shard's partition
        for (String node : nodes) {
            for (int i = 0; i < 30; i++) {
                assertTrue(node + " doc-" + i, client(node).prepareGet(indexName, "doc-" + i).get().isExists());
            }
        }
    }

    private void createWriteEnabledIndex(int shards) {
        createIndex(
            indexName,
            Settings.builder()
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, shards)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                .put("ingestion_source.type", "kafka")
                .put("ingestion_source.pointer.init.reset", "earliest")
                .put("ingestion_source.param.topic", topicName)
                .put("ingestion_source.param.bootstrap_servers", kafka.getBootstrapServers())
                .put("ingestion_source.write.enabled", true)
                .put("index.replication.type", "SEGMENT")
                .build(),
            "{\"properties\":{\"name\":{\"type\": \"text\"},\"age\":{\"type\": \"integer\"}}}}"
        );
        // a shard without a partition does not start
        if (shards <= numKafkaPartitions) {
            ensureGreen(indexName);
        }
    }

    private IndexMetadata indexMetadata() {
        return clusterService().state().metadata().index(indexName);
    }
}
