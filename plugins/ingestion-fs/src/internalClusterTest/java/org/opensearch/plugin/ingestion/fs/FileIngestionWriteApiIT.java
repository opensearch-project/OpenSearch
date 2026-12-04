/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.fs;

import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.get.GetResponse;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.ingestion.IngestionBulkAction;
import org.opensearch.action.ingestion.IngestionBulkItemResponse;
import org.opensearch.action.ingestion.IngestionBulkRequest;
import org.opensearch.action.ingestion.IngestionBulkResponse;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.routing.OperationRouting;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.index.VersionType;
import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.ingest.AbstractProcessor;
import org.opensearch.ingest.IngestDocument;
import org.opensearch.ingest.Processor;
import org.opensearch.plugins.IngestPlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.transport.client.Client;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;

/**
 * Writes through the ingestion write API to a file-based index, on one node and on clusters laid out as in production:
 * a coordinating-only node in front of data nodes, with and without the ingest role.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
public class FileIngestionWriteApiIT extends OpenSearchIntegTestCase {

    private static final String INDEX = "orders";
    private static final String STREAM = "orders_stream";

    private Path baseDir;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(FilePlugin.class, NodeStampPlugin.class);
    }

    public void testSingleNodeWritesAreIndexedByTheirShards() throws Exception {
        internalCluster().startNode();
        createWriteEnabledIndex(Settings.EMPTY);

        IngestionBulkRequest request = new IngestionBulkRequest(INDEX);
        for (int i = 0; i < 30; i++) {
            request.add(new IndexRequest(INDEX).id("doc-" + i).source(Map.of("item", "item-" + i), XContentType.JSON));
        }
        request.add(new IndexRequest(INDEX).id("routed").routing("r1").source(Map.of("item", "routed"), XContentType.JSON));
        request.add(new IndexRequest(INDEX).source(Map.of("item", "generated"), XContentType.JSON));
        IngestionBulkResponse response = write(client(), request);

        assertFalse(response.hasFailures());
        IndexMetadata indexMetadata = clusterService().state().metadata().index(INDEX);
        for (int i = 0; i < request.numberOfActions(); i++) {
            DocWriteRequest<?> item = request.requests().get(i);
            IngestionBulkItemResponse itemResponse = response.getItems().get(i);
            assertEquals(IngestionBulkItemResponse.Result.ACCEPTED, itemResponse.getResult());
            assertEquals(
                Integer.valueOf(OperationRouting.generateShardId(indexMetadata, itemResponse.getId(), item.routing())),
                itemResponse.getPartition()
            );
            // the offset is the message's line in its partition file
            List<String> lines = Files.readAllLines(partitionFile(itemResponse.getPartition()), StandardCharsets.UTF_8);
            assertTrue(lines.get(Integer.parseInt(itemResponse.getOffset())).contains("\"_id\":\"" + itemResponse.getId() + "\""));
        }

        assertBusy(() -> assertEquals(32, count(client())));
        // GET routes by id (and routing), so it finds documents only if each landed in its shard's partition
        for (int i = 0; i < 30; i++) {
            assertTrue("doc-" + i, client().prepareGet(INDEX, "doc-" + i).get().isExists());
        }
        GetResponse routed = client().prepareGet(INDEX, "routed").setRouting("r1").get();
        assertTrue(routed.isExists());
        assertEquals("routed", routed.getSourceAsMap().get("item"));
        assertTrue(client().prepareGet(INDEX, response.getItems().get(31).getId()).get().isExists());
    }

    public void testSingleNodeDeletesAndExternalVersions() throws Exception {
        internalCluster().startNode();
        createWriteEnabledIndex(Settings.EMPTY);
        // one routing value puts every write in the same partition, which the shard reads in order
        String routing = "v";

        write(
            client(),
            new IngestionBulkRequest(INDEX).add(
                new IndexRequest(INDEX).id("a")
                    .routing(routing)
                    .version(5)
                    .versionType(VersionType.EXTERNAL)
                    .source(Map.of("item", "v5"), XContentType.JSON)
            ).add(new IndexRequest(INDEX).id("b").routing(routing).source(Map.of("item", "b"), XContentType.JSON))
        );

        // an older version is accepted by the stream but does not replace the newer document
        IngestionBulkResponse older = write(
            client(),
            new IngestionBulkRequest(INDEX).add(
                new IndexRequest(INDEX).id("a")
                    .routing(routing)
                    .version(3)
                    .versionType(VersionType.EXTERNAL)
                    .source(Map.of("item", "v3"), XContentType.JSON)
            )
                .add(new DeleteRequest(INDEX, "b").routing(routing))
                .add(new IndexRequest(INDEX).id("sentinel").routing(routing).source(Map.of("item", "sentinel"), XContentType.JSON))
        );
        assertFalse(older.hasFailures());
        // the sentinel is the last message of the partition, so once it is indexed every write before it has been applied
        assertBusy(() -> assertTrue(client().prepareGet(INDEX, "sentinel").setRouting(routing).get().isExists()));

        assertFalse(client().prepareGet(INDEX, "b").setRouting(routing).get().isExists());
        GetResponse a = client().prepareGet(INDEX, "a").setRouting(routing).get();
        assertEquals("v5", a.getSourceAsMap().get("item"));
        assertEquals(5, a.getVersion());
    }

    public void testSingleNodeWritesAreRejectedWhenDisabled() throws Exception {
        internalCluster().startNode();
        createWriteEnabledIndex(Settings.EMPTY);
        client().admin()
            .indices()
            .prepareUpdateSettings(INDEX)
            .setSettings(Settings.builder().put(IndexMetadata.INGESTION_SOURCE_WRITE_ENABLED_SETTING.getKey(), false))
            .get();

        ExecutionException e = expectThrows(ExecutionException.class, () -> write(client(), oneDocument("1")));
        assertTrue(e.getMessage(), e.getMessage().contains("does not accept writes"));
    }

    public void testCoordinatingNodeWritesAndForwardsPipelinesToIngestNodes() throws Exception {
        List<String> dataNodes = internalCluster().startNodes(2);
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        Client coordinatorClient = internalCluster().client(coordinator);
        createWriteEnabledIndex(Settings.EMPTY);
        // shards are spread over both data nodes, none on the coordinator
        Set<String> shardNodes = new HashSet<>();
        for (ShardRouting shard : clusterService().state().routingTable().allShards(INDEX)) {
            shardNodes.add(clusterService().state().nodes().get(shard.currentNodeId()).getName());
        }
        assertEquals(new HashSet<>(dataNodes), shardNodes);

        // without a pipeline the coordinator writes the messages itself
        IngestionBulkRequest direct = new IngestionBulkRequest(INDEX);
        for (int i = 0; i < 20; i++) {
            direct.add(new IndexRequest(INDEX).id("doc-" + i).source(Map.of("item", "item-" + i), XContentType.JSON));
        }
        assertFalse(write(coordinatorClient, direct).hasFailures());
        assertBusy(() -> assertEquals(20, count(coordinatorClient)));
        for (int i = 0; i < 20; i++) {
            assertTrue("doc-" + i, coordinatorClient.prepareGet(INDEX, "doc-" + i).get().isExists());
        }

        // with a default pipeline it forwards the request to an ingest node, which runs the pipeline and writes
        putNodeStampPipeline(coordinatorClient);
        setDefaultPipeline(coordinatorClient);
        IngestionBulkResponse piped = write(coordinatorClient, oneDocument("piped"));
        assertFalse(piped.hasFailures());
        int partition = piped.getItems().get(0).getPartition();
        String message = Files.readAllLines(partitionFile(partition), StandardCharsets.UTF_8)
            .get(Integer.parseInt(piped.getItems().get(0).getOffset()));
        @SuppressWarnings("unchecked")
        Map<String, Object> source = (Map<String, Object>) XContentHelper.convertToMap(
            new BytesArray(message),
            false,
            MediaTypeRegistry.JSON
        ).v2().get("_source");
        assertTrue("pipeline ran on " + source.get("processed_on"), dataNodes.contains((String) source.get("processed_on")));
        assertBusy(() -> assertTrue(coordinatorClient.prepareGet(INDEX, "piped").get().isExists()));
    }

    public void testPipelinesFailWithoutIngestNodes() throws Exception {
        Settings noIngest = Settings.builder().putList("node.roles", "cluster_manager", "data").build();
        internalCluster().startNodes(2, noIngest);
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        Client coordinatorClient = internalCluster().client(coordinator);
        createWriteEnabledIndex(Settings.EMPTY);

        // writes without a pipeline need no ingest node
        assertFalse(write(coordinatorClient, oneDocument("direct")).hasFailures());
        assertBusy(() -> assertTrue(coordinatorClient.prepareGet(INDEX, "direct").get().isExists()));

        putNodeStampPipeline(coordinatorClient);
        setDefaultPipeline(coordinatorClient);
        ExecutionException e = expectThrows(ExecutionException.class, () -> write(coordinatorClient, oneDocument("piped")));
        assertTrue(
            e.getMessage(),
            e.getMessage().contains("There are no ingest nodes in this cluster, unable to forward request to an ingest node.")
        );
        // nothing was written
        try (Stream<Path> files = Files.list(baseDir.resolve(STREAM))) {
            Set<String> written = files.flatMap(file -> readLines(file).stream())
                .filter(line -> line.contains("\"piped\""))
                .collect(Collectors.toSet());
            assertTrue(written.toString(), written.isEmpty());
        }
    }

    private void createWriteEnabledIndex(Settings extra) throws Exception {
        baseDir = createTempDir().resolve("fs_ingestion");
        Files.createDirectories(baseDir.resolve(STREAM));
        assertAcked(
            prepareCreate(INDEX).setSettings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 3)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put("index.replication.type", "SEGMENT")
                    .put("ingestion_source.type", "FILE")
                    .put("ingestion_source.pointer.init.reset", "earliest")
                    .put("ingestion_source.param.stream", STREAM)
                    .put("ingestion_source.param.base_directory", baseDir.toString())
                    .put(IndexMetadata.INGESTION_SOURCE_WRITE_ENABLED_SETTING.getKey(), true)
                    .put(extra)
            ).setMapping("item", "type=keyword", "processed_on", "type=keyword")
        );
        ensureGreen(INDEX);
    }

    private static IngestionBulkRequest oneDocument(String id) {
        return new IngestionBulkRequest(INDEX).add(new IndexRequest(INDEX).id(id).source(Map.of("item", id), XContentType.JSON));
    }

    private static IngestionBulkResponse write(Client client, IngestionBulkRequest request) throws Exception {
        return client.execute(IngestionBulkAction.INSTANCE, request).get();
    }

    private static long count(Client client) {
        client.admin().indices().prepareRefresh(INDEX).get();
        return client.prepareSearch(INDEX).setQuery(new MatchAllQueryBuilder()).get().getHits().getTotalHits().value();
    }

    private static void putNodeStampPipeline(Client client) {
        assertTrue(
            client.admin()
                .cluster()
                .preparePutPipeline("stamp", new BytesArray("{\"processors\":[{\"node_stamp\":{}}]}"), MediaTypeRegistry.JSON)
                .get()
                .isAcknowledged()
        );
    }

    private static void setDefaultPipeline(Client client) {
        assertAcked(
            client.admin().indices().prepareUpdateSettings(INDEX).setSettings(Settings.builder().put("index.default_pipeline", "stamp"))
        );
    }

    private Path partitionFile(int partition) {
        return baseDir.resolve(STREAM).resolve(partition + ".ndjson");
    }

    private static List<String> readLines(Path file) {
        try {
            return Files.readAllLines(file, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Registers a processor that records the name of the node it ran on, to show where pipelines run. */
    public static class NodeStampPlugin extends Plugin implements IngestPlugin {
        @Override
        public Map<String, Processor.Factory> getProcessors(Processor.Parameters parameters) {
            String nodeName = parameters.env.settings().get("node.name");
            return Map.of("node_stamp", (factories, tag, description, config) -> new AbstractProcessor(tag, description) {
                @Override
                public IngestDocument execute(IngestDocument document) {
                    document.setFieldValue("processed_on", nodeName);
                    return document;
                }

                @Override
                public String getType() {
                    return "node_stamp";
                }
            });
        }
    }
}
