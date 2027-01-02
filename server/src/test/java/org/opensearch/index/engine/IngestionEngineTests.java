/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.engine;

import org.apache.lucene.index.NoMergePolicy;
import org.opensearch.action.admin.indices.streamingingestion.state.ShardIngestionState;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.service.ClusterApplierService;
import org.opensearch.common.UUIDs;
import org.opensearch.common.lucene.Lucene;
import org.opensearch.common.settings.Settings;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.mapper.DocumentMapperForType;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.index.store.Store;
import org.opensearch.index.translog.Translog;
import org.opensearch.indices.pollingingest.IngestionSettings;
import org.opensearch.indices.pollingingest.PollingIngestStats;
import org.opensearch.indices.pollingingest.StreamPoller;
import org.opensearch.indices.pollingingest.XContentIngestionPayloadDecoder;
import org.opensearch.indices.replication.common.ReplicationType;
import org.opensearch.ingest.IngestService;
import org.opensearch.test.IndexSettingsModule;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.mockito.Mockito;

import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

public class IngestionEngineTests extends EngineTestCase {

    private IndexSettings indexSettings;
    private Store ingestionEngineStore;
    private IngestionEngine ingestionEngine;
    // the messages of the stream to ingest from
    private List<byte[]> messages;
    private EngineConfig engineConfig;
    private ClusterApplierService clusterApplierService;

    @Override
    @Before
    public void setUp() throws Exception {
        indexSettings = newIndexSettings();
        super.setUp();
        final AtomicLong globalCheckpoint = new AtomicLong(SequenceNumbers.NO_OPS_PERFORMED);
        ingestionEngineStore = createStore(indexSettings, newDirectory());
        // create some initial messages
        messages = new ArrayList<>();
        publishData("{\"_id\":\"2\",\"_source\":{\"name\":\"bob\", \"age\": 24}}");
        publishData("{\"_id\":\"1\",\"_source\":{\"name\":\"alice\", \"age\": 20}}");
        clusterApplierService = mock(ClusterApplierService.class);
        when(clusterApplierService.state()).thenReturn(ClusterState.EMPTY_STATE);
        ingestionEngine = buildIngestionEngine(globalCheckpoint, ingestionEngineStore, indexSettings, clusterApplierService);
    }

    private void publishData(String message) {
        messages.add(message.getBytes(StandardCharsets.UTF_8));
    }

    protected IndexSettings newIndexSettings() {
        return IndexSettingsModule.newIndexSettings(
            "index",
            Settings.builder()
                .put(IndexMetadata.SETTING_REPLICATION_TYPE, ReplicationType.SEGMENT)
                .put(IndexMetadata.SETTING_INGESTION_SOURCE_TYPE, "fake")
                .put(IndexMetadata.SETTING_INGESTION_SOURCE_POINTER_INIT_RESET, "earliest")
                .build()
        );
    }

    @Override
    @After
    public void tearDown() throws Exception {
        if (ingestionEngine != null) {
            ingestionEngine.close();
        }
        if (ingestionEngineStore != null) {
            ingestionEngineStore.close();
        }
        super.tearDown();
        engineConfig = null;
    }

    public void testCreateEngine() throws IOException {
        // wait for the engine to ingest all messages
        waitForResults(ingestionEngine, 2);
        // flush
        ingestionEngine.flush(false, true);
        Map<String, String> commitData = ingestionEngine.commitDataAsMap();
        // verify the commit data
        Assert.assertEquals(7, commitData.size());
        // the commiit data is the start of the current batch
        Assert.assertEquals("1", commitData.get(StreamPoller.BATCH_START));

        // validate ingestion state on successful engine creation
        ShardIngestionState ingestionState = ingestionEngine.getIngestionState();
        assertEquals("test", ingestionState.getIndex());
        assertEquals("DROP", ingestionState.getErrorPolicy());
        assertFalse(ingestionState.isPollerPaused());
        assertFalse(ingestionState.isWriteBlockEnabled());
    }

    public void testRecovery() throws IOException {
        // wait for the engine to ingest all messages
        waitForResults(ingestionEngine, 2);
        // flush
        ingestionEngine.flush(false, true);

        // ingest some new messages
        publishData("{\"_id\":\"3\",\"_source\":{\"name\":\"john\", \"age\": 30}}");
        publishData("{\"_id\":\"4\",\"_source\":{\"name\":\"jane\", \"age\": 25}}");
        ingestionEngine.close();
        ingestionEngine = buildIngestionEngine(new AtomicLong(0), ingestionEngineStore, indexSettings, clusterApplierService);
        waitForResults(ingestionEngine, 4);
    }

    public void testPushAPIFailures() {
        Engine.Index indexMock = Mockito.mock(Engine.Index.class);
        assertThrows(IngestionEngineException.class, () -> ingestionEngine.index(indexMock));
        Engine.Delete deleteMock = Mockito.mock(Engine.Delete.class);
        assertThrows(IngestionEngineException.class, () -> ingestionEngine.delete(deleteMock));
    }

    public void testCreationFailure() throws IOException {
        final AtomicLong globalCheckpoint = new AtomicLong(SequenceNumbers.NO_OPS_PERFORMED);
        FakeIngestionSource.FakeIngestionConsumerFactory consumerFactory = new FakeIngestionSource.FakeIngestionConsumerFactory(messages);
        Store mockStore = spy(store);
        // Not trimUnsafeCommits -- an ingestion engine no longer calls it. readLastCommittedSegmentsInfo is the
        // next store call in InternalEngine's constructor, so it fails engine creation the same way.
        doThrow(new IOException("Simulated IOException")).when(mockStore).readLastCommittedSegmentsInfo();

        EngineConfig engineConfig = config(
            indexSettings,
            mockStore,
            createTempDir(),
            NoMergePolicy.INSTANCE,
            null,
            null,
            globalCheckpoint::get
        );
        // overwrite the config with ingestion engine settings
        String mapping = "{\"properties\":{\"name\":{\"type\": \"text\"},\"age\":{\"type\": \"integer\"}}}}";
        MapperService mapperService = createMapperService(mapping);
        engineConfig = config(engineConfig, () -> new DocumentMapperForType(mapperService.documentMapper(), null), clusterApplierService);
        try {
            new IngestionEngine(engineConfig, consumerFactory, mock(IngestService.class), XContentIngestionPayloadDecoder.Factory.INSTANCE);
            fail("Expected EngineException to be thrown");
        } catch (EngineException e) {
            assertEquals("failed to create engine", e.getMessage());
            assertTrue(e.getCause() instanceof IOException);
            assertEquals("Simulated IOException", e.getCause().getMessage());
        }
    }

    public void testIngestionStateUpdate() {
        publishData("{\"_id\":\"3\",\"_source\":{\"name\":\"john\", \"age\": 30}}");
        publishData("{\"_id\":\"4\",\"_source\":{\"name\":\"jane\", \"age\": 25}}");
        waitForResults(ingestionEngine, 4);
        // flush
        ingestionEngine.flush(false, true);

        ShardIngestionState initialIngestionState = ingestionEngine.getIngestionState();
        assertEquals(false, initialIngestionState.isPollerPaused());

        publishData("{\"_id\":\"5\",\"_source\":{\"name\":\"john\", \"age\": 30}}");
        publishData("{\"_id\":\"6\",\"_source\":{\"name\":\"jane\", \"age\": 25}}");
        waitForResults(ingestionEngine, 6);

        // pause ingestion
        ingestionEngine.updateIngestionSettings(IngestionSettings.builder().setIsPaused(true).build());
        // resume ingestion with offset reset
        ingestionEngine.updateIngestionSettings(
            IngestionSettings.builder().setIsPaused(false).setResetState(StreamPoller.ResetState.RESET_BY_OFFSET).setResetValue("1").build()
        );
        ShardIngestionState resumedIngestionState = ingestionEngine.getIngestionState();
        assertEquals(false, resumedIngestionState.isPollerPaused());

        publishData("{\"_id\":\"7\",\"_source\":{\"name\":\"jane\", \"age\": 27}}");
        waitForResults(ingestionEngine, 7);
        PollingIngestStats stats = ingestionEngine.pollingIngestStats();
        assertEquals(6, stats.getConsumerStats().totalPolledCount());
    }

    public void testShouldPeriodicallyFlush() throws IOException {
        // Wait for messages to be ingested first so batchStartPointer is set
        waitForResults(ingestionEngine, 2);

        // Should flush because lastCommittedBatchStartPointer is null (no commit yet)
        assertTrue(ingestionEngine.shouldPeriodicallyFlush());

        // After first flush, lastCommittedBatchStartPointer is set
        ingestionEngine.flush(false, true);

        // Should not flush immediately after commit since pointer hasn't changed
        assertFalse(ingestionEngine.shouldPeriodicallyFlush());

        // Publish new messages, which will advance the batch start pointer
        publishData("{\"_id\":\"3\",\"_source\":{\"name\":\"john\", \"age\": 30}}");
        publishData("{\"_id\":\"4\",\"_source\":{\"name\":\"jane\", \"age\": 25}}");
        waitForResults(ingestionEngine, 4);

        // Should flush because batchStartPointer has changed since last commit
        assertTrue(ingestionEngine.shouldPeriodicallyFlush());

        // Flush again
        ingestionEngine.flush(false, true);

        // Should not flush immediately after commit
        assertFalse(ingestionEngine.shouldPeriodicallyFlush());
    }

    private IngestionEngine buildIngestionEngine(
        AtomicLong globalCheckpoint,
        Store store,
        IndexSettings settings,
        ClusterApplierService clusterApplierService
    ) throws IOException {
        return buildIngestionEngine(
            globalCheckpoint,
            store,
            settings,
            clusterApplierService,
            new FakeIngestionSource.FakeIngestionConsumerFactory(messages)
        );
    }

    private IngestionEngine buildIngestionEngine(
        AtomicLong globalCheckpoint,
        Store store,
        IndexSettings settings,
        ClusterApplierService clusterApplierService,
        FakeIngestionSource.FakeIngestionConsumerFactory consumerFactory
    ) throws IOException {
        if (engineConfig == null) {
            engineConfig = config(settings, store, createTempDir(), NoMergePolicy.INSTANCE, null, null, globalCheckpoint::get);
        }
        // overwrite the config with ingestion engine settings
        String mapping = "{\"properties\":{\"name\":{\"type\": \"text\"},\"age\":{\"type\": \"integer\"}}}}";
        MapperService mapperService = createMapperService(mapping);
        engineConfig = config(engineConfig, () -> new DocumentMapperForType(mapperService.documentMapper(), null), clusterApplierService);
        if (!Lucene.indexExists(store.directory())) {
            store.createEmpty(engineConfig.getIndexSettings().getIndexVersionCreated().luceneVersion);
            final String translogUuid = Translog.createEmptyTranslog(
                engineConfig.getTranslogConfig().getTranslogPath(),
                SequenceNumbers.NO_OPS_PERFORMED,
                shardId,
                primaryTerm.get()
            );
            store.associateIndexWithNewTranslog(translogUuid);
        }
        IngestionEngine ingestionEngine = new IngestionEngine(
            engineConfig,
            consumerFactory,
            mock(IngestService.class),
            XContentIngestionPayloadDecoder.Factory.INSTANCE
        );
        ingestionEngine.start();
        return ingestionEngine;
    }

    private void waitForResults(Engine engine, int numDocs) {
        await().atMost(3, TimeUnit.SECONDS).untilAsserted(() -> { Assert.assertTrue(resultsFound(engine, numDocs)); });
    }

    private boolean resultsFound(Engine engine, int numDocs) {
        engine.refresh("index");
        try (Engine.Searcher searcher = engine.acquireSearcher("index")) {
            return searcher.getIndexReader().numDocs() == numDocs;
        }
    }

    public void testIngestionSourceParamsUpdateReachesPollerWhenConsumerWasNeverCreated() throws Exception {
        // the engine from setUp uses a working factory; replace it with one that fails until the source is fixed
        ingestionEngine.close();

        AtomicInteger failedCreations = new AtomicInteger();
        FakeIngestionSource.FakeIngestionConsumerFactory factory = new FakeIngestionSource.FakeIngestionConsumerFactory(messages) {
            @Override
            public FakeIngestionSource.FakeIngestionConsumer createShardConsumer(
                String clientId,
                int shardId,
                IndexMetadata indexMetadata
            ) {
                if ("fixed".equals(indexMetadata.getIngestionSource().params().get("source")) == false) {
                    failedCreations.incrementAndGet();
                    throw new IllegalArgumentException("misconfigured source");
                }
                return super.createShardConsumer(clientId, shardId, indexMetadata);
            }
        };
        ingestionEngine = buildIngestionEngine(new AtomicLong(0), ingestionEngineStore, indexSettings, clusterApplierService, factory);

        // consumer creation fails, so the poller has no consumer
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertTrue(failedCreations.get() >= 1));
        assertFalse(resultsFound(ingestionEngine, 2));

        // fix the source through a dynamic settings update, the same path a user's update-settings call takes
        // (the engine listens on the IndexSettings of its EngineConfig, which the test framework copies from indexSettings)
        IndexSettings engineIndexSettings = engineConfig.getIndexSettings();
        IndexMetadata current = engineIndexSettings.getIndexMetadata();
        IndexMetadata fixed = IndexMetadata.builder(current)
            .settings(Settings.builder().put(current.getSettings()).put("index.ingestion_source.param.source", "fixed"))
            .build();
        engineIndexSettings.updateIndexMetadata(fixed);

        // the update must reach the poller even though it never had a consumer; if the update were skipped, this would time out
        // (the poller would retry with the stale metadata forever). 30s allows for the 10s consumer-init retry interval.
        await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> assertTrue(resultsFound(ingestionEngine, 2)));
    }

    public void testEngineOpensOnACommitNamingAnotherCopysTranslog() throws IOException {
        // Stands in for the remote store case, where a copy commits SegmentInfos downloaded from another copy:
        // associateIndexWithNewTranslog rewrites only TRANSLOG_UUID in the existing commit data.
        waitForResults(ingestionEngine, 2);
        ingestionEngine.flush(false, true);
        ingestionEngine.close();

        ingestionEngineStore.associateIndexWithNewTranslog(UUIDs.randomBase64UUID());

        ingestionEngine = buildIngestionEngine(
            new AtomicLong(SequenceNumbers.NO_OPS_PERFORMED),
            ingestionEngineStore,
            indexSettings,
            clusterApplierService
        );

        waitForResults(ingestionEngine, 2);
    }

    public void testConstructorWithNonNullIngestService() throws IOException {
        final AtomicLong globalCheckpoint = new AtomicLong(SequenceNumbers.NO_OPS_PERFORMED);
        Store testStore = createStore(indexSettings, newDirectory());
        FakeIngestionSource.FakeIngestionConsumerFactory consumerFactory = new FakeIngestionSource.FakeIngestionConsumerFactory(messages);

        EngineConfig config = config(indexSettings, testStore, createTempDir(), NoMergePolicy.INSTANCE, null, null, globalCheckpoint::get);
        String mapping = "{\"properties\":{\"name\":{\"type\": \"text\"},\"age\":{\"type\": \"integer\"}}}}";
        MapperService mapperService = createMapperService(mapping);
        config = config(config, () -> new DocumentMapperForType(mapperService.documentMapper(), null), clusterApplierService);

        testStore.createEmpty(config.getIndexSettings().getIndexVersionCreated().luceneVersion);
        final String translogUuid = Translog.createEmptyTranslog(
            config.getTranslogConfig().getTranslogPath(),
            SequenceNumbers.NO_OPS_PERFORMED,
            shardId,
            primaryTerm.get()
        );
        testStore.associateIndexWithNewTranslog(translogUuid);

        // non-null IngestService — engine should start with pipeline support available
        IngestService ingestService = mock(IngestService.class);
        IngestionEngine engine = new IngestionEngine(
            config,
            consumerFactory,
            ingestService,
            XContentIngestionPayloadDecoder.Factory.INSTANCE
        );
        engine.start();
        waitForResults(engine, 2);
        engine.close();
        testStore.close();
    }
}
