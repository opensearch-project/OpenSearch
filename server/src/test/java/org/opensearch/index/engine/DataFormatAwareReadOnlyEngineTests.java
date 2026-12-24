/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.engine;

import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.Directory;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.Version;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.lucene.Lucene;
import org.opensearch.common.lucene.index.OpenSearchDirectoryReader;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.BigArrays;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.IndexModule;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.engine.dataformat.DataFormatDescriptor;
import org.opensearch.index.engine.dataformat.DataFormatPlugin;
import org.opensearch.index.engine.dataformat.DataFormatRegistry;
import org.opensearch.index.engine.dataformat.ReaderManagerConfig;
import org.opensearch.index.engine.dataformat.stub.InMemoryCommitter;
import org.opensearch.index.engine.dataformat.stub.MockDataFormat;
import org.opensearch.index.engine.dataformat.stub.MockDataFormatPlugin;
import org.opensearch.index.engine.dataformat.stub.MockSearchBackEndPlugin;
import org.opensearch.index.engine.exec.DataFormatAwareIndexerFactory;
import org.opensearch.index.engine.exec.EngineReaderManager;
import org.opensearch.index.engine.exec.Indexer;
import org.opensearch.index.engine.exec.PolicyAwareGet;
import org.opensearch.index.engine.exec.Segment;
import org.opensearch.index.engine.exec.commit.CommitterFactory;
import org.opensearch.index.engine.exec.coord.CatalogSnapshot;
import org.opensearch.index.engine.exec.coord.CatalogSnapshotManager;
import org.opensearch.index.engine.exec.coord.DataformatAwareCatalogSnapshot;
import org.opensearch.index.get.DocumentLookupResult;
import org.opensearch.index.security.IndexReadAccessPolicy;
import org.opensearch.index.seqno.RetentionLeases;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.index.shard.ShardPath;
import org.opensearch.index.store.FsDirectoryFactory;
import org.opensearch.index.store.PrecomputedChecksumStrategy;
import org.opensearch.index.store.Store;
import org.opensearch.index.translog.Translog;
import org.opensearch.index.translog.TranslogConfig;
import org.opensearch.plugins.DocumentLookupProvider;
import org.opensearch.plugins.PluginsService;
import org.opensearch.plugins.SearchBackEndPlugin;
import org.opensearch.test.DummyShardLock;
import org.opensearch.test.IndexSettingsModule;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.opensearch.index.engine.EngineTestCase.tombstoneDocSupplier;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link DataFormatAwareReadOnlyEngine}.
 * Exercises constructor, write rejection, no-op translog, flush, close, failEngine,
 * and constant-return methods for the warm read-only primary engine.
 */
public class DataFormatAwareReadOnlyEngineTests extends OpenSearchTestCase {

    private ThreadPool threadPool;
    private Store store;
    private ShardId shardId;
    private AtomicLong primaryTerm;
    private MockDataFormat mockDataFormat;
    private MockDataFormatPlugin mockPlugin;
    /** When set, the engine's format reader is searchable. */
    private SearchableStubReaderManager searchableReaderManager;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        shardId = new ShardId(new Index("test", "_na_"), 0);
        primaryTerm = new AtomicLong(randomLongBetween(1, Long.MAX_VALUE));
        mockDataFormat = new MockDataFormat("composite", 100L, Set.of());
        mockPlugin = MockDataFormatPlugin.of(mockDataFormat);
        threadPool = new TestThreadPool(getClass().getName());
        store = createStore(warmIndexSettings());
    }

    @Override
    public void tearDown() throws Exception {
        try {
            store.close();
        } finally {
            terminate(threadPool);
        }
        super.tearDown();
    }

    private Store createStore(IndexSettings indexSettings) throws IOException {
        Directory dir = newDirectory();
        Path path = createTempDir().resolve(shardId.getIndex().getUUID()).resolve(String.valueOf(shardId.id()));
        ShardPath shardPath = new ShardPath(false, path, path, shardId);
        return new Store(
            shardId,
            indexSettings,
            dir,
            new DummyShardLock(shardId),
            Store.OnClose.EMPTY,
            shardPath,
            new FsDirectoryFactory()
        );
    }

    private IndexSettings warmIndexSettings() {
        return IndexSettingsModule.newIndexSettings(
            "test",
            Settings.builder()
                .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                .put(IndexSettings.INDEX_SOFT_DELETES_SETTING.getKey(), true)
                .put(IndexSettings.PLUGGABLE_DATAFORMAT_ENABLED_SETTING.getKey(), true)
                .put(IndexSettings.PLUGGABLE_DATAFORMAT_VALUE_SETTING.getKey(), mockDataFormat.name())
                .put(IndexMetadata.SETTING_REPLICATION_TYPE, "SEGMENT")
                .put(IndexModule.IS_WARM_INDEX_SETTING.getKey(), true)
                .build()
        );
    }

    private IndexSettings nonWarmIndexSettings() {
        return IndexSettingsModule.newIndexSettings(
            "test",
            Settings.builder()
                .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                .put(IndexSettings.INDEX_SOFT_DELETES_SETTING.getKey(), true)
                .put(IndexSettings.PLUGGABLE_DATAFORMAT_ENABLED_SETTING.getKey(), true)
                .put(IndexSettings.PLUGGABLE_DATAFORMAT_VALUE_SETTING.getKey(), mockDataFormat.name())
                .put(IndexMetadata.SETTING_REPLICATION_TYPE, "SEGMENT")
                .put(IndexModule.IS_WARM_INDEX_SETTING.getKey(), false)
                .build()
        );
    }

    /** Writes a Lucene commit so the engine's store bootstrap finds valid userData. */
    private void bootstrapStoreWithMetadata(Store store, String translogUUID, String historyUUID) throws IOException {
        try (
            IndexWriter writer = new IndexWriter(
                store.directory(),
                new IndexWriterConfig(Lucene.STANDARD_ANALYZER).setMergePolicy(NoMergePolicy.INSTANCE)
                    .setOpenMode(IndexWriterConfig.OpenMode.CREATE)
            )
        ) {
            Map<String, String> commitData = new HashMap<>();
            commitData.put(Translog.TRANSLOG_UUID_KEY, translogUUID);
            commitData.put(SequenceNumbers.LOCAL_CHECKPOINT_KEY, Long.toString(SequenceNumbers.NO_OPS_PERFORMED));
            commitData.put(SequenceNumbers.MAX_SEQ_NO, Long.toString(SequenceNumbers.NO_OPS_PERFORMED));
            commitData.put(Engine.MAX_UNSAFE_AUTO_ID_TIMESTAMP_COMMIT_ID, "-1");
            if (historyUUID != null) {
                commitData.put(Engine.HISTORY_UUID_KEY, historyUUID);
            }
            writer.setLiveCommitData(commitData.entrySet());
            writer.commit();
        }
    }

    private DataFormatAwareReadOnlyEngine createReadOnlyEngine() throws IOException {
        return createReadOnlyEngine(store, warmIndexSettings(), null);
    }

    private DataFormatAwareReadOnlyEngine createReadOnlyEngine(Store store, IndexSettings indexSettings, Engine.EventListener listener)
        throws IOException {
        String translogUUID = UUID.randomUUID().toString();
        String historyUUID = UUID.randomUUID().toString();
        bootstrapStoreWithMetadata(store, translogUUID, historyUUID);
        return new DataFormatAwareReadOnlyEngine(buildConfig(store, indexSettings, listener));
    }

    private DataFormatAwareReadOnlyEngine createReadOnlyEngineWithoutHistoryUUID() throws IOException {
        String translogUUID = UUID.randomUUID().toString();
        bootstrapStoreWithMetadata(store, translogUUID, null);
        return new DataFormatAwareReadOnlyEngine(buildConfig(store, warmIndexSettings(), null));
    }

    private EngineConfig buildConfig(Store store, IndexSettings indexSettings, Engine.EventListener listener) {
        return buildConfig(store, indexSettings, listener, config -> new InMemoryCommitter(store));
    }

    private EngineConfig buildConfig(
        Store store,
        IndexSettings indexSettings,
        Engine.EventListener listener,
        CommitterFactory committerFactory
    ) {
        Path translogPath = createTempDir().resolve("translog");
        TranslogConfig translogConfig = new TranslogConfig(
            shardId,
            translogPath,
            indexSettings,
            BigArrays.NON_RECYCLING_INSTANCE,
            "",
            false
        );
        DataFormatRegistry registry = createMockRegistry();
        EngineConfig.Builder builder = new EngineConfig.Builder().shardId(shardId)
            .threadPool(threadPool)
            .indexSettings(indexSettings)
            .store(store)
            .mergePolicy(NoMergePolicy.INSTANCE)
            .queryCache(IndexSearcher.getDefaultQueryCache())
            .queryCachingPolicy(IndexSearcher.getDefaultQueryCachingPolicy())
            .translogConfig(translogConfig)
            .flushMergesAfter(TimeValue.timeValueMinutes(5))
            .externalRefreshListener(List.of())
            .internalRefreshListener(List.of())
            .globalCheckpointSupplier(() -> SequenceNumbers.NO_OPS_PERFORMED)
            .retentionLeasesSupplier(() -> RetentionLeases.EMPTY)
            .primaryTermSupplier(primaryTerm::get)
            .tombstoneDocSupplier(tombstoneDocSupplier())
            .dataFormatRegistry(registry)
            .committerFactory(committerFactory)
            .readOnlyReplica(false);
        if (listener != null) {
            builder.eventListener(listener);
        }
        return builder.build();
    }

    private DataFormatRegistry createMockRegistry() {
        PluginsService pluginsService = mock(PluginsService.class);
        when(pluginsService.filterPlugins(DataFormatPlugin.class)).thenReturn(List.of(mockPlugin));
        SearchableStubReaderManager searchable = searchableReaderManager;
        SearchBackEndPlugin<?> backend = searchable == null
            ? new MockSearchBackEndPlugin(List.of(mockDataFormat.name()))
            : new MockSearchBackEndPlugin(List.of(mockDataFormat.name())) {
                @Override
                public EngineReaderManager<?> createReaderManager(ReaderManagerConfig settings) {
                    return searchable;
                }
            };
        when(pluginsService.filterPlugins(SearchBackEndPlugin.class)).thenReturn(List.of(backend));
        return new DataFormatRegistry(pluginsService);
    }

    private DataformatAwareCatalogSnapshot buildReplicationSnapshot(long id, long gen, long maxSeqNo, String historyUUID) {
        Map<String, String> userData = new HashMap<>();
        userData.put(SequenceNumbers.MAX_SEQ_NO, Long.toString(maxSeqNo));
        userData.put(SequenceNumbers.LOCAL_CHECKPOINT_KEY, Long.toString(maxSeqNo));
        userData.put(Translog.TRANSLOG_UUID_KEY, UUID.randomUUID().toString());
        if (historyUUID != null) {
            userData.put(Engine.HISTORY_UUID_KEY, historyUUID);
        }
        return (DataformatAwareCatalogSnapshot) CatalogSnapshotManager.createInitialSnapshot(
            id,
            gen,
            gen,
            List.<Segment>of(),
            gen,
            userData
        );
    }

    // ---------- Tests ----------

    public void testCreateEngine() throws IOException {
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            assertNotNull(engine.translogManager());
            assertEquals(SequenceNumbers.NO_OPS_PERFORMED, engine.getProcessedLocalCheckpoint());
            assertNotNull("historyUUID must be assigned", engine.getHistoryUUID());
            assertNotNull(engine.config());
        }
    }

    public void testCreateEngineWithHistoryUUID() throws IOException {
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            String historyUUID = engine.getHistoryUUID();
            assertNotNull("historyUUID must be read from commit", historyUUID);
            assertFalse("historyUUID must not be empty", historyUUID.isEmpty());
        }
    }

    public void testCreateEngineWithoutHistoryUUID() throws IOException {
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngineWithoutHistoryUUID()) {
            // Engine should fabricate a historyUUID when not in commit (same as NRT engine)
            assertNotNull("historyUUID must be fabricated when not in commit", engine.getHistoryUUID());
            assertFalse("fabricated historyUUID must not be empty", engine.getHistoryUUID().isEmpty());
        }
    }

    public void testWriteRejection() throws IOException {
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            expectThrows(UnsupportedOperationException.class, () -> engine.index(null));
            expectThrows(UnsupportedOperationException.class, () -> engine.delete(null));
            expectThrows(UnsupportedOperationException.class, () -> engine.noOp(null));
        }
    }

    public void testNoOpTranslog() throws IOException {
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            // UUID is valid (non-null, non-empty)
            String translogUUID = engine.translogManager().getTranslogUUID();
            assertNotNull("translog UUID must be non-null", translogUUID);
            assertFalse("translog UUID must not be empty", translogUUID.isEmpty());

            // Zero uncommitted operations
            assertEquals(0, engine.translogManager().getTranslogStats().getUncommittedOperations());
            assertEquals(0L, engine.translogManager().getTranslogStats().getUncommittedSizeInBytes());

            // Sync is a no-op (does not throw)
            engine.translogManager().syncTranslog();
        }
    }

    public void testFlushIsNoOp() throws IOException {
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            // flush is always a no-op on read-only engine (does not throw, does not commit)
            engine.flush(false, true);
            engine.flush(true, false);
            engine.flush();
            // Engine should still be open
            engine.ensureOpen();
        }
    }

    public void testCloseReleasesResources() throws IOException {
        DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine();
        engine.close();
        expectThrows(AlreadyClosedException.class, engine::ensureOpen);
    }

    public void testCloseIsIdempotent() throws IOException {
        DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine();
        engine.close();
        // Second close must be a no-op, not throw.
        engine.close();
    }

    public void testFlushAndClose() throws IOException {
        DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine();
        engine.flushAndClose();
        expectThrows(AlreadyClosedException.class, engine::ensureOpen);
    }

    public void testFailEngine() throws IOException {
        AtomicBoolean listenerCalled = new AtomicBoolean(false);
        Engine.EventListener listener = new Engine.EventListener() {
            @Override
            public void onFailedEngine(String reason, Exception e) {
                listenerCalled.set(true);
            }
        };
        DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine(store, warmIndexSettings(), listener);
        engine.failEngine("test-failure", new IOException("simulated"));
        expectThrows(AlreadyClosedException.class, engine::ensureOpen);
        assertTrue("event listener must be notified on failEngine", listenerCalled.get());
    }

    public void testOperationsAfterCloseThrowAlreadyClosed() throws IOException {
        DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine();
        engine.close();
        expectThrows(AlreadyClosedException.class, engine::acquireReader);
        expectThrows(AlreadyClosedException.class, engine::acquireSafeCatalogSnapshot);
    }

    public void testConstantReturns() throws IOException {
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            assertEquals(0L, engine.getWritingBytes());
            assertEquals(0L, engine.getHeapBytesUsed());
            assertFalse(engine.shouldPeriodicallyFlush());
        }
    }

    public void testIsReplicaIndexerReturnsFalse() throws IOException {
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            assertFalse("read-only primary engine must not identify as replica", engine.isReplicaIndexer());
        }
    }

    public void testCheckpointAccessorsOnFreshEngine() throws IOException {
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            assertEquals(SequenceNumbers.NO_OPS_PERFORMED, engine.getProcessedLocalCheckpoint());
            assertEquals(SequenceNumbers.NO_OPS_PERFORMED, engine.getPersistedLocalCheckpoint());
            // Persisted == processed for this engine
            assertEquals(engine.getProcessedLocalCheckpoint(), engine.getPersistedLocalCheckpoint());
        }
    }

    public void testAcquireReaderReturnsNonNull() throws IOException {
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            try (
                org.opensearch.common.concurrent.GatedCloseable<org.opensearch.index.engine.exec.Indexer.Reader> reader = engine
                    .acquireReader()
            ) {
                assertNotNull("acquireReader must return a non-null reader", reader.get());
            }
        }
    }

    public void testAcquireReaderCatalogSnapshotIsNonNull() throws IOException {
        // Regression test: DataFormatAwareReader.catalogSnapshot() must not NPE.
        // The permanentSnapshotRef is acquired at construction and stored in the reader —
        // callers using reader.catalogSnapshot() (e.g. LuceneAnalyticsBackendPlugin) must get a valid snapshot.
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            try (
                org.opensearch.common.concurrent.GatedCloseable<org.opensearch.index.engine.exec.Indexer.Reader> gated = engine
                    .acquireReader()
            ) {
                DataFormatAwareEngine.DataFormatAwareReader reader = (DataFormatAwareEngine.DataFormatAwareReader) gated.get();
                assertNotNull(
                    "reader.catalogSnapshot() must return non-null — permanentSnapshotRef must be wired into the reader",
                    reader.catalogSnapshot()
                );
            }
        }
    }

    public void testAcquireReaderMultipleTimesReturnsSameReaderObject() throws IOException {
        // The snapshot never changes for read-only engine — all acquireReader() calls
        // return the same underlying DataFormatAwareReader instance.
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            try (
                org.opensearch.common.concurrent.GatedCloseable<org.opensearch.index.engine.exec.Indexer.Reader> r1 = engine
                    .acquireReader();
                org.opensearch.common.concurrent.GatedCloseable<org.opensearch.index.engine.exec.Indexer.Reader> r2 = engine.acquireReader()
            ) {
                assertSame("all acquireReader() calls must return the same reader object", r1.get(), r2.get());
            }
        }
    }

    public void testMultipleSequentialReadQueriesAllGetValidSnapshot() throws IOException {
        // Sequential read queries: each acquireReader() returns a valid reader with non-null catalogSnapshot.
        // All return the same reader object and the same snapshot ID.
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            int queryCount = randomIntBetween(5, 20);
            DataFormatAwareEngine.DataFormatAwareReader firstReader = null;
            long firstSnapshotId = -1;

            for (int i = 0; i < queryCount; i++) {
                try (
                    org.opensearch.common.concurrent.GatedCloseable<org.opensearch.index.engine.exec.Indexer.Reader> gated = engine
                        .acquireReader()
                ) {
                    DataFormatAwareEngine.DataFormatAwareReader reader = (DataFormatAwareEngine.DataFormatAwareReader) gated.get();

                    assertNotNull("query " + i + ": reader must be non-null", reader);
                    assertNotNull("query " + i + ": catalogSnapshot must be non-null", reader.catalogSnapshot());

                    if (firstReader == null) {
                        firstReader = reader;
                        firstSnapshotId = reader.catalogSnapshot().getId();
                    } else {
                        assertSame("query " + i + ": must be same reader object as query 0", firstReader, reader);
                        assertEquals(
                            "query " + i + ": snapshot ID must be stable across all queries",
                            firstSnapshotId,
                            reader.catalogSnapshot().getId()
                        );
                    }
                }
            }
            // Engine must still be open after all queries
            engine.ensureOpen();
        }
    }

    public void testMultipleConcurrentReadQueriesAllGetValidSnapshot() throws Exception {
        // Concurrent read queries: N threads each call acquireReader() simultaneously.
        // All must get a non-null catalogSnapshot and the same reader object.
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            int threadCount = randomIntBetween(5, 15);
            CountDownLatch startLatch = new CountDownLatch(1);
            CountDownLatch doneLatch = new CountDownLatch(threadCount);
            List<Exception> exceptions = new ArrayList<>();
            List<DataFormatAwareEngine.DataFormatAwareReader> readersObserved = new java.util.concurrent.CopyOnWriteArrayList<>();

            ExecutorService executor = Executors.newFixedThreadPool(threadCount);
            try {
                for (int i = 0; i < threadCount; i++) {
                    executor.submit(() -> {
                        try {
                            startLatch.await();
                            try (
                                org.opensearch.common.concurrent.GatedCloseable<org.opensearch.index.engine.exec.Indexer.Reader> gated =
                                    engine.acquireReader()
                            ) {
                                DataFormatAwareEngine.DataFormatAwareReader reader = (DataFormatAwareEngine.DataFormatAwareReader) gated
                                    .get();
                                assertNotNull("concurrent reader must be non-null", reader);
                                assertNotNull("concurrent catalogSnapshot must be non-null", reader.catalogSnapshot());
                                readersObserved.add(reader);
                            }
                        } catch (Exception e) {
                            synchronized (exceptions) {
                                exceptions.add(e);
                            }
                        } finally {
                            doneLatch.countDown();
                        }
                    });
                }

                startLatch.countDown();
                assertTrue("all threads must complete within timeout", doneLatch.await(30, TimeUnit.SECONDS));
                assertTrue("no exceptions from concurrent readers, got: " + exceptions, exceptions.isEmpty());
                assertEquals("must have observed N reader instances", threadCount, readersObserved.size());

                // All threads must have seen the same reader object
                DataFormatAwareEngine.DataFormatAwareReader expected = readersObserved.get(0);
                for (DataFormatAwareEngine.DataFormatAwareReader r : readersObserved) {
                    assertSame("all concurrent queries must get the same reader object", expected, r);
                }
            } finally {
                executor.shutdown();
                executor.awaitTermination(10, TimeUnit.SECONDS);
            }

            // Engine must still be open after all concurrent reads
            engine.ensureOpen();
        }
    }

    public void testAcquireReaderCloseIsNoOpSnapshotRemainsValid() throws IOException {
        // Closing the GatedCloseable returned by acquireReader() must NOT release the permanent snapshot.
        // After close, the engine can still serve reads — snapshot is still valid.
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            // Acquire and immediately close
            org.opensearch.common.concurrent.GatedCloseable<org.opensearch.index.engine.exec.Indexer.Reader> r1 = engine.acquireReader();
            r1.close();

            // Engine can still serve a second read — snapshot was NOT released
            try (
                org.opensearch.common.concurrent.GatedCloseable<org.opensearch.index.engine.exec.Indexer.Reader> r2 = engine.acquireReader()
            ) {
                assertNotNull("engine must still serve reads after prior GatedCloseable.close()", r2.get());
                DataFormatAwareEngine.DataFormatAwareReader reader = (DataFormatAwareEngine.DataFormatAwareReader) r2.get();
                assertNotNull("catalogSnapshot must still be valid after prior close()", reader.catalogSnapshot());
            }
        }
    }

    public void testAcquireSafeCatalogSnapshotReturnsNonNull() throws IOException {
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            try (org.opensearch.common.concurrent.GatedCloseable<CatalogSnapshot> snapshot = engine.acquireSafeCatalogSnapshot()) {
                assertNotNull("acquireSafeCatalogSnapshot must return a non-null snapshot", snapshot.get());
            }
        }
    }

    // ---------- Checkpoint Tests ----------

    // ---------- Translog Tests ----------

    public void testTranslogSnapshotIsAlwaysEmpty() throws IOException {
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            assertEquals(0, engine.translogManager().getTranslogStats().getUncommittedOperations());
            assertEquals(0L, engine.translogManager().getTranslogStats().getUncommittedSizeInBytes());
        }
    }

    // ---------- Snapshot Ref-Counting Tests ----------

    public void testAcquireSafeCatalogSnapshotPreventsCleanupWhileHeld() throws IOException {
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            // Acquire a snapshot reference and verify it is non-null
            org.opensearch.common.concurrent.GatedCloseable<CatalogSnapshot> heldRef = engine.acquireSafeCatalogSnapshot();
            assertNotNull(heldRef.get());
            long heldId = heldRef.get().getId();

            // Snapshot ID is stable (warm primary is static — no new snapshots arrive)
            try (org.opensearch.common.concurrent.GatedCloseable<CatalogSnapshot> currentRef = engine.acquireSafeCatalogSnapshot()) {
                assertEquals("snapshot ID must remain stable", heldId, currentRef.get().getId());
            }

            heldRef.close();

            // After release, snapshot is still accessible and stable
            try (org.opensearch.common.concurrent.GatedCloseable<CatalogSnapshot> afterRef = engine.acquireSafeCatalogSnapshot()) {
                assertEquals("snapshot ID must be stable after ref release", heldId, afterRef.get().getId());
            }
        }
    }

    // ---------- Concurrent Close Tests ----------

    public void testConcurrentCloseExecutesExactlyOnce() throws Exception {
        DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine();
        int threadCount = randomIntBetween(2, 10);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(threadCount);
        List<Exception> exceptions = new ArrayList<>();

        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        try {
            for (int i = 0; i < threadCount; i++) {
                executor.submit(() -> {
                    try {
                        startLatch.await();
                        engine.close();
                    } catch (Exception e) {
                        synchronized (exceptions) {
                            exceptions.add(e);
                        }
                    } finally {
                        doneLatch.countDown();
                    }
                });
            }

            startLatch.countDown();
            assertTrue("all threads must complete within timeout", doneLatch.await(30, TimeUnit.SECONDS));
            assertTrue("no exceptions expected from concurrent close, got: " + exceptions, exceptions.isEmpty());
            expectThrows(AlreadyClosedException.class, engine::ensureOpen);
        } finally {
            executor.shutdown();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    // ---------- Commit UserData Tests ----------

    // ---------- Read Path Tests ----------

    public void testAcquireReaderAfterReplication() throws IOException {
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            // Apply a replication snapshot
            DataformatAwareCatalogSnapshot incoming = buildReplicationSnapshot(1L, 1L, 10L, UUID.randomUUID().toString());
            engine.finalizeReplication(incoming);

            // acquireReader should still work after replication
            try (
                org.opensearch.common.concurrent.GatedCloseable<org.opensearch.index.engine.exec.Indexer.Reader> reader = engine
                    .acquireReader()
            ) {
                assertNotNull("acquireReader must return a non-null reader after replication", reader.get());
            }
        }
    }

    // ---------- Engine Flip Integration Tests (DataFormatAwareIndexerFactory) ----------

    private EngineConfig buildWarmPrimaryConfig() throws IOException {
        String translogUUID = UUID.randomUUID().toString();
        String historyUUID = UUID.randomUUID().toString();
        bootstrapStoreWithMetadata(store, translogUUID, historyUUID);
        return buildConfig(store, warmIndexSettings(), null);
    }

    private EngineConfig buildReplicaConfig() throws IOException {
        IndexSettings replicaSettings = IndexSettingsModule.newIndexSettings(
            "test",
            Settings.builder()
                .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                .put(IndexSettings.INDEX_SOFT_DELETES_SETTING.getKey(), true)
                .put(IndexSettings.PLUGGABLE_DATAFORMAT_ENABLED_SETTING.getKey(), true)
                .put(IndexSettings.PLUGGABLE_DATAFORMAT_VALUE_SETTING.getKey(), mockDataFormat.name())
                .put(IndexMetadata.SETTING_REPLICATION_TYPE, "SEGMENT")
                .put(IndexModule.IS_WARM_INDEX_SETTING.getKey(), true)
                .build()
        );
        Store replicaStore = createStore(replicaSettings);
        Path translogPath = createTempDir().resolve("translog");
        String uuid = Translog.createEmptyTranslog(translogPath, SequenceNumbers.NO_OPS_PERFORMED, shardId, primaryTerm.get());
        bootstrapStoreWithMetadata(replicaStore, uuid, UUID.randomUUID().toString());
        TranslogConfig translogConfig = new TranslogConfig(
            shardId,
            translogPath,
            replicaSettings,
            BigArrays.NON_RECYCLING_INSTANCE,
            "",
            false
        );
        DataFormatRegistry registry = createMockRegistry();
        CommitterFactory committerFactory = config -> new InMemoryCommitter(replicaStore);
        return new EngineConfig.Builder().shardId(shardId)
            .threadPool(threadPool)
            .indexSettings(replicaSettings)
            .store(replicaStore)
            .mergePolicy(NoMergePolicy.INSTANCE)
            .translogConfig(translogConfig)
            .flushMergesAfter(TimeValue.timeValueMinutes(5))
            .externalRefreshListener(List.of())
            .internalRefreshListener(List.of())
            .globalCheckpointSupplier(() -> SequenceNumbers.NO_OPS_PERFORMED)
            .retentionLeasesSupplier(() -> RetentionLeases.EMPTY)
            .primaryTermSupplier(primaryTerm::get)
            .tombstoneDocSupplier(tombstoneDocSupplier())
            .dataFormatRegistry(registry)
            .committerFactory(committerFactory)
            .readOnlyReplica(true)
            .build();
    }

    private EngineConfig buildHotPrimaryConfig() throws IOException {
        IndexSettings hotSettings = nonWarmIndexSettings();
        Store hotStore = createStore(hotSettings);
        Path translogPath = createTempDir().resolve("translog");
        String translogUUID = Translog.createEmptyTranslog(translogPath, SequenceNumbers.NO_OPS_PERFORMED, shardId, primaryTerm.get());
        String historyUUID = UUID.randomUUID().toString();
        bootstrapStoreWithMetadata(hotStore, translogUUID, historyUUID);
        TranslogConfig translogConfig = new TranslogConfig(shardId, translogPath, hotSettings, BigArrays.NON_RECYCLING_INSTANCE, "", false);
        DataFormatRegistry registry = createMockRegistry();
        CommitterFactory committerFactory = config -> new InMemoryCommitter(hotStore);
        return new EngineConfig.Builder().shardId(shardId)
            .threadPool(threadPool)
            .indexSettings(hotSettings)
            .store(hotStore)
            .mergePolicy(NoMergePolicy.INSTANCE)
            .translogConfig(translogConfig)
            .flushMergesAfter(TimeValue.timeValueMinutes(5))
            .externalRefreshListener(List.of())
            .internalRefreshListener(List.of())
            .globalCheckpointSupplier(() -> SequenceNumbers.NO_OPS_PERFORMED)
            .retentionLeasesSupplier(() -> RetentionLeases.EMPTY)
            .primaryTermSupplier(primaryTerm::get)
            .tombstoneDocSupplier(tombstoneDocSupplier())
            .dataFormatRegistry(registry)
            .committerFactory(committerFactory)
            .readOnlyReplica(false)
            .build();
    }

    public void testFactoryCreatesReadOnlyEngineForWarmPrimary() throws IOException {
        EngineConfig config = buildWarmPrimaryConfig();
        DataFormatAwareIndexerFactory factory = new DataFormatAwareIndexerFactory();
        Indexer engine = factory.createIndexer(config);
        try {
            assertThat(engine, instanceOf(DataFormatAwareReadOnlyEngine.class));
        } finally {
            engine.close();
        }
    }

    public void testFactoryCreatesNRTEngineForReplica() throws IOException {
        EngineConfig config = buildReplicaConfig();
        DataFormatAwareIndexerFactory factory = new DataFormatAwareIndexerFactory();
        Indexer engine = factory.createIndexer(config);
        try {
            assertThat(engine, instanceOf(DataFormatAwareNRTReplicationEngine.class));
        } finally {
            engine.close();
            config.getStore().close();
        }
    }

    public void testFactoryCreatesWritableEngineForHotPrimary() throws IOException {
        EngineConfig config = buildHotPrimaryConfig();
        DataFormatAwareIndexerFactory factory = new DataFormatAwareIndexerFactory();
        Indexer engine = factory.createIndexer(config);
        try {
            assertThat(engine, instanceOf(DataFormatAwareEngine.class));
        } finally {
            engine.close();
            config.getStore().close();
        }
    }

    // ---------- commitStats Tests ----------

    /**
     * commitStats() must delegate to the committer's (cached) stats and NOT re-read the store on
     * each call. Proven two ways: the committer's getCommitStats() is invoked once per call, and the
     * exact instance it returns is propagated unchanged through the engine.
     */
    public void testCommitStatsDelegatesToCommitter() throws IOException {
        String translogUUID = UUID.randomUUID().toString();
        String historyUUID = UUID.randomUUID().toString();
        bootstrapStoreWithMetadata(store, translogUUID, historyUUID);
        RecordingCommitter recordingCommitter = new RecordingCommitter(store);
        try (
            DataFormatAwareReadOnlyEngine engine = new DataFormatAwareReadOnlyEngine(
                buildConfig(store, warmIndexSettings(), null, config -> recordingCommitter)
            )
        ) {
            int before = recordingCommitter.getCommitStatsCalls.get();

            CommitStats first = engine.commitStats();
            CommitStats second = engine.commitStats();

            assertNotNull("commitStats must not be null", first);
            assertEquals(
                "commitStats() must call committer.getCommitStats() exactly once per invocation",
                before + 2,
                recordingCommitter.getCommitStatsCalls.get()
            );
            assertSame("engine must return the committer's cached CommitStats instance unchanged", first, second);
            assertSame("engine must return the committer's cached CommitStats instance", recordingCommitter.cached, first);
        }
    }

    /** commitStats() must surface the committer's actual commit point (correct generation). */
    public void testCommitStatsReturnsExpectedGeneration() throws IOException {
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            long expectedGeneration = store.readLastCommittedSegmentsInfo().getGeneration();
            CommitStats commitStats = engine.commitStats();
            assertNotNull(commitStats);
            assertEquals("commitStats must report the committed generation", expectedGeneration, commitStats.getGeneration());
            assertNotNull("commitStats must carry a commit id", commitStats.getId());
        }
    }

    /** commitStats() must honor engine lifecycle — after close it must throw, not read the store. */
    public void testCommitStatsAfterCloseThrowsAlreadyClosed() throws IOException {
        DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine();
        engine.close();
        expectThrows(AlreadyClosedException.class, engine::commitStats);
    }

    /**
     * Test committer that records how many times getCommitStats() is called and always returns the
     * same cached instance — mirroring the production committer, which caches SegmentInfos so stats
     * calls do no I/O.
     */
    private static class RecordingCommitter extends InMemoryCommitter {
        final AtomicInteger getCommitStatsCalls = new AtomicInteger();
        final CommitStats cached;

        RecordingCommitter(Store store) throws IOException {
            super(store);
            // Build the cached value once via the base (store-reading) implementation, then serve it
            // from memory on every subsequent call — no further store reads.
            this.cached = super.getCommitStats();
        }

        @Override
        public CommitStats getCommitStats() {
            getCommitStatsCalls.incrementAndGet();
            return cached;
        }
    }

    public void testNoOpDeletionPolicyNeverDeletesSnapshots() {
        DataFormatAwareReadOnlyEngine.NoOpCatalogSnapshotDeletionPolicy policy =
            new DataFormatAwareReadOnlyEngine.NoOpCatalogSnapshotDeletionPolicy();

        // onInit should return empty list (nothing to delete)
        List<CatalogSnapshot> initResult = policy.onInit(List.of(mock(CatalogSnapshot.class), mock(CatalogSnapshot.class)));
        assertTrue("onInit should return empty list", initResult.isEmpty());

        // onCommit should return empty list (nothing to delete)
        List<CatalogSnapshot> commitResult = policy.onCommit(List.of(mock(CatalogSnapshot.class)));
        assertTrue("onCommit should return empty list", commitResult.isEmpty());

        // Empty input should also work
        assertTrue("onInit with empty list should return empty", policy.onInit(List.of()).isEmpty());
        assertTrue("onCommit with empty list should return empty", policy.onCommit(List.of()).isEmpty());
    }

    // ---------- getById Tests ----------

    private Engine.Get realtimeGet(String id) {
        return new Engine.Get(true, true, id, new org.apache.lucene.index.Term("_id", org.opensearch.index.mapper.Uid.encodeId(id)));
    }

    private DataFormatAwareReadOnlyEngine createReadOnlyEngineWithProvider(org.opensearch.plugins.DocumentLookupProvider provider)
        throws IOException {
        String translogUUID = UUID.randomUUID().toString();
        String historyUUID = UUID.randomUUID().toString();
        bootstrapStoreWithMetadata(store, translogUUID, historyUUID);
        Path translogPath = createTempDir().resolve("translog");
        TranslogConfig translogConfig = new TranslogConfig(
            shardId,
            translogPath,
            warmIndexSettings(),
            BigArrays.NON_RECYCLING_INSTANCE,
            "",
            false
        );
        DataFormatRegistry registry = createMockRegistry();
        CommitterFactory committerFactory = config -> new InMemoryCommitter(store) {
            @Override
            public List<CatalogSnapshot> listCommittedSnapshots() {
                Map<String, String> userData = new HashMap<>();
                userData.put(SequenceNumbers.LOCAL_CHECKPOINT_KEY, Long.toString(SequenceNumbers.NO_OPS_PERFORMED));
                userData.put(SequenceNumbers.MAX_SEQ_NO, Long.toString(SequenceNumbers.NO_OPS_PERFORMED));
                userData.put(Translog.TRANSLOG_UUID_KEY, UUID.randomUUID().toString());
                userData.put(Engine.HISTORY_UUID_KEY, UUID.randomUUID().toString());
                DataformatAwareCatalogSnapshot snapshot = (DataformatAwareCatalogSnapshot) CatalogSnapshotManager.createInitialSnapshot(
                    0L,
                    0L,
                    0L,
                    List.of(new Segment(1L, Map.of())),
                    -1L,
                    userData
                );
                snapshot.setLastCommitInfo("segments_1", 1L, 0L);
                return List.of(snapshot);
            }
        };
        EngineConfig config = new EngineConfig.Builder().shardId(shardId)
            .threadPool(threadPool)
            .indexSettings(warmIndexSettings())
            .store(store)
            .mergePolicy(org.apache.lucene.index.NoMergePolicy.INSTANCE)
            .translogConfig(translogConfig)
            .flushMergesAfter(TimeValue.timeValueMinutes(5))
            .externalRefreshListener(List.of())
            .internalRefreshListener(List.of())
            .globalCheckpointSupplier(() -> SequenceNumbers.NO_OPS_PERFORMED)
            .retentionLeasesSupplier(() -> RetentionLeases.EMPTY)
            .primaryTermSupplier(primaryTerm::get)
            .tombstoneDocSupplier(tombstoneDocSupplier())
            .dataFormatRegistry(registry)
            .committerFactory(committerFactory)
            .readOnlyReplica(false)
            .build();
        return new DataFormatAwareReadOnlyEngine(config, provider);
    }

    /** Calls getById(PolicyAwareGet, searcherFactory) without read-access restrictions and unwraps the
     *  pre-materialized lookup. DFA engines ignore the searcher factory, so a no-op factory is supplied. */
    private static DocumentLookupResult getByIdLookup(DataFormatAwareReadOnlyEngine engine, Engine.Get get) throws IOException {
        Engine.GetResult result = engine.getById(
            PolicyAwareGet.of(get, IndexReadAccessPolicy.Combined.unrestricted()),
            (source, scope) -> null
        );
        return result.exists() ? ((DocumentLookupResult.PreMaterialized) result).lookup() : DocumentLookupResult.notFound(get.id());
    }

    public void testGetByIdThrowsWhenNoProvider() throws IOException {
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            Engine.Get get = realtimeGet("1");
            expectThrows(UnsupportedOperationException.class, () -> getByIdLookup(engine, get));
        }
    }

    public void testGetByIdReturnsNotFoundOnEmptyCatalog() throws IOException {
        DocumentLookupProvider provider = mock(DocumentLookupProvider.class);
        String translogUUID = UUID.randomUUID().toString();
        String historyUUID = UUID.randomUUID().toString();
        bootstrapStoreWithMetadata(store, translogUUID, historyUUID);
        EngineConfig config = buildConfig(store, warmIndexSettings(), null);
        try (DataFormatAwareReadOnlyEngine engine = new DataFormatAwareReadOnlyEngine(config, provider)) {
            Engine.Get get = realtimeGet("1");
            DocumentLookupResult result = getByIdLookup(engine, get);
            assertFalse("should return not found when catalog has no segments", result.exists());
        }
    }

    public void testGetByIdReturnsDocWhenNoConflict() throws IOException {
        DocumentLookupProvider provider = mock(DocumentLookupProvider.class);
        when(provider.getById(any(), any(), any(), any())).thenReturn(
            new DocumentLookupResult("1", 1L, true, null, 0L, 1L, Map.of(), Map.of())
        );
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngineWithProvider(provider)) {
            Engine.Get get = realtimeGet("1");
            DocumentLookupResult result = getByIdLookup(engine, get);
            assertTrue("doc should be found", result.exists());
            assertEquals(1L, result.version());
        }
    }

    public void testGetByIdThrowsVersionConflictForReads() throws IOException {
        DocumentLookupProvider provider = mock(DocumentLookupProvider.class);
        when(provider.getById(any(), any(), any(), any())).thenReturn(
            new DocumentLookupResult("1", 5L, true, null, 0L, 1L, Map.of(), Map.of())
        );
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngineWithProvider(provider)) {
            Engine.Get get = realtimeGet("1").version(3L).versionType(org.opensearch.index.VersionType.EXTERNAL);
            expectThrows(VersionConflictEngineException.class, () -> getByIdLookup(engine, get));
        }
    }

    public void testGetByIdThrowsOnSeqNoMismatch() throws IOException {
        DocumentLookupProvider provider = mock(DocumentLookupProvider.class);
        when(provider.getById(any(), any(), any(), any())).thenReturn(
            new DocumentLookupResult("1", 1L, true, null, 5L, 1L, Map.of(), Map.of())
        );
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngineWithProvider(provider)) {
            Engine.Get get = realtimeGet("1").setIfSeqNo(99L).setIfPrimaryTerm(1L);
            expectThrows(VersionConflictEngineException.class, () -> getByIdLookup(engine, get));
        }
    }

    public void testGetByIdThrowsOnPrimaryTermMismatch() throws IOException {
        DocumentLookupProvider provider = mock(DocumentLookupProvider.class);
        when(provider.getById(any(), any(), any(), any())).thenReturn(
            new DocumentLookupResult("1", 1L, true, null, 5L, 1L, Map.of(), Map.of())
        );
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngineWithProvider(provider)) {
            Engine.Get get = realtimeGet("1").setIfSeqNo(5L).setIfPrimaryTerm(99L);
            expectThrows(VersionConflictEngineException.class, () -> getByIdLookup(engine, get));
        }
    }

    /** A warm shard with no searchable format rejects {@code _search} with a 400 and a closed engine refuses. */
    public void testSearchWithoutSearchableFormatIsBadRequest() throws IOException {
        DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine();
        try {
            final int storeRefsOpen = store.refCount();
            OpenSearchStatusException e = expectThrows(
                OpenSearchStatusException.class,
                () -> engine.acquireSearcherSupplier(Function.identity(), Engine.SearcherScope.EXTERNAL)
            );
            assertEquals(RestStatus.BAD_REQUEST, e.status());
            assertThat(e.getMessage(), containsString("does not support _search"));
            assertEquals(storeRefsOpen, store.refCount());
        } finally {
            engine.close();
        }
        expectThrows(
            AlreadyClosedException.class,
            () -> engine.acquireSearcherSupplier(Function.identity(), Engine.SearcherScope.EXTERNAL)
        );
    }

    /** A warm shard reuses the format's {@link OpenSearchDirectoryReader}, so request cache keys stay stable. */
    public void testSearchersShareRequestCacheKey() throws IOException {
        useSearchableReaderManager();
        try (
            DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine();
            Engine.SearcherSupplier first = engine.acquireSearcherSupplier(Function.identity(), Engine.SearcherScope.EXTERNAL);
            Engine.SearcherSupplier second = engine.acquireSearcherSupplier(Function.identity(), Engine.SearcherScope.EXTERNAL);
            Engine.Searcher a = first.acquireSearcher("test");
            Engine.Searcher b = second.acquireSearcher("test")
        ) {
            assertSame(searchableReaderManager.currentReader(), a.getDirectoryReader());
            assertEquals(DataFormatAwareEngineTests.requestCacheKeyId(a), DataFormatAwareEngineTests.requestCacheKeyId(b));
        }
    }

    /**
     * The warm engine's reader reference has a no-op close, so the supplier itself must pin the store and the
     * reader for an open scroll or PIT to survive engine close.
     */
    public void testOpenSearcherSupplierSurvivesEngineClose() throws IOException {
        useSearchableReaderManager();
        final int storeRefsBefore = store.refCount();
        final Engine.SearcherSupplier supplier;
        final OpenSearchDirectoryReader reader;
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            supplier = engine.acquireSearcherSupplier(Function.identity(), Engine.SearcherScope.EXTERNAL);
            reader = searchableReaderManager.currentReader();
        }
        try {
            assertThat(reader.getRefCount(), greaterThan(0));
            assertEquals(storeRefsBefore + 1, store.refCount());
            try (Engine.Searcher searcher = supplier.acquireSearcher("next_page")) {
                searcher.search(MatchAllDocsQuery.INSTANCE, 1);
            }
        } finally {
            supplier.close();
        }
        assertEquals(0, reader.getRefCount());
        assertEquals(storeRefsBefore, store.refCount());
    }

    /** A warm shard, like a hot one, serves only {@link Engine.SearcherScope#EXTERNAL} searchers. */
    public void testAcquireSearcherSupplierRejectsInternalScope() throws IOException {
        useSearchableReaderManager();
        try (DataFormatAwareReadOnlyEngine engine = createReadOnlyEngine()) {
            AssertionError e = expectThrows(
                AssertionError.class,
                () -> engine.acquireSearcherSupplier(Function.identity(), Engine.SearcherScope.INTERNAL)
            );
            assertThat(e.getMessage(), containsString("unexpected searcher scope INTERNAL"));
        }
    }

    /** Gives the warm engine one searchable format reader; the default mock plugin describes no formats. */
    private void useSearchableReaderManager() {
        searchableReaderManager = new SearchableStubReaderManager(store, shardId);
        mockPlugin = new MockDataFormatPlugin(mockDataFormat) {
            @Override
            public Map<String, Supplier<DataFormatDescriptor>> getFormatDescriptors(
                IndexSettings indexSettings,
                DataFormatRegistry dataFormatRegistry
            ) {
                return Map.of(
                    mockDataFormat.name(),
                    () -> new DataFormatDescriptor(mockDataFormat.name(), new PrecomputedChecksumStrategy())
                );
            }
        };
    }
}
