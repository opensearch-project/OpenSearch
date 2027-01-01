/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
/*
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.opensearch.indices;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.search.similarities.BM25Similarity;
import org.apache.lucene.search.similarities.Similarity;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.Lock;
import org.opensearch.Version;
import org.opensearch.action.OriginalIndices;
import org.opensearch.action.admin.indices.alias.IndicesAliasesRequest.AliasActions;
import org.opensearch.action.admin.indices.stats.CommonStatsFlags;
import org.opensearch.action.admin.indices.stats.CommonStatsFlags.Flag;
import org.opensearch.action.admin.indices.stats.IndexShardStats;
import org.opensearch.action.search.MultiSearchAction;
import org.opensearch.action.search.MultiSearchRequest;
import org.opensearch.action.search.MultiSearchResponse;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchTask;
import org.opensearch.action.search.SearchType;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexGraveyard;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.UUIDs;
import org.opensearch.common.lucene.index.OpenSearchDirectoryReader.DelegatingCacheHelper;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.common.util.io.IOUtils;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.Strings;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.core.util.FileSystemUtils;
import org.opensearch.env.NodeEnvironment;
import org.opensearch.env.ShardLock;
import org.opensearch.env.ShardLockObtainFailedException;
import org.opensearch.gateway.GatewayMetaState;
import org.opensearch.gateway.LocalAllocateDangledIndices;
import org.opensearch.gateway.MetaStateService;
import org.opensearch.index.IndexModule;
import org.opensearch.index.IndexService;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.engine.Engine;
import org.opensearch.index.engine.EngineConfig;
import org.opensearch.index.engine.EngineFactory;
import org.opensearch.index.engine.InternalEngine;
import org.opensearch.index.engine.InternalEngineFactory;
import org.opensearch.index.engine.exec.EngineBackedIndexerFactory;
import org.opensearch.index.mapper.KeywordFieldMapper;
import org.opensearch.index.mapper.Mapper;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.query.ParentTaskQueryRewriteContext;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.QueryRewriteContext;
import org.opensearch.index.search.stats.SearchStats;
import org.opensearch.index.shard.IllegalIndexShardStateException;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.shard.IndexShardState;
import org.opensearch.index.shard.ShardPath;
import org.opensearch.index.similarity.NonNegativeScoresSimilarity;
import org.opensearch.index.store.IndexStoreListener;
import org.opensearch.indices.IndicesService.ShardDeletionCheckResult;
import org.opensearch.plugins.EnginePlugin;
import org.opensearch.plugins.IndexStorePlugin;
import org.opensearch.plugins.MapperPlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.plugins.SearchStatsContributor;
import org.opensearch.search.SearchService;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.internal.AliasFilter;
import org.opensearch.search.internal.ContextIndexSearcher;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.internal.ShardSearchRequest;
import org.opensearch.search.query.QueryPhase;
import org.opensearch.search.query.QueryPhaseExecutionException;
import org.opensearch.tasks.Task;
import org.opensearch.tasks.TaskManager;
import org.opensearch.test.IndexSettingsModule;
import org.opensearch.test.OpenSearchSingleNodeTestCase;
import org.opensearch.test.TestSearchContext;
import org.opensearch.test.hamcrest.RegexMatcher;
import org.opensearch.transport.TransportService;
import org.opensearch.transport.client.Client;
import org.opensearch.transport.client.node.NodeClient;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.opensearch.action.support.WriteRequest.RefreshPolicy.IMMEDIATE;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertHitCount;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasToString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class IndicesServiceTests extends OpenSearchSingleNodeTestCase {

    public IndicesService getIndicesService() {
        return getInstanceFromNode(IndicesService.class);
    }

    public void testRewriteContextWithoutParentDoesNotInstallOne() {
        final ThreadContext context = client().threadPool().getThreadContext();
        for (final TaskId parentId : new TaskId[] { null, TaskId.EMPTY_TASK_ID }) {
            final QueryRewriteContext rewrite = getIndicesService().getRewriteContext(System::currentTimeMillis, parentId);
            final AtomicBoolean completed = new AtomicBoolean();
            rewrite.registerAsyncAction((client, listener) -> {
                assertNull(ParentTaskQueryRewriteContext.getRewriteParentTaskId(context));
                listener.onResponse(null);
            });
            rewrite.executeAsyncActions(ActionListener.wrap(result -> completed.set(true), exception -> fail(exception.toString())));
            assertTrue(completed.get());
        }
    }

    public void testRewriteParentContextIsRestoredOnAsyncActionCompletion() {
        final ThreadContext context = client().threadPool().getThreadContext();
        final TaskId parentId = new TaskId("local", 1);
        for (final boolean fail : new boolean[] { false, true }) {
            final QueryRewriteContext rewrite = getIndicesService().getRewriteContext(System::currentTimeMillis, parentId);
            final RuntimeException failure = new RuntimeException("rewrite failed");
            final AtomicBoolean completed = new AtomicBoolean();
            rewrite.registerAsyncAction((client, listener) -> {
                assertEquals(parentId, ParentTaskQueryRewriteContext.getRewriteParentTaskId(context));
                if (fail) {
                    listener.onFailure(failure);
                } else {
                    listener.onResponse(null);
                }
                assertEquals(parentId, ParentTaskQueryRewriteContext.getRewriteParentTaskId(context));
            });

            assertNull(ParentTaskQueryRewriteContext.getRewriteParentTaskId(context));
            rewrite.executeAsyncActions(ActionListener.wrap(result -> {
                assertFalse(fail);
                assertNull(ParentTaskQueryRewriteContext.getRewriteParentTaskId(context));
                completed.set(true);
            }, exception -> {
                assertTrue(fail);
                assertSame(failure, exception);
                assertNull(ParentTaskQueryRewriteContext.getRewriteParentTaskId(context));
                completed.set(true);
            }));
            assertTrue(completed.get());
            assertNull(ParentTaskQueryRewriteContext.getRewriteParentTaskId(context));
        }
    }

    public void testReusingSearchRequestDoesNotRetainRewriteParent() {
        final TransportService transport = getInstanceFromNode(TransportService.class);
        final TaskManager tasks = transport.getTaskManager();
        final Task parent = tasks.register("transport", "test:rewrite", new SearchRequest());
        final TaskId parentId = new TaskId(transport.getLocalNode().getId(), parent.getId());
        final Client plugin = client().filterWithHeader(Map.of("X-Opaque-Id", "plugin-search"));
        try {
            for (final boolean useSuppliedClient : List.of(false, true)) {
                for (final TaskId explicit : List.of(TaskId.EMPTY_TASK_ID, new TaskId("other-node", 99))) {
                    assertSearchParentOnReuse(plugin, parentId, explicit, useSuppliedClient);
                }
            }
            assertMultiSearchParentOnReuse(parentId);
        } finally {
            tasks.unregister(parent);
        }
    }

    private void assertMultiSearchParentOnReuse(TaskId parentId) {
        final NodeClient node = getInstanceFromNode(NodeClient.class);
        final MultiSearchRequest request = new MultiSearchRequest().add(new SearchRequest());
        final QueryRewriteContext rewrite = getIndicesService().getRewriteContext(System::currentTimeMillis, parentId);
        final AtomicReference<Task> firstTask = new AtomicReference<>();
        rewrite.registerAsyncAction(
            (ignored, listener) -> firstTask.set(
                node.executeLocally(MultiSearchAction.INSTANCE, request, ActionListener.map(listener, response -> null))
            )
        );
        final PlainActionFuture<Void> completed = PlainActionFuture.newFuture();
        rewrite.executeAsyncActions(completed);
        completed.actionGet();
        final PlainActionFuture<MultiSearchResponse> second = PlainActionFuture.newFuture();
        final Task secondTask = node.executeLocally(MultiSearchAction.INSTANCE, request, second);
        second.actionGet();
        assertEquals(parentId, firstTask.get().getParentTaskId());
        assertFalse(secondTask.getParentTaskId().isSet());
        assertFalse(request.getParentTask().isSet());
    }

    private void assertSearchParentOnReuse(Client plugin, TaskId parentId, TaskId explicit, boolean useSuppliedClient) {
        final List<TaskId> observed = new ArrayList<>();
        final SearchRequest nested = new SearchRequest() {
            @Override
            public SearchTask createTask(long id, String type, String action, TaskId parent, Map<String, String> headers) {
                observed.add(parent);
                return super.createTask(id, type, action, parent, headers);
            }
        };
        nested.setParentTask(explicit);
        final QueryRewriteContext rewrite = getIndicesService().getRewriteContext(System::currentTimeMillis, parentId);
        final AtomicReference<Runnable> deferred = new AtomicReference<>();
        rewrite.registerAsyncAction((supplied, listener) -> {
            if (useSuppliedClient) {
                deferred.set(() -> supplied.search(nested, ActionListener.map(listener, response -> null)));
            } else {
                plugin.search(nested, ActionListener.map(listener, response -> null));
            }
        });
        final PlainActionFuture<Void> completed = PlainActionFuture.newFuture();
        rewrite.executeAsyncActions(completed);
        if (useSuppliedClient) {
            deferred.get().run();
        }
        completed.actionGet();
        plugin.search(nested).actionGet();
        assertEquals(List.of(explicit.isSet() ? explicit : parentId, explicit), observed);
        assertEquals(explicit, nested.getParentTask());
    }

    public void testRewriteScopeRestoresOuterParentAfterInnerCallbackThrows() {
        final ThreadContext context = client().threadPool().getThreadContext();
        final TaskId outerId = new TaskId("local", 1);
        final TaskId innerId = new TaskId("local", 2);
        final QueryRewriteContext outer = getIndicesService().getRewriteContext(System::currentTimeMillis, outerId);
        final QueryRewriteContext inner = getIndicesService().getRewriteContext(System::currentTimeMillis, innerId);
        final IllegalStateException failure = new IllegalStateException("inner callback failed before notifying its listener");
        inner.registerAsyncAction((client, listener) -> {
            assertEquals(innerId, ParentTaskQueryRewriteContext.getRewriteParentTaskId(context));
            throw failure;
        });
        outer.registerAsyncAction((client, listener) -> {
            assertEquals(outerId, ParentTaskQueryRewriteContext.getRewriteParentTaskId(context));
            assertSame(failure, expectThrows(IllegalStateException.class, () -> inner.executeAsyncActions(listener)));
            assertEquals(outerId, ParentTaskQueryRewriteContext.getRewriteParentTaskId(context));
            listener.onResponse(null);
        });
        final AtomicBoolean completed = new AtomicBoolean();
        outer.executeAsyncActions(ActionListener.wrap(result -> completed.set(true), e -> { throw new AssertionError(e); }));
        assertTrue(completed.get());
        assertNull(ParentTaskQueryRewriteContext.getRewriteParentTaskId(context));
    }

    public NodeEnvironment getNodeEnvironment() {
        return getInstanceFromNode(NodeEnvironment.class);
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return Stream.concat(
            super.getPlugins().stream(),
            Stream.of(TestPlugin.class, FooEnginePlugin.class, BarEnginePlugin.class, DeletionBlockingPlugin.class)
        ).collect(Collectors.toList());
    }

    public static class FooEnginePlugin extends Plugin implements EnginePlugin {

        static class FooEngineFactory implements EngineFactory {

            @Override
            public Engine newReadWriteEngine(final EngineConfig config) {
                return new InternalEngine(config);
            }

        }

        private static final Setting<Boolean> FOO_INDEX_SETTING = Setting.boolSetting(
            "index.foo_index",
            false,
            Setting.Property.IndexScope
        );

        @Override
        public List<Setting<?>> getSettings() {
            return Collections.singletonList(FOO_INDEX_SETTING);
        }

        @Override
        public Optional<EngineFactory> getEngineFactory(final IndexSettings indexSettings) {
            if (FOO_INDEX_SETTING.get(indexSettings.getSettings())) {
                return Optional.of(new FooEngineFactory());
            } else {
                return Optional.empty();
            }
        }

    }

    public static class BarEnginePlugin extends Plugin implements EnginePlugin {

        static class BarEngineFactory implements EngineFactory {

            @Override
            public Engine newReadWriteEngine(final EngineConfig config) {
                return new InternalEngine(config);
            }

        }

        private static final Setting<Boolean> BAR_INDEX_SETTING = Setting.boolSetting(
            "index.bar_index",
            false,
            Setting.Property.IndexScope
        );

        @Override
        public List<Setting<?>> getSettings() {
            return Collections.singletonList(BAR_INDEX_SETTING);
        }

        @Override
        public Optional<EngineFactory> getEngineFactory(final IndexSettings indexSettings) {
            if (BAR_INDEX_SETTING.get(indexSettings.getSettings())) {
                return Optional.of(new BarEngineFactory());
            } else {
                return Optional.empty();
            }
        }

    }

    /**
     * Makes shard directory deletion fail with an {@link IOException} for a while, the way a file that is still open in
     * another process does on some platforms. {@link NodeEnvironment#deleteShardDirectoryUnderLock} acquires the Lucene
     * {@code write.lock} of the shard before removing its files; holding that lock from here makes the deletion fail
     * until the configured release time elapses, and the listener is invoked before every deletion attempt.
     */
    public static class DeletionBlockingPlugin extends Plugin implements IndexStorePlugin {
        static volatile ShardId blockedShard;
        static volatile long releaseAtNanos;
        private static final AtomicInteger attempts = new AtomicInteger();
        private static volatile Lock heldLock;
        private static volatile Directory heldDirectory;

        static void block(ShardId shardId, TimeValue releaseAfter) {
            attempts.set(0);
            releaseAtNanos = System.nanoTime() + releaseAfter.nanos();
            blockedShard = shardId;
        }

        static int attempts() {
            return attempts.get();
        }

        static synchronized void release() throws IOException {
            blockedShard = null;
            IOUtils.close(heldLock, heldDirectory);
            heldLock = null;
            heldDirectory = null;
        }

        @Override
        public Map<String, DirectoryFactory> getDirectoryFactories() {
            return Collections.emptyMap();
        }

        @Override
        public Optional<IndexStoreListener> getIndexStoreListener() {
            return Optional.of(new IndexStoreListener() {
                @Override
                public void beforeShardPathDeleted(ShardId shardId, IndexSettings indexSettings, NodeEnvironment env) {
                    if (shardId.equals(blockedShard) == false) {
                        return;
                    }
                    attempts.incrementAndGet();
                    synchronized (DeletionBlockingPlugin.class) {
                        try {
                            if (System.nanoTime() >= releaseAtNanos) {
                                release();
                            } else if (heldLock == null) {
                                final Path indexDir = env.availableShardPaths(shardId)[0].resolve("index");
                                if (Files.isDirectory(indexDir)) {
                                    heldDirectory = FSDirectory.open(indexDir);
                                    heldLock = heldDirectory.obtainLock(IndexWriter.WRITE_LOCK_NAME);
                                }
                            }
                        } catch (IOException e) {
                            throw new UncheckedIOException(e);
                        }
                    }
                }
            });
        }
    }

    public static class TestPlugin extends Plugin implements MapperPlugin {

        public TestPlugin() {}

        @Override
        public Map<String, Mapper.TypeParser> getMappers() {
            return Collections.singletonMap("fake-mapper", KeywordFieldMapper.PARSER);
        }

        @Override
        public void onIndexModule(IndexModule indexModule) {
            super.onIndexModule(indexModule);
            indexModule.addSimilarity("fake-similarity", (settings, indexCreatedVersion, scriptService) -> new BM25Similarity());
        }
    }

    @Override
    protected boolean resetNodeAfterTest() {
        return true;
    }

    public void testCanDeleteShardContent() {
        IndicesService indicesService = getIndicesService();
        IndexMetadata meta = IndexMetadata.builder("test")
            .settings(settings(Version.CURRENT))
            .numberOfShards(1)
            .numberOfReplicas(1)
            .build();
        IndexSettings indexSettings = IndexSettingsModule.newIndexSettings("test", meta.getSettings());
        ShardId shardId = new ShardId(meta.getIndex(), 0);
        assertEquals(
            "no shard location",
            indicesService.canDeleteShardContent(shardId, indexSettings),
            ShardDeletionCheckResult.NO_FOLDER_FOUND
        );
        IndexService test = createIndex("test");
        shardId = new ShardId(test.index(), 0);
        assertTrue(test.hasShard(0));
        assertEquals(
            "shard is allocated",
            indicesService.canDeleteShardContent(shardId, test.getIndexSettings()),
            ShardDeletionCheckResult.STILL_ALLOCATED
        );
        test.removeShard(0, "boom");
        assertEquals(
            "shard is removed",
            indicesService.canDeleteShardContent(shardId, test.getIndexSettings()),
            ShardDeletionCheckResult.FOLDER_FOUND_CAN_DELETE
        );
        ShardId notAllocated = new ShardId(test.index(), 100);
        assertEquals(
            "shard that was never on this node should NOT be deletable",
            indicesService.canDeleteShardContent(notAllocated, test.getIndexSettings()),
            ShardDeletionCheckResult.NO_FOLDER_FOUND
        );
    }

    public void testDeleteIndexStore() throws Exception {
        IndicesService indicesService = getIndicesService();
        IndexService test = createIndex("test");
        ClusterService clusterService = getInstanceFromNode(ClusterService.class);
        IndexMetadata firstMetadata = clusterService.state().metadata().index("test");
        assertTrue(test.hasShard(0));
        ShardPath firstPath = ShardPath.loadShardPath(
            logger,
            getNodeEnvironment(),
            new ShardId(test.index(), 0),
            test.getIndexSettings().customDataPath()
        );

        expectThrows(IllegalStateException.class, () -> indicesService.deleteIndexStore("boom", firstMetadata));
        assertTrue(firstPath.exists());

        GatewayMetaState gwMetaState = getInstanceFromNode(GatewayMetaState.class);
        Metadata meta = gwMetaState.getMetadata();
        assertNotNull(meta);
        assertNotNull(meta.index("test"));
        assertAcked(client().admin().indices().prepareDelete("test"));

        assertFalse(firstPath.exists());

        meta = gwMetaState.getMetadata();
        assertNotNull(meta);
        assertNull(meta.index("test"));

        test = createIndex("test");
        client().prepareIndex("test").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();
        client().admin().indices().prepareFlush("test").get();
        assertHitCount(client().prepareSearch("test").get(), 1);
        IndexMetadata secondMetadata = clusterService.state().metadata().index("test");
        assertAcked(client().admin().indices().prepareClose("test").setWaitForActiveShards(1));
        ShardPath secondPath = ShardPath.loadShardPath(
            logger,
            getNodeEnvironment(),
            new ShardId(test.index(), 0),
            test.getIndexSettings().customDataPath()
        );
        assertTrue(secondPath.exists());

        expectThrows(IllegalStateException.class, () -> indicesService.deleteIndexStore("boom", secondMetadata));
        assertTrue(secondPath.exists());

        assertAcked(client().admin().indices().prepareOpen("test"));
        ensureGreen("test");
    }

    public void testPendingTasks() throws Exception {
        final IndexService indexService = createIndex("test");
        final Index index = indexService.index();
        final IndexSettings indexSettings = indexService.getIndexSettings();

        final IndexShard indexShard = indexService.getShardOrNull(0);
        assertNotNull(indexShard);
        assertTrue(indexShard.routingEntry().started());

        final ShardPath shardPath = indexShard.shardPath();
        assertEquals(
            ShardPath.loadShardPath(logger, getNodeEnvironment(), indexShard.shardId(), indexSettings.customDataPath()),
            shardPath
        );

        final IndicesService indicesService = getIndicesService();
        expectThrows(
            ShardLockObtainFailedException.class,
            () -> indicesService.processPendingDeletes(index, indexSettings, TimeValue.timeValueMillis(0))
        );
        assertTrue(shardPath.exists());

        int numPending = 1;
        if (randomBoolean()) {
            indicesService.addPendingDelete(indexShard.shardId(), indexSettings);
        } else {
            if (randomBoolean()) {
                numPending++;
                indicesService.addPendingDelete(indexShard.shardId(), indexSettings);
            }
            indicesService.addPendingDelete(index, indexSettings);
        }

        assertAcked(client().admin().indices().prepareClose("test"));
        assertTrue(shardPath.exists());
        ensureGreen("test");

        assertEquals(indicesService.numPendingDeletes(index), numPending);
        assertTrue(indicesService.hasUncompletedPendingDeletes());

        expectThrows(
            ShardLockObtainFailedException.class,
            () -> indicesService.processPendingDeletes(index, indexSettings, TimeValue.timeValueMillis(0))
        );

        assertEquals(indicesService.numPendingDeletes(index), numPending);
        assertTrue(indicesService.hasUncompletedPendingDeletes());

        final boolean hasBogus = randomBoolean();
        if (hasBogus) {
            indicesService.addPendingDelete(new ShardId(index, 0), indexSettings);
            indicesService.addPendingDelete(new ShardId(index, 1), indexSettings);
            indicesService.addPendingDelete(new ShardId("bogus", "_na_", 1), indexSettings);
            assertEquals(indicesService.numPendingDeletes(index), numPending + 2);
            assertTrue(indicesService.hasUncompletedPendingDeletes());
        }

        assertAcked(client().admin().indices().prepareDelete("test"));
        assertBusy(() -> {
            try {
                indicesService.processPendingDeletes(index, indexSettings, TimeValue.timeValueMillis(0));
                assertEquals(indicesService.numPendingDeletes(index), 0);
            } catch (final Exception e) {
                fail(e.getMessage());
            }
        });
        assertBusy(() -> {
            assertThat(indicesService.hasUncompletedPendingDeletes(), equalTo(hasBogus)); // "bogus" index has not been removed
            assertFalse(shardPath.exists());
        });
    }

    /**
     * A deleted index whose shard directories are still on disk, with one shard lock held (as a recovery that is still
     * writing files would). The shards whose lock is free must be removed immediately; the locked one is deferred to the
     * pending deletes and removed once the lock is released.
     */
    public void testDeleteIndexStoreRemovesUnlockedShardsWhenAShardIsLocked() throws Exception {
        final Index index = new Index("orphan", UUIDs.randomBase64UUID());
        final IndicesService indicesService = getIndicesService();
        final NodeEnvironment nodeEnv = getNodeEnvironment();
        final Settings idxSettings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put(IndexMetadata.SETTING_INDEX_UUID, index.getUUID())
            .build();
        final IndexMetadata indexMetadata = new IndexMetadata.Builder(index.getName()).settings(idxSettings)
            .numberOfShards(3)
            .numberOfReplicas(0)
            .build();
        final IndexSettings indexSettings = new IndexSettings(indexMetadata, Settings.EMPTY);

        // fabricate on-disk shard copies 0, 1 and 2 of an index that is no longer part of the cluster
        final ShardId[] shardIds = new ShardId[3];
        for (int i = 0; i < shardIds.length; i++) {
            shardIds[i] = new ShardId(index, i);
            for (Path shardPath : nodeEnv.availableShardPaths(shardIds[i])) {
                Files.createDirectories(shardPath.resolve("index"));
                Files.write(shardPath.resolve("index").resolve("_0.cfs"), new byte[] { 1, 2, 3 });
            }
        }
        for (ShardId shardId : shardIds) {
            assertTrue(FileSystemUtils.exists(nodeEnv.availableShardPaths(shardId)));
        }

        // shard 1 is "in use" - its lock is held, as it would be by an in-flight recovery
        try (ShardLock held = nodeEnv.shardLock(shardIds[1], "test: simulated in-flight recovery", 0)) {
            indicesService.deleteIndexStore("test", indexMetadata);

            assertFalse("unlocked shard 0 should be deleted immediately", FileSystemUtils.exists(nodeEnv.availableShardPaths(shardIds[0])));
            assertFalse("unlocked shard 2 should be deleted immediately", FileSystemUtils.exists(nodeEnv.availableShardPaths(shardIds[2])));
            assertTrue("locked shard 1 must not be touched", FileSystemUtils.exists(nodeEnv.availableShardPaths(shardIds[1])));
            assertEquals(1, indicesService.numPendingDeletes(index));

            // while the lock is still held the pending delete cannot complete
            expectThrows(
                ShardLockObtainFailedException.class,
                () -> indicesService.processPendingDeletes(index, indexSettings, TimeValue.timeValueMillis(0))
            );
            assertTrue(FileSystemUtils.exists(nodeEnv.availableShardPaths(shardIds[1])));
            assertEquals(1, indicesService.numPendingDeletes(index));
        }

        // lock released: the retried pending delete removes the remaining shard and the index directory
        indicesService.processPendingDeletes(index, indexSettings, TimeValue.timeValueMillis(0));
        assertEquals(0, indicesService.numPendingDeletes(index));
        assertFalse(FileSystemUtils.exists(nodeEnv.availableShardPaths(shardIds[1])));
        assertFalse("index directory should be gone", FileSystemUtils.exists(nodeEnv.indexPaths(index)));
    }

    /**
     * The pending deletion of an index must keep retrying a deletion that fails with an I/O error (a file still held open
     * elsewhere, for instance) for the full deletion-retry window, even though the wait for the shard locks themselves
     * is short.
     */
    public void testPendingDeleteRetriesTransientDeletionFailureBeyondLockTimeout() throws Exception {
        final Index index = new Index("flaky", UUIDs.randomBase64UUID());
        final IndicesService indicesService = getIndicesService();
        final NodeEnvironment nodeEnv = getNodeEnvironment();
        final IndexMetadata indexMetadata = new IndexMetadata.Builder(index.getName()).settings(
            Settings.builder()
                .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                .put(IndexMetadata.SETTING_INDEX_UUID, index.getUUID())
                .build()
        ).numberOfShards(1).numberOfReplicas(0).build();
        final IndexSettings indexSettings = new IndexSettings(indexMetadata, Settings.EMPTY);
        final ShardId shardId = new ShardId(index, 0);
        for (Path shardPath : nodeEnv.availableShardPaths(shardId)) {
            Files.createDirectories(shardPath.resolve("index"));
            Files.write(shardPath.resolve("index").resolve("_0.cfs"), new byte[] { 1, 2, 3 });
        }
        indicesService.addPendingDelete(shardId, indexSettings);

        // the shard deletion keeps failing for longer than the lock wait; the shard locks are free the whole time
        final TimeValue lockTimeout = TimeValue.timeValueMillis(100);
        final TimeValue failFor = TimeValue.timeValueMillis(1500);
        DeletionBlockingPlugin.block(shardId, failFor);
        try {
            // bounding the deletion retries by the lock timeout, as the previous caller did, gives up too early and
            // silently drops the pending delete
            indicesService.processPendingDeletes(index, indexSettings, lockTimeout, lockTimeout);
            assertTrue("deletion should have been attempted", DeletionBlockingPlugin.attempts() > 0);
            assertTrue(
                "shard directory should survive the short retry window",
                FileSystemUtils.exists(nodeEnv.availableShardPaths(shardId))
            );
            assertEquals(0, indicesService.numPendingDeletes(index));

            // with a separate, longer deletion-retry window the transient failure is outlived and the data removed
            indicesService.addPendingDelete(shardId, indexSettings);
            final int attemptsBefore = DeletionBlockingPlugin.attempts();
            indicesService.processPendingDeletes(index, indexSettings, lockTimeout, TimeValue.timeValueSeconds(30));
            assertTrue("deletion should have been retried", DeletionBlockingPlugin.attempts() > attemptsBefore + 1);
            assertFalse("shard directory should be gone", FileSystemUtils.exists(nodeEnv.availableShardPaths(shardId)));
            assertEquals(0, indicesService.numPendingDeletes(index));
        } finally {
            DeletionBlockingPlugin.release();
        }
        indicesService.addPendingDelete(index, indexSettings);
        indicesService.processPendingDeletes(index, indexSettings, lockTimeout, lockTimeout);
        assertFalse("index directory should be gone", FileSystemUtils.exists(nodeEnv.indexPaths(index)));
    }

    public void testVerifyIfIndexContentDeleted() throws Exception {
        final Index index = new Index("test", UUIDs.randomBase64UUID());
        final IndicesService indicesService = getIndicesService();
        final NodeEnvironment nodeEnv = getNodeEnvironment();
        final MetaStateService metaStateService = getInstanceFromNode(MetaStateService.class);

        final ClusterService clusterService = getInstanceFromNode(ClusterService.class);
        final Settings idxSettings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put(IndexMetadata.SETTING_INDEX_UUID, index.getUUID())
            .build();
        final IndexMetadata indexMetadata = new IndexMetadata.Builder(index.getName()).settings(idxSettings)
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        metaStateService.writeIndex("test index being created", indexMetadata);
        final Metadata metadata = Metadata.builder(clusterService.state().metadata()).put(indexMetadata, true).build();
        final ClusterState csWithIndex = new ClusterState.Builder(clusterService.state()).metadata(metadata).build();
        try {
            indicesService.verifyIndexIsDeleted(index, csWithIndex);
            fail("Should not be able to delete index contents when the index is part of the cluster state.");
        } catch (IllegalStateException e) {
            assertThat(e.getMessage(), containsString("Cannot delete index"));
        }

        final ClusterState withoutIndex = new ClusterState.Builder(csWithIndex).metadata(
            Metadata.builder(csWithIndex.metadata()).remove(index.getName())
        ).build();
        indicesService.verifyIndexIsDeleted(index, withoutIndex);
        assertFalse("index files should be deleted", FileSystemUtils.exists(nodeEnv.indexPaths(index)));
    }

    public void testDanglingIndicesWithAliasConflict() throws Exception {
        final String indexName = "test-idx1";
        final String alias = "test-alias";
        final ClusterService clusterService = getInstanceFromNode(ClusterService.class);
        createIndex(indexName);

        // create the alias for the index
        client().admin().indices().prepareAliases().addAlias(indexName, alias).get();
        final ClusterState originalState = clusterService.state();

        // try to import a dangling index with the same name as the alias, it should fail
        final LocalAllocateDangledIndices dangling = getInstanceFromNode(LocalAllocateDangledIndices.class);
        final Settings idxSettings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put(IndexMetadata.SETTING_INDEX_UUID, UUIDs.randomBase64UUID())
            .build();
        final IndexMetadata indexMetadata = new IndexMetadata.Builder(alias).settings(idxSettings)
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        CountDownLatch latch = new CountDownLatch(1);
        dangling.allocateDangled(Arrays.asList(indexMetadata), ActionListener.wrap(latch::countDown));
        latch.await();
        assertThat(clusterService.state(), equalTo(originalState));

        // remove the alias
        client().admin().indices().prepareAliases().removeAlias(indexName, alias).get();

        // now try importing a dangling index with the same name as the alias, it should succeed.
        latch = new CountDownLatch(1);
        dangling.allocateDangled(Arrays.asList(indexMetadata), ActionListener.wrap(latch::countDown));
        latch.await();
        assertThat(clusterService.state(), not(originalState));
        assertNotNull(clusterService.state().getMetadata().index(alias));
    }

    public void testDanglingIndicesWithLaterVersion() throws Exception {
        final String indexNameLater = "test-idxnewer";
        final ClusterService clusterService = getInstanceFromNode(ClusterService.class);
        final ClusterState originalState = clusterService.state();

        // import an index with minor version incremented by one over cluster cluster-manager version, it should be ignored
        final LocalAllocateDangledIndices dangling = getInstanceFromNode(LocalAllocateDangledIndices.class);
        final Settings idxSettingsLater = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.fromId(Version.CURRENT.id + 10000))
            .put(IndexMetadata.SETTING_INDEX_UUID, UUIDs.randomBase64UUID())
            .build();
        final IndexMetadata indexMetadataLater = new IndexMetadata.Builder(indexNameLater).settings(idxSettingsLater)
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        CountDownLatch latch = new CountDownLatch(1);
        dangling.allocateDangled(Arrays.asList(indexMetadataLater), ActionListener.wrap(latch::countDown));
        latch.await();
        assertThat(clusterService.state(), equalTo(originalState));
    }

    /**
     * This test checks an edge case where, if a node had an index (lets call it A with UUID 1), then
     * deleted it (so a tombstone entry for A will exist in the cluster state), then created
     * a new index A with UUID 2, then shutdown, when the node comes back online, it will look at the
     * tombstones for deletions, and it should proceed with trying to delete A with UUID 1 and not
     * throw any errors that the index still exists in the cluster state.  This is a case of ensuring
     * that tombstones that have the same name as current valid indices don't cause confusion by
     * trying to delete an index that exists.
     * See https://github.com/elastic/elasticsearch/issues/18054
     */
    public void testIndexAndTombstoneWithSameNameOnStartup() throws Exception {
        final String indexName = "test";
        final Index index = new Index(indexName, UUIDs.randomBase64UUID());
        final IndicesService indicesService = getIndicesService();
        final Settings idxSettings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put(IndexMetadata.SETTING_INDEX_UUID, index.getUUID())
            .build();
        final IndexMetadata indexMetadata = new IndexMetadata.Builder(index.getName()).settings(idxSettings)
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        final Index tombstonedIndex = new Index(indexName, UUIDs.randomBase64UUID());
        final IndexGraveyard graveyard = IndexGraveyard.builder().addTombstone(tombstonedIndex).build();
        final Metadata metadata = Metadata.builder().put(indexMetadata, true).indexGraveyard(graveyard).build();
        final ClusterState clusterState = new ClusterState.Builder(new ClusterName("testCluster")).metadata(metadata).build();
        // if all goes well, this won't throw an exception, otherwise, it will throw an IllegalStateException
        indicesService.verifyIndexIsDeleted(tombstonedIndex, clusterState);
    }

    /**
     * Tests that the {@link MapperService} created by {@link IndicesService#createIndexMapperService(IndexMetadata)} contains
     * custom types and similarities registered by plugins
     */
    public void testStandAloneMapperServiceWithPlugins() throws IOException {
        final String indexName = "test";
        final Index index = new Index(indexName, UUIDs.randomBase64UUID());
        final IndicesService indicesService = getIndicesService();
        final Settings idxSettings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put(IndexMetadata.SETTING_INDEX_UUID, index.getUUID())
            .put(IndexModule.SIMILARITY_SETTINGS_PREFIX + ".test.type", "fake-similarity")
            .build();
        final IndexMetadata indexMetadata = new IndexMetadata.Builder(index.getName()).settings(idxSettings)
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        MapperService mapperService = indicesService.createIndexMapperService(indexMetadata);
        assertNotNull(mapperService.documentMapperParser().parserContext().typeParser("fake-mapper"));
        Similarity sim = mapperService.documentMapperParser().parserContext().getSimilarity("test").get();
        assertThat(sim, instanceOf(NonNegativeScoresSimilarity.class));
        sim = ((NonNegativeScoresSimilarity) sim).getDelegate();
        assertThat(sim, instanceOf(BM25Similarity.class));
    }

    public void testStatsByShardDoesNotDieFromExpectedExceptions() {
        final int shardCount = randomIntBetween(2, 5);
        final int failedShardId = randomIntBetween(0, shardCount - 1);

        final Index index = new Index("test-index", "abc123");
        // the shard that is going to fail
        final ShardId shardId = new ShardId(index, failedShardId);

        final List<IndexShard> shards = new ArrayList<>(shardCount);
        final List<IndexShardStats> shardStats = new ArrayList<>(shardCount - 1);

        final IndexShardState state = randomFrom(IndexShardState.values());
        final String message = "TEST - expected";

        final RuntimeException expectedException = randomFrom(
            new IllegalIndexShardStateException(shardId, state, message),
            new AlreadyClosedException(message)
        );

        // this allows us to control the indices that exist
        final IndicesService mockIndicesService = mock(IndicesService.class);
        final IndexService indexService = mock(IndexService.class);

        // generate fake shards and their responses
        for (int i = 0; i < shardCount; ++i) {
            final IndexShard shard = mock(IndexShard.class);

            shards.add(shard);

            if (failedShardId != i) {
                final IndexShardStats successfulShardStats = mock(IndexShardStats.class);

                shardStats.add(successfulShardStats);

                when(mockIndicesService.indexShardStats(mockIndicesService, shard, CommonStatsFlags.ALL)).thenReturn(successfulShardStats);
            } else {
                when(mockIndicesService.indexShardStats(mockIndicesService, shard, CommonStatsFlags.ALL)).thenThrow(expectedException);
            }
        }

        when(mockIndicesService.iterator()).thenReturn(Collections.singleton(indexService).iterator());
        when(indexService.iterator()).thenReturn(shards.iterator());
        when(indexService.index()).thenReturn(index);

        // real one, which has a logger defined
        final IndicesService indicesService = getIndicesService();

        final Map<Index, List<IndexShardStats>> indexStats = indicesService.statsByShard(mockIndicesService, CommonStatsFlags.ALL);

        assertThat(indexStats.isEmpty(), equalTo(false));
        assertThat("index not defined", indexStats.containsKey(index), equalTo(true));
        assertThat("unexpected shard stats", indexStats.get(index), equalTo(shardStats));
    }

    public void testIsMetadataField() {
        IndicesService indicesService = getIndicesService();
        assertFalse(indicesService.isMetadataField(randomAlphaOfLengthBetween(10, 15)));
        for (String builtIn : IndicesModule.getBuiltInMetadataFields()) {
            assertTrue(indicesService.isMetadataField(builtIn));
        }
    }

    public void testGetEngineFactory() throws IOException {
        final IndicesService indicesService = getIndicesService();

        final Boolean[] values = new Boolean[] { true, false, null };
        for (final Boolean value : values) {
            final String indexName = "foo-" + value;
            final Index index = new Index(indexName, UUIDs.randomBase64UUID());
            final Settings.Builder builder = Settings.builder()
                .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                .put(IndexMetadata.SETTING_INDEX_UUID, index.getUUID());
            if (value != null) {
                builder.put(FooEnginePlugin.FOO_INDEX_SETTING.getKey(), value);
            }

            final IndexMetadata indexMetadata = new IndexMetadata.Builder(index.getName()).settings(builder.build())
                .numberOfShards(1)
                .numberOfReplicas(0)
                .build();
            final IndexService indexService = indicesService.createIndex(indexMetadata, Collections.emptyList(), false);
            if (value != null && value) {
                assertThat(indexService.getIndexerFactory(), instanceOf(EngineBackedIndexerFactory.class));
                assertThat(
                    ((EngineBackedIndexerFactory) indexService.getIndexerFactory()).getEngineFactory(),
                    instanceOf(FooEnginePlugin.FooEngineFactory.class)
                );
            } else {
                assertThat(indexService.getIndexerFactory(), instanceOf(EngineBackedIndexerFactory.class));
                assertThat(
                    ((EngineBackedIndexerFactory) indexService.getIndexerFactory()).getEngineFactory(),
                    instanceOf(InternalEngineFactory.class)
                );
            }
        }
    }

    public void testConflictingEngineFactories() {
        final String indexName = "foobar";
        final Index index = new Index(indexName, UUIDs.randomBase64UUID());
        final Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put(IndexMetadata.SETTING_INDEX_UUID, index.getUUID())
            .put(FooEnginePlugin.FOO_INDEX_SETTING.getKey(), true)
            .put(BarEnginePlugin.BAR_INDEX_SETTING.getKey(), true)
            .build();
        final IndexMetadata indexMetadata = new IndexMetadata.Builder(index.getName()).settings(settings)
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();

        final IndicesService indicesService = getIndicesService();
        final IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> indicesService.createIndex(indexMetadata, Collections.emptyList(), false)
        );
        final String pattern =
            ".*multiple engine factories provided for \\[foobar/.*\\]: \\[.*FooEngineFactory\\],\\[.*BarEngineFactory\\].*";
        assertThat(e, hasToString(new RegexMatcher(pattern)));
    }

    public void testClusterRemoteTranslogBufferIntervalDefault() {
        IndicesService indicesService = getIndicesService();
        assertEquals(
            IndexSettings.DEFAULT_REMOTE_TRANSLOG_BUFFER_INTERVAL,
            indicesService.getRemoteStoreSettings().getClusterRemoteTranslogBufferInterval()
        );
    }

    public void testDirectoryReaderWithoutDelegatingCacheHelperNotCacheable() throws IOException {
        IndicesService indicesService = getIndicesService();
        final IndexService indexService = createIndex("test");
        ShardSearchRequest request = mock(ShardSearchRequest.class);
        when(request.requestCache()).thenReturn(true);

        TestSearchContext context = getTestContext(indexService, 0);
        IndexReader.CacheHelper notDelegatingCacheHelper = mock(IndexReader.CacheHelper.class);
        DelegatingCacheHelper delegatingCacheHelper = mock(DelegatingCacheHelper.class);
        for (boolean useDelegatingCacheHelper : new boolean[] { true, false }) {
            IndexReader.CacheHelper cacheHelper = useDelegatingCacheHelper ? delegatingCacheHelper : notDelegatingCacheHelper;
            setupMocksForCanCache(context, cacheHelper);
            assertEquals(useDelegatingCacheHelper, indicesService.canCache(request, context));
        }
    }

    public void testCanCacheSizeNonzero() {
        // Requests should only be cached if their size is <= INDICES_REQUEST_CACHE_MAX_SIZE_TO_CACHE_SETTING.
        final IndexService indexService = createIndex("test");
        ShardSearchRequest request = mock(ShardSearchRequest.class);
        when(request.requestCache()).thenReturn(null);

        TestSearchContext sizeZeroContext = getTestContext(indexService, 0);
        TestSearchContext sizeNonzeroContext = getTestContext(indexService, 10);

        // Test for an IndicesService with the default setting value of 0
        IndicesService indicesService = getIndicesService();
        DelegatingCacheHelper cacheHelper = mock(DelegatingCacheHelper.class);
        Map<TestSearchContext, Boolean> expectedResultMap = Map.of(sizeZeroContext, true, sizeNonzeroContext, false);

        for (Map.Entry<TestSearchContext, Boolean> entry : expectedResultMap.entrySet()) {
            TestSearchContext context = entry.getKey();
            setupMocksForCanCache(context, cacheHelper);
            assertEquals(entry.getValue(), indicesService.canCache(request, context));
        }
        // Simulate the cluster setting update by manually calling setCanCacheSizeNonzeroRequests
        int maxCacheableSize = 40;
        indicesService.setMaxSizeInRequestCache(maxCacheableSize);
        TestSearchContext sizeEqualsThresholdContext = getTestContext(indexService, maxCacheableSize);
        TestSearchContext sizeAboveThresholdContext = getTestContext(indexService, maxCacheableSize + 5);
        expectedResultMap = Map.of(sizeZeroContext, true, sizeEqualsThresholdContext, true, sizeAboveThresholdContext, false);

        for (Map.Entry<TestSearchContext, Boolean> entry : expectedResultMap.entrySet()) {
            TestSearchContext context = entry.getKey();
            setupMocksForCanCache(context, cacheHelper);
            assertEquals(entry.getValue(), indicesService.canCache(request, context));
        }
    }

    public void testRequestCacheDisabledDuringInFlightSearch() throws Exception {
        IndexService indexService = createIndex(
            "test",
            Settings.builder().put(IndicesRequestCache.INDEX_CACHE_REQUEST_ENABLED_SETTING.getKey(), true).build()
        );
        client().prepareIndex("test").setId("1").setSource("f", "v").setRefreshPolicy(IMMEDIATE).get();
        IndicesService indicesService = getIndicesService();
        SearchService searchService = getInstanceFromNode(SearchService.class);
        ShardSearchRequest request = new ShardSearchRequest(
            new OriginalIndices(new String[] { "test" }, IndicesOptions.strictExpandOpen()),
            new SearchRequest().source(new SearchSourceBuilder().size(0)).requestCache(true).allowPartialSearchResults(true),
            new ShardId(indexService.index(), 0),
            1,
            AliasFilter.EMPTY,
            1f,
            System.currentTimeMillis(),
            null,
            Strings.EMPTY_ARRAY
        );
        // Disable the cache while the search runs, i.e. after canCache() passed but before the entry is written
        QueryPhase queryPhase = new QueryPhase() {
            @Override
            public void execute(SearchContext searchContext) throws QueryPhaseExecutionException {
                super.execute(searchContext);
                indicesService.setRequestCacheEnabled(false);
            }
        };
        try (SearchContext context = searchService.createSearchContext(request, TimeValue.timeValueMinutes(1))) {
            context.size(0);
            queryPhase.preProcess(context);
            assertTrue(indicesService.canCache(request, context));
            // Hold the cleanup manager's lock so the async cleanup can't remove the entry for us;
            // the search itself has to drop it
            synchronized (indicesService.indicesRequestCache.cacheCleanupManager) {
                indicesService.loadIntoContext(request, context, queryPhase);
                assertEquals(0, indicesService.indicesRequestCache.count());
            }
        } finally {
            indicesService.setRequestCacheEnabled(true);
        }
    }

    public void testCanCacheRequestCacheDisabled() {
        final IndexService indexService = createIndex("test");
        IndicesService indicesService = getIndicesService();
        TestSearchContext context = getTestContext(indexService, 0);
        setupMocksForCanCache(context, mock(DelegatingCacheHelper.class));
        ShardSearchRequest request = mock(ShardSearchRequest.class);
        try {
            for (Boolean requestCacheParam : new Boolean[] { null, true }) {
                when(request.requestCache()).thenReturn(requestCacheParam);
                assertTrue(indicesService.canCache(request, context));
                // the node-wide switch overrides both the index setting and the request parameter
                indicesService.setRequestCacheEnabled(false);
                assertFalse(indicesService.canCache(request, context));
                indicesService.setRequestCacheEnabled(true);
            }
        } finally {
            indicesService.setRequestCacheEnabled(true);
        }
    }

    private void setupMocksForCanCache(TestSearchContext context, IndexReader.CacheHelper cacheHelper) {
        ContextIndexSearcher searcher = mock(ContextIndexSearcher.class);
        context.setSearcher(searcher);
        DirectoryReader reader = mock(DirectoryReader.class);
        when(searcher.getDirectoryReader()).thenReturn(reader);
        when(searcher.getIndexReader()).thenReturn(reader);
        when(reader.getReaderCacheHelper()).thenReturn(cacheHelper);
    }

    private TestSearchContext getTestContext(IndexService indexService, int size) {
        return new TestSearchContext(indexService.getBigArrays(), indexService) {
            @Override
            public SearchType searchType() {
                return SearchType.QUERY_THEN_FETCH;
            }

            @Override
            public int size() {
                return size;
            }
        };
    }

    public void testStatsMergesSearchStatsContributors() {
        IndicesService indicesService = getIndicesService();

        // Baseline: no contributors registered. The Search block reflects only the node's own
        // shard stats, which are zero on this single-node test fixture with no queries fired.
        SearchStats baseline = indicesService.stats(new CommonStatsFlags(Flag.Search)).getSearch();
        assertNotNull(baseline);
        long baselineQueryCount = baseline.getTotal().getQueryCount();
        long baselineQueryTime = baseline.getTotal().getQueryTimeInMillis();

        // Two contributors: one returning real numbers, one returning null. Both must be invoked.
        SearchStatsContributor populated = () -> new SearchStats(
            new SearchStats.Stats.Builder().queryCount(7).queryTimeInMillis(123).build(),
            0,
            null
        );
        SearchStatsContributor empty = () -> null;
        indicesService.setSearchStatsContributors(List.of(populated, empty));
        try {
            SearchStats merged = indicesService.stats(new CommonStatsFlags(Flag.Search)).getSearch();
            assertNotNull(merged);
            assertEquals(baselineQueryCount + 7, merged.getTotal().getQueryCount());
            assertEquals(baselineQueryTime + 123, merged.getTotal().getQueryTimeInMillis());

            // Non-Search flags must not invoke the contributors. Asking for Indexing only should
            // leave the search block null in the response — the populated contributor's numbers
            // would surface here if the case Search: branch wasn't gated by the flag.
            assertNull(indicesService.stats(new CommonStatsFlags(Flag.Indexing)).getSearch());
        } finally {
            indicesService.setSearchStatsContributors(Collections.emptyList());
        }
    }

    public void testAliasFilterTakesTheStrongestScoringModeOfItsAliases() {
        createIndex("scoring_mode_idx");
        client().admin()
            .indices()
            .prepareAliases()
            .addAliasAction(AliasActions.add().index("scoring_mode_idx").alias("post").filter(QueryBuilders.termQuery("f", "a")))
            .addAliasAction(
                AliasActions.add().index("scoring_mode_idx").alias("pre").filter(QueryBuilders.termQuery("f", "b")).scoringMode("no_stats")
            )
            .get();
        IndicesService indicesService = getIndicesService();
        ClusterState state = client().admin().cluster().prepareState().get().getState();

        assertSame(
            AliasFilter.ScoringMode.UNFILTERED_STATS,
            indicesService.buildAliasFilter(state, "scoring_mode_idx", Set.of("post")).getScoringMode()
        );
        assertSame(
            AliasFilter.ScoringMode.NO_STATS,
            indicesService.buildAliasFilter(state, "scoring_mode_idx", Set.of("post", "pre")).getScoringMode()
        );
    }

}
