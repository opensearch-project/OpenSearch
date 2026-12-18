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
 *    http://www.apache.org/licenses/LICENSE-2.0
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

package org.opensearch.repositories.blobstore;

import org.opensearch.Version;
import org.opensearch.action.admin.cluster.snapshots.create.CreateSnapshotResponse;
import org.opensearch.action.support.GroupedActionListener;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.RepositoryMetadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.Priority;
import org.opensearch.common.UUIDs;
import org.opensearch.common.blobstore.BlobContainer;
import org.opensearch.common.blobstore.BlobMetadata;
import org.opensearch.common.blobstore.BlobStore;
import org.opensearch.common.blobstore.DeleteResult;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.OpenSearchExecutors;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.unit.ByteSizeUnit;
import org.opensearch.core.compress.Compressor;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.env.Environment;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.remote.RemoteStoreEnums;
import org.opensearch.index.remote.RemoteStorePathStrategy;
import org.opensearch.index.store.RemoteSegmentStoreDirectoryFactory;
import org.opensearch.index.store.lockmanager.RemoteStoreLockManager;
import org.opensearch.index.store.lockmanager.RemoteStoreLockManagerFactory;
import org.opensearch.indices.recovery.RecoverySettings;
import org.opensearch.plugins.Plugin;
import org.opensearch.plugins.RepositoryPlugin;
import org.opensearch.repositories.IndexId;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.repositories.Repository;
import org.opensearch.repositories.RepositoryData;
import org.opensearch.repositories.RepositoryException;
import org.opensearch.repositories.RepositoryStats;
import org.opensearch.repositories.ShardGenerations;
import org.opensearch.repositories.fs.FsRepository;
import org.opensearch.snapshots.SnapshotId;
import org.opensearch.snapshots.SnapshotShardPaths;
import org.opensearch.snapshots.SnapshotShardPaths.ShardInfo;
import org.opensearch.snapshots.SnapshotState;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.client.Client;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import static org.opensearch.repositories.RepositoryDataTests.generateRandomRepoData;
import static org.opensearch.repositories.blobstore.BlobStoreRepository.calculateMaxWithinIntLimit;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests for the {@link BlobStoreRepository} and its subclasses.
 */
public class BlobStoreRepositoryTests extends BlobStoreRepositoryHelperTests {

    static final String REPO_TYPE = "fsLike";

    protected Collection<Class<? extends Plugin>> getPlugins() {
        return Arrays.asList(FsLikeRepoPlugin.class);
    }

    // the reason for this plug-in is to drop any assertSnapshotOrGenericThread as mostly all access in this test goes from test threads
    public static class FsLikeRepoPlugin extends Plugin implements RepositoryPlugin {

        @Override
        public Map<String, Repository.Factory> getRepositories(
            Environment env,
            NamedXContentRegistry namedXContentRegistry,
            ClusterService clusterService,
            RecoverySettings recoverySettings
        ) {
            return Collections.singletonMap(
                REPO_TYPE,
                (metadata) -> new FsRepository(metadata, env, namedXContentRegistry, clusterService, recoverySettings) {
                    @Override
                    protected void assertSnapshotOrGenericThread() {
                        // eliminate thread name check as we access blobStore on test/main threads
                    }
                }
            );
        }
    }

    public void testSnapshotRestoreWorkerCanReadSnapshotInfo() throws Exception {
        String repositoryName = "restore-repo";
        Settings.Builder settings = Settings.builder().put("location", OpenSearchIntegTestCase.randomRepoPath(node().settings()));
        OpenSearchIntegTestCase.putRepository(client().admin().cluster(), repositoryName, FsRepository.TYPE, settings);
        createIndex("index");
        ensureGreen("index");
        SnapshotId snapshotId = createSnapshot(repositoryName, "snapshot", List.of("index")).snapshotId();

        Repository repository = getInstanceFromNode(RepositoriesService.class).repository(repositoryName);
        ThreadPool threadPool = getInstanceFromNode(ThreadPool.class);
        SnapshotId restoredInfoId = threadPool.executor(ThreadPool.Names.SNAPSHOT_RESTORE)
            .submit(() -> repository.getSnapshotInfo(snapshotId).snapshotId())
            .get();
        assertEquals(snapshotId, restoredInfoId);
    }

    public void testRetrieveSnapshots() throws Exception {
        final Client client = client();
        final Path location = OpenSearchIntegTestCase.randomRepoPath(node().settings());
        final String repositoryName = "test-repo";

        logger.info("-->  creating repository");
        Settings.Builder settings = Settings.builder().put(node().settings()).put("location", location);
        OpenSearchIntegTestCase.putRepository(client.admin().cluster(), repositoryName, REPO_TYPE, settings);

        logger.info("--> creating an index and indexing documents");
        final String indexName = "test-idx";
        createIndex(indexName);
        ensureGreen();
        int numDocs = randomIntBetween(10, 20);
        for (int i = 0; i < numDocs; i++) {
            String id = Integer.toString(i);
            client().prepareIndex(indexName).setId(id).setSource("text", "sometext").get();
        }
        client().admin().indices().prepareFlush(indexName).get();

        logger.info("--> create first snapshot");
        CreateSnapshotResponse createSnapshotResponse = client.admin()
            .cluster()
            .prepareCreateSnapshot(repositoryName, "test-snap-1")
            .setWaitForCompletion(true)
            .setIndices(indexName)
            .get();
        final SnapshotId snapshotId1 = createSnapshotResponse.getSnapshotInfo().snapshotId();

        logger.info("--> create second snapshot");
        createSnapshotResponse = client.admin()
            .cluster()
            .prepareCreateSnapshot(repositoryName, "test-snap-2")
            .setWaitForCompletion(true)
            .setIndices(indexName)
            .get();
        final SnapshotId snapshotId2 = createSnapshotResponse.getSnapshotInfo().snapshotId();

        logger.info("--> make sure the node's repository can resolve the snapshots");
        final RepositoriesService repositoriesService = getInstanceFromNode(RepositoriesService.class);
        final BlobStoreRepository repository = (BlobStoreRepository) repositoriesService.repository(repositoryName);
        final List<SnapshotId> originalSnapshots = Arrays.asList(snapshotId1, snapshotId2);

        List<SnapshotId> snapshotIds = OpenSearchBlobStoreRepositoryIntegTestCase.getRepositoryData(repository)
            .getSnapshotIds()
            .stream()
            .sorted((s1, s2) -> s1.getName().compareTo(s2.getName()))
            .collect(Collectors.toList());
        assertThat(snapshotIds, equalTo(originalSnapshots));
    }

    public void testReadAndWriteSnapshotsThroughIndexFile() throws Exception {
        final BlobStoreRepository repository = setupRepo();
        final long pendingGeneration = repository.metadata.pendingGeneration();
        // write to and read from a index file with no entries
        assertThat(OpenSearchBlobStoreRepositoryIntegTestCase.getRepositoryData(repository).getSnapshotIds().size(), equalTo(0));
        final RepositoryData emptyData = RepositoryData.EMPTY;
        writeIndexGen(repository, emptyData, emptyData.getGenId());
        RepositoryData repoData = OpenSearchBlobStoreRepositoryIntegTestCase.getRepositoryData(repository);
        assertEquals(repoData, emptyData);
        assertEquals(repoData.getIndices().size(), 0);
        assertEquals(repoData.getSnapshotIds().size(), 0);
        assertEquals(pendingGeneration + 1L, repoData.getGenId());

        // write to and read from an index file with snapshots but no indices
        repoData = addRandomSnapshotsToRepoData(repoData, false);
        writeIndexGen(repository, repoData, repoData.getGenId());
        assertEquals(repoData, OpenSearchBlobStoreRepositoryIntegTestCase.getRepositoryData(repository));

        // write to and read from a index file with random repository data
        repoData = addRandomSnapshotsToRepoData(OpenSearchBlobStoreRepositoryIntegTestCase.getRepositoryData(repository), true);
        writeIndexGen(repository, repoData, repoData.getGenId());
        assertEquals(repoData, OpenSearchBlobStoreRepositoryIntegTestCase.getRepositoryData(repository));
    }

    public void testIndexGenerationalFiles() throws Exception {
        final BlobStoreRepository repository = setupRepo();
        assertEquals(OpenSearchBlobStoreRepositoryIntegTestCase.getRepositoryData(repository), RepositoryData.EMPTY);

        final long pendingGeneration = repository.metadata.pendingGeneration();

        // write to index generational file
        RepositoryData repositoryData = generateRandomRepoData();
        writeIndexGen(repository, repositoryData, RepositoryData.EMPTY_REPO_GEN);
        assertThat(OpenSearchBlobStoreRepositoryIntegTestCase.getRepositoryData(repository), equalTo(repositoryData));
        final long expectedGeneration = pendingGeneration + 1L;
        assertThat(repository.latestIndexBlobId(), equalTo(expectedGeneration));
        assertThat(repository.readSnapshotIndexLatestBlob(), equalTo(expectedGeneration));

        // adding more and writing to a new index generational file
        repositoryData = addRandomSnapshotsToRepoData(OpenSearchBlobStoreRepositoryIntegTestCase.getRepositoryData(repository), true);
        writeIndexGen(repository, repositoryData, repositoryData.getGenId());
        assertEquals(OpenSearchBlobStoreRepositoryIntegTestCase.getRepositoryData(repository), repositoryData);
        assertThat(repository.latestIndexBlobId(), equalTo(expectedGeneration + 1L));
        assertThat(repository.readSnapshotIndexLatestBlob(), equalTo(expectedGeneration + 1L));

        // removing a snapshot and writing to a new index generational file
        repositoryData = OpenSearchBlobStoreRepositoryIntegTestCase.getRepositoryData(repository)
            .removeSnapshots(Collections.singleton(repositoryData.getSnapshotIds().iterator().next()), ShardGenerations.EMPTY);
        writeIndexGen(repository, repositoryData, repositoryData.getGenId());
        assertEquals(OpenSearchBlobStoreRepositoryIntegTestCase.getRepositoryData(repository), repositoryData);
        assertThat(repository.latestIndexBlobId(), equalTo(expectedGeneration + 2L));
        assertThat(repository.readSnapshotIndexLatestBlob(), equalTo(expectedGeneration + 2L));
    }

    public void testRepositoryDataConcurrentModificationNotAllowed() {
        final BlobStoreRepository repository = setupRepo();

        // write to index generational file
        RepositoryData repositoryData = generateRandomRepoData();
        final long startingGeneration = repositoryData.getGenId();
        final PlainActionFuture<RepositoryData> future1 = PlainActionFuture.newFuture();
        repository.writeIndexGen(repositoryData, startingGeneration, Version.CURRENT, Function.identity(), Priority.NORMAL, future1);

        // write repo data again to index generational file, errors because we already wrote to the
        // N+1 generation from which this repository data instance was created
        expectThrows(
            RepositoryException.class,
            () -> writeIndexGen(repository, repositoryData.withGenId(startingGeneration + 1), repositoryData.getGenId())
        );
    }

    public void testBadChunksize() throws Exception {
        final Client client = client();
        final Path location = OpenSearchIntegTestCase.randomRepoPath(node().settings());
        final String repositoryName = "test-repo";
        Settings.Builder settings = Settings.builder()
            .put(node().settings())
            .put("location", location)
            .put("chunk_size", randomLongBetween(-10, 0), ByteSizeUnit.BYTES);
        expectThrows(
            RepositoryException.class,
            () -> OpenSearchIntegTestCase.putRepository(client.admin().cluster(), repositoryName, REPO_TYPE, settings)
        );
    }

    public void testPrefixModeVerification() throws Exception {
        final Client client = client();
        final Path location = OpenSearchIntegTestCase.randomRepoPath(node().settings());
        final String repositoryName = "test-repo";
        Settings.Builder settings = Settings.builder()
            .put(node().settings())
            .put("location", location)
            .put(BlobStoreRepository.PREFIX_MODE_VERIFICATION_SETTING.getKey(), true);
        OpenSearchIntegTestCase.putRepository(client.admin().cluster(), repositoryName, REPO_TYPE, settings);

        final RepositoriesService repositoriesService = getInstanceFromNode(RepositoriesService.class);
        final BlobStoreRepository repository = (BlobStoreRepository) repositoriesService.repository(repositoryName);
        assertTrue(repository.getPrefixModeVerification());
    }

    public void testFsRepositoryCompressDeprecatedIgnored() {
        final Path location = OpenSearchIntegTestCase.randomRepoPath(node().settings());
        final Settings settings = Settings.builder().put(node().settings()).put("location", location).build();
        final RepositoryMetadata metadata = new RepositoryMetadata("test-repo", REPO_TYPE, settings);

        Settings useCompressSettings = Settings.builder()
            .put(node().getEnvironment().settings())
            .put(FsRepository.REPOSITORIES_COMPRESS_SETTING.getKey(), true)
            .build();
        Environment useCompressEnvironment = new Environment(useCompressSettings, node().getEnvironment().configDir());

        new FsRepository(metadata, useCompressEnvironment, null, BlobStoreTestUtil.mockClusterService(), null);

        assertNoDeprecationWarnings();
    }

    private static void writeIndexGen(BlobStoreRepository repository, RepositoryData repositoryData, long generation) throws Exception {
        PlainActionFuture.<RepositoryData, Exception>get(
            f -> repository.writeIndexGen(repositoryData, generation, Version.CURRENT, Function.identity(), Priority.NORMAL, f)
        );
    }

    private BlobStoreRepository setupRepo() {
        final Client client = client();
        final Path location = OpenSearchIntegTestCase.randomRepoPath(node().settings());
        final String repositoryName = "test-repo";

        Settings.Builder settings = Settings.builder().put(node().settings()).put("location", location);
        OpenSearchIntegTestCase.putRepository(client.admin().cluster(), repositoryName, REPO_TYPE, settings);

        final RepositoriesService repositoriesService = getInstanceFromNode(RepositoriesService.class);
        final BlobStoreRepository repository = (BlobStoreRepository) repositoriesService.repository(repositoryName);
        assertThat("getBlobContainer has to be lazy initialized", repository.getBlobContainer(), nullValue());
        return repository;
    }

    private RepositoryData addRandomSnapshotsToRepoData(RepositoryData repoData, boolean inclIndices) {
        int numSnapshots = randomIntBetween(1, 20);
        for (int i = 0; i < numSnapshots; i++) {
            SnapshotId snapshotId = new SnapshotId(randomAlphaOfLength(8), UUIDs.randomBase64UUID());
            int numIndices = inclIndices ? randomIntBetween(0, 20) : 0;
            final ShardGenerations.Builder builder = ShardGenerations.builder();
            for (int j = 0; j < numIndices; j++) {
                builder.put(new IndexId(randomAlphaOfLength(8), UUIDs.randomBase64UUID()), 0, "1");
            }
            final ShardGenerations shardGenerations = builder.build();
            final Map<IndexId, String> indexLookup = shardGenerations.indices()
                .stream()
                .collect(Collectors.toMap(Function.identity(), ind -> randomAlphaOfLength(256)));
            repoData = repoData.addSnapshot(
                snapshotId,
                randomFrom(SnapshotState.SUCCESS, SnapshotState.PARTIAL, SnapshotState.FAILED),
                Version.CURRENT,
                shardGenerations,
                indexLookup,
                indexLookup.values().stream().collect(Collectors.toMap(Function.identity(), ignored -> UUIDs.randomBase64UUID(random())))
            );
        }
        return repoData;
    }

    private String getShardIdentifier(String indexUUID, String shardId) {
        return String.join("/", indexUUID, shardId);
    }

    /** Executor for slot-owning tasks in tests that never request a follow-up pass. */
    private static final Executor DIRECT = Runnable::run;

    public void testRemoteStoreShardCleanupTask() {
        AtomicBoolean executed1 = new AtomicBoolean(false);
        Runnable task1 = () -> executed1.set(true);
        String indexName = "test-idx";
        String testIndexUUID = "test-idx-uuid";
        ShardId shardId = new ShardId(new Index(indexName, testIndexUUID), 0);
        RemoteStoreShardCleanupTask.Kind segment = RemoteStoreShardCleanupTask.Kind.SEGMENT;
        try {
            // just adding random shards in ongoing cleanups.
            RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.add(getShardIdentifier(testIndexUUID, "1"));
            RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.add(getShardIdentifier(testIndexUUID, "2"));

            // Scenario 1: ongoing = false => executed
            RemoteStoreShardCleanupTask remoteStoreShardCleanupTask = new RemoteStoreShardCleanupTask(
                task1,
                testIndexUUID,
                shardId,
                segment,
                null
            );
            remoteStoreShardCleanupTask.run();
            assertTrue(executed1.get());

            // Scenario 2: ongoing = true => currentTask skipped.
            executed1.set(false);
            RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.add(getShardIdentifier(testIndexUUID, "0"));
            remoteStoreShardCleanupTask = new RemoteStoreShardCleanupTask(task1, testIndexUUID, shardId, segment, null);
            remoteStoreShardCleanupTask.run();
            assertFalse(executed1.get());
        } finally {
            RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.clear();
            RemoteStoreShardCleanupTask.pendingRemoteDirectoryCleanups.clear();
        }
    }

    public void testRemoteStoreShardCleanupTaskCoalescesPendingTasks() {
        String indexUUID = "coalesce-idx-uuid";
        ShardId shard0 = new ShardId(new Index("coalesce-idx", indexUUID), 0);
        ShardId shard1 = new ShardId(new Index("coalesce-idx", indexUUID), 1);
        RemoteStoreShardCleanupTask.Kind segment = RemoteStoreShardCleanupTask.Kind.SEGMENT;
        RemoteStoreShardCleanupTask.Kind translog = RemoteStoreShardCleanupTask.Kind.TRANSLOG;
        try {
            // First mark for a key succeeds; a second identical mark is refused while the task is queued or running.
            assertTrue(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard0, segment));
            assertFalse(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard0, segment));

            // Different kind or different shard are independent keys.
            assertTrue(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard0, translog));
            assertTrue(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard1, segment));
            assertTrue(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard1, translog));

            // The slot is held while the owning task runs and released only when it finishes. (The state is read
            // directly: calling tryMarkPending while the task runs would request a follow-up pass, which is covered by
            // testDeletionDuringRunningTaskSchedulesExactlyOneFollowUp.)
            String key0 = getShardIdentifier(indexUUID, "0");
            AtomicBoolean executed = new AtomicBoolean(false);
            new RemoteStoreShardCleanupTask(() -> {
                executed.set(true);
                assertEquals(
                    "slot must stay held while the task runs",
                    RemoteStoreShardCleanupTask.SlotState.RUNNING,
                    RemoteStoreShardCleanupTask.pendingRemoteDirectoryCleanups.get(key0)
                );
            }, indexUUID, shard0, segment, DIRECT).run();
            assertTrue(executed.get());
            assertTrue("slot is free once the task has finished", RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard0, segment));

            // clearPending lets a caller undo a mark it could not act on (e.g. the executor rejected the task).
            RemoteStoreShardCleanupTask.clearPending(indexUUID, shard0, segment);
            assertTrue(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard0, segment));
        } finally {
            RemoteStoreShardCleanupTask.pendingRemoteDirectoryCleanups.clear();
        }
    }

    /**
     * Only the task that reserved a slot may release it. A task queued while coalescing was off (or through the
     * three-argument constructor) owns no slot; if it finishes after an owner was queued behind it, the owner's slot
     * must survive, otherwise a duplicate of the owner could be queued.
     */
    public void testNonOwnerTaskDoesNotReleaseAnotherTasksSlot() {
        String indexUUID = "owner-idx-uuid";
        ShardId shard = new ShardId(new Index("owner-idx", indexUUID), 0);
        RemoteStoreShardCleanupTask.Kind segment = RemoteStoreShardCleanupTask.Kind.SEGMENT;
        try {
            // A is queued with coalescing disabled: no reservation. Coalescing is then enabled and B reserves.
            RemoteStoreShardCleanupTask a = new RemoteStoreShardCleanupTask(() -> {}, indexUUID, shard, segment, null);
            assertTrue(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, segment));
            RemoteStoreShardCleanupTask b = new RemoteStoreShardCleanupTask(() -> {}, indexUUID, shard, segment, DIRECT);

            // A runs to completion first: B's slot is untouched, so no duplicate of B can be queued.
            a.run();
            assertFalse("non-owner must not release the slot", RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, segment));

            // B completes and releases its own slot.
            b.run();
            assertTrue(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, segment));
        } finally {
            RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.clear();
            RemoteStoreShardCleanupTask.pendingRemoteDirectoryCleanups.clear();
        }
    }

    /**
     * An owner that is dequeued while a non-owner sibling is running is skipped. The sibling will never release the
     * owner's slot, so the owner must release it itself or the shard could never be cleaned again.
     */
    public void testSkippedOwnerReleasesItsOwnSlot() {
        String indexUUID = "race-idx-uuid";
        ShardId shard = new ShardId(new Index("race-idx", indexUUID), 0);
        RemoteStoreShardCleanupTask.Kind segment = RemoteStoreShardCleanupTask.Kind.SEGMENT;
        String key = getShardIdentifier(indexUUID, "0");
        try {
            // A non-owner sibling is mid-flight and an owner is queued behind it.
            RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.add(key);
            assertTrue(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, segment));

            AtomicBoolean executed = new AtomicBoolean(false);
            new RemoteStoreShardCleanupTask(() -> executed.set(true), indexUUID, shard, segment, DIRECT).run();
            assertFalse("skipped because a sibling is running", executed.get());
            assertTrue("the skipped owner released its slot", RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, segment));
            assertTrue("the running sibling is unaffected", RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.contains(key));
        } finally {
            RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.clear();
            RemoteStoreShardCleanupTask.pendingRemoteDirectoryCleanups.clear();
        }
    }

    /**
     * A task that fans work out to other threads completes when it invokes the callback it was given, not when
     * {@code run()} returns. Until then both the ongoing mark and the pending slot stay held.
     */
    public void testAsyncTaskHoldsMarksUntilCompletionCallback() {
        String indexUUID = "async-idx-uuid";
        ShardId shard = new ShardId(new Index("async-idx", indexUUID), 0);
        RemoteStoreShardCleanupTask.Kind translog = RemoteStoreShardCleanupTask.Kind.TRANSLOG;
        String key = getShardIdentifier(indexUUID, "0") + "/translog";
        try {
            assertTrue(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, translog));
            AtomicReference<Runnable> completion = new AtomicReference<>();
            new RemoteStoreShardCleanupTask(completion::set, indexUUID, shard, translog, DIRECT).run();

            assertNotNull("the task received a completion callback", completion.get());
            assertTrue("still ongoing after run() returned", RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.contains(key));
            assertEquals(
                "slot still held after run() returned",
                RemoteStoreShardCleanupTask.SlotState.RUNNING,
                RemoteStoreShardCleanupTask.pendingRemoteDirectoryCleanups.get(key)
            );

            completion.get().run();
            assertFalse(RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.contains(key));
            assertTrue("slot released on completion", RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, translog));

            // A second invocation of the callback is harmless.
            completion.get().run();
            assertTrue(RemoteStoreShardCleanupTask.pendingRemoteDirectoryCleanups.containsKey(key));
        } finally {
            RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.clear();
            RemoteStoreShardCleanupTask.pendingRemoteDirectoryCleanups.clear();
        }
    }

    /**
     * If the task throws before it could take the completion callback, nobody else will invoke it, so the wrapper
     * completes the task itself.
     */
    public void testAsyncTaskThatThrowsIsCompletedByWrapper() {
        String indexUUID = "throw-idx-uuid";
        ShardId shard = new ShardId(new Index("throw-idx", indexUUID), 0);
        RemoteStoreShardCleanupTask.Kind translog = RemoteStoreShardCleanupTask.Kind.TRANSLOG;
        String key = getShardIdentifier(indexUUID, "0") + "/translog";
        try {
            assertTrue(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, translog));
            RemoteStoreShardCleanupTask task = new RemoteStoreShardCleanupTask((Consumer<Runnable>) onCompletion -> {
                throw new IllegalStateException("boom");
            }, indexUUID, shard, translog, DIRECT);
            expectThrows(IllegalStateException.class, task::run);
            assertFalse(RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.contains(key));
            assertTrue("slot released although the task threw", RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, translog));
        } finally {
            RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.clear();
            RemoteStoreShardCleanupTask.pendingRemoteDirectoryCleanups.clear();
        }
    }

    /**
     * A deletion coalesced while the owning task is <em>running</em> requests exactly one follow-up pass, which the
     * task submits to its executor on completion. Deletions coalesced while the task is merely queued, and several
     * deletions during one run, do not add more passes.
     */
    public void testDeletionDuringRunningTaskSchedulesExactlyOneFollowUp() {
        String indexUUID = "rerun-idx-uuid";
        ShardId shard = new ShardId(new Index("rerun-idx", indexUUID), 0);
        RemoteStoreShardCleanupTask.Kind segment = RemoteStoreShardCleanupTask.Kind.SEGMENT;
        List<Runnable> resubmitted = new ArrayList<>();
        try {
            assertTrue(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, segment));
            // Coalesced while queued: nothing to request, the task has not read anything yet.
            assertFalse(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, segment));

            AtomicReference<Runnable> completion = new AtomicReference<>();
            RemoteStoreShardCleanupTask task = new RemoteStoreShardCleanupTask(
                completion::set,
                indexUUID,
                shard,
                segment,
                resubmitted::add
            );
            task.run();
            // Coalesced while running, twice: one follow-up is requested.
            assertFalse(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, segment));
            assertFalse(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, segment));
            assertTrue(resubmitted.isEmpty());

            completion.get().run();
            assertEquals("exactly one follow-up pass", 1, resubmitted.size());
            assertSame(task, resubmitted.get(0));
            assertFalse("the follow-up holds the slot while queued", RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, segment));

            // The follow-up runs with no further deletions: it releases the slot and submits nothing more.
            completion.set(null);
            resubmitted.clear();
            task.run();
            completion.get().run();
            assertTrue(resubmitted.isEmpty());
            assertTrue(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, segment));
        } finally {
            RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.clear();
            RemoteStoreShardCleanupTask.pendingRemoteDirectoryCleanups.clear();
        }
    }

    /** If the follow-up pass cannot be submitted, the slot is released so the next deletion can submit normally. */
    public void testFollowUpSubmissionFailureReleasesSlot() {
        String indexUUID = "rerun-fail-idx-uuid";
        ShardId shard = new ShardId(new Index("rerun-fail-idx", indexUUID), 0);
        RemoteStoreShardCleanupTask.Kind segment = RemoteStoreShardCleanupTask.Kind.SEGMENT;
        try {
            assertTrue(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, segment));
            AtomicReference<Runnable> completion = new AtomicReference<>();
            new RemoteStoreShardCleanupTask(completion::set, indexUUID, shard, segment, r -> {
                throw new OpenSearchRejectedExecutionException("shutting down", true);
            }).run();
            assertFalse(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, segment));
            completion.get().run();
            assertTrue(
                "slot released after the follow-up was rejected",
                RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, segment)
            );
        } finally {
            RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.clear();
            RemoteStoreShardCleanupTask.pendingRemoteDirectoryCleanups.clear();
        }
    }

    public void testRemoteStoreShardCleanupTaskKindsDoNotShareOngoingState() {
        String indexUUID = "kinds-idx-uuid";
        ShardId shard = new ShardId(new Index("kinds-idx", indexUUID), 0);
        try {
            // A running SEGMENT task must not block a TRANSLOG task for the same shard.
            RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.add(getShardIdentifier(indexUUID, "0"));
            AtomicBoolean translogExecuted = new AtomicBoolean(false);
            new RemoteStoreShardCleanupTask(
                () -> translogExecuted.set(true),
                indexUUID,
                shard,
                RemoteStoreShardCleanupTask.Kind.TRANSLOG,
                null
            ).run();
            assertTrue(translogExecuted.get());

            // ... while a second SEGMENT task is still skipped (existing behaviour).
            AtomicBoolean segmentExecuted = new AtomicBoolean(false);
            new RemoteStoreShardCleanupTask(
                () -> segmentExecuted.set(true),
                indexUUID,
                shard,
                RemoteStoreShardCleanupTask.Kind.SEGMENT,
                null
            ).run();
            assertFalse(segmentExecuted.get());
        } finally {
            RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.clear();
            RemoteStoreShardCleanupTask.pendingRemoteDirectoryCleanups.clear();
        }
    }

    public void testParseShardPath() {
        RepositoryData repoData = generateRandomRepoData();
        IndexId indexId = repoData.getIndices().values().iterator().next();
        int shardCount = repoData.shardGenerations().getGens(indexId).size();

        // Version 2.17 has file name starting with indexId
        String shardPath = String.join(
            SnapshotShardPaths.DELIMITER,
            indexId.getId(),
            indexId.getName(),
            String.valueOf(shardCount),
            String.valueOf(indexId.getShardPathType()),
            "1"
        );
        ShardInfo shardInfo = SnapshotShardPaths.parseShardPath(shardPath);
        assertEquals(shardInfo.getIndexId(), indexId);
        assertEquals(shardInfo.getShardCount(), shardCount);

        // Version 2.17 has file name starting with snapshot_path_
        shardPath = String.join(
            SnapshotShardPaths.DELIMITER,
            SnapshotShardPaths.FILE_PREFIX + indexId.getId(),
            indexId.getName(),
            String.valueOf(shardCount),
            String.valueOf(indexId.getShardPathType()),
            "1"
        );
        shardInfo = SnapshotShardPaths.parseShardPath(shardPath);
        assertEquals(shardInfo.getIndexId(), indexId);
        assertEquals(shardInfo.getShardCount(), shardCount);
    }

    public void testWriteAndReadShardPaths() throws Exception {
        BlobStoreRepository repository = setupRepo();
        RepositoryData repoData = generateRandomRepoData();
        SnapshotId snapshotId = repoData.getSnapshotIds().iterator().next();

        Set<String> writtenShardPaths = new HashSet<>();
        for (IndexId indexId : repoData.getIndices().values()) {
            if (indexId.getShardPathType() != IndexId.DEFAULT_SHARD_PATH_TYPE) {
                String shardPathBlobName = repository.writeIndexShardPaths(indexId, snapshotId, indexId.getShardPathType());
                writtenShardPaths.add(shardPathBlobName);
            }
        }

        // Read shard paths and verify
        Map<String, BlobMetadata> shardPathBlobs = repository.snapshotShardPathBlobContainer().listBlobs();

        // Create sets for comparison
        Set<String> expectedPaths = new HashSet<>(writtenShardPaths);
        Set<String> actualPaths = new HashSet<>(shardPathBlobs.keySet());

        // Remove known extra files - "extra0" file is added by the ExtrasFS, which is part of Lucene's test framework
        actualPaths.remove("extra0");

        // Check if all expected paths are present in the actual paths
        assertTrue("All expected paths should be present", actualPaths.containsAll(expectedPaths));

        // Check if there are any unexpected additional paths
        Set<String> unexpectedPaths = new HashSet<>(actualPaths);
        unexpectedPaths.removeAll(expectedPaths);
        if (!unexpectedPaths.isEmpty()) {
            logger.warn("Unexpected additional paths found: " + unexpectedPaths);
        }

        assertEquals("Expected and actual paths should match after removing known extra files", expectedPaths, actualPaths);

        for (String shardPathBlobName : expectedPaths) {
            SnapshotShardPaths.ShardInfo shardInfo = SnapshotShardPaths.parseShardPath(shardPathBlobName);
            IndexId indexId = repoData.getIndices().get(shardInfo.getIndexId().getName());
            assertNotNull("IndexId should not be null", indexId);
            assertEquals("Index ID should match", shardInfo.getIndexId().getId(), indexId.getId());
            assertEquals("Shard path type should match", shardInfo.getIndexId().getShardPathType(), indexId.getShardPathType());
            String[] parts = shardPathBlobName.split("\\" + SnapshotShardPaths.DELIMITER);
            assertEquals(
                "Path hash algorithm should be FNV_1A_COMPOSITE_1",
                RemoteStoreEnums.PathHashAlgorithm.FNV_1A_COMPOSITE_1,
                RemoteStoreEnums.PathHashAlgorithm.fromCode(Integer.parseInt(parts[4]))
            );
        }
    }

    public void testCleanupStaleIndices() throws Exception {
        // Mock the BlobStoreRepository
        BlobStoreRepository repository = mock(BlobStoreRepository.class);

        // Mock BlobContainer for stale index
        BlobContainer staleIndexContainer = mock(BlobContainer.class);
        when(staleIndexContainer.delete()).thenReturn(new DeleteResult(1, 100L));

        // Mock BlobContainer for current index
        BlobContainer currentIndexContainer = mock(BlobContainer.class);

        Map<String, BlobContainer> foundIndices = new HashMap<>();
        foundIndices.put("stale-index", staleIndexContainer);
        foundIndices.put("current-index", currentIndexContainer);

        List<SnapshotId> snapshotIds = new ArrayList<>();
        snapshotIds.add(new SnapshotId("snap1", UUIDs.randomBase64UUID()));
        snapshotIds.add(new SnapshotId("snap2", UUIDs.randomBase64UUID()));

        Set<String> survivingIndexIds = new HashSet<>();
        survivingIndexIds.add("current-index");

        RepositoryData repositoryData = generateRandomRepoData();

        // Create a mock RemoteStoreLockManagerFactory
        RemoteStoreLockManagerFactory mockRemoteStoreLockManagerFactory = mock(RemoteStoreLockManagerFactory.class);
        RemoteSegmentStoreDirectoryFactory mockRemoteSegmentStoreDirectoryFactory = mock(RemoteSegmentStoreDirectoryFactory.class);
        RemoteStoreLockManager mockLockManager = mock(RemoteStoreLockManager.class);
        when(mockRemoteStoreLockManagerFactory.newLockManager(anyString(), anyString(), anyString(), any())).thenReturn(mockLockManager);

        // Create mock snapshot shard paths
        Map<String, BlobMetadata> mockSnapshotShardPaths = new HashMap<>();
        String validShardPath = "stale-index-id#stale-index#1#0#1";
        mockSnapshotShardPaths.put(validShardPath, mock(BlobMetadata.class));

        // Mock snapshotShardPathBlobContainer
        BlobContainer mockSnapshotShardPathBlobContainer = mock(BlobContainer.class);
        when(mockSnapshotShardPathBlobContainer.delete()).thenReturn(new DeleteResult(1, 50L));
        when(repository.snapshotShardPathBlobContainer()).thenReturn(mockSnapshotShardPathBlobContainer);

        // Mock the cleanupStaleIndices method to call our test implementation
        doAnswer(invocation -> {
            Map<String, BlobContainer> indices = invocation.getArgument(1);
            Set<String> surviving = invocation.getArgument(2);
            GroupedActionListener<DeleteResult> listener = invocation.getArgument(6);

            // Simulate the cleanup process
            DeleteResult result = DeleteResult.ZERO;
            for (Map.Entry<String, BlobContainer> entry : indices.entrySet()) {
                if (!surviving.contains(entry.getKey())) {
                    result = result.add(entry.getValue().delete());
                }
            }
            result = result.add(mockSnapshotShardPathBlobContainer.delete());

            listener.onResponse(result);
            return null;
        }).when(repository).cleanupStaleIndices(any(), any(), any(), any(), any(), any(), any(), any(), anyMap());

        AtomicReference<Collection<DeleteResult>> resultReference = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);

        GroupedActionListener<DeleteResult> listener = new GroupedActionListener<>(ActionListener.wrap(deleteResults -> {
            resultReference.set(deleteResults);
            latch.countDown();
        }, e -> {
            logger.error("Error in cleanupStaleIndices", e);
            latch.countDown();
        }), 1);

        // Call the method we're testing
        repository.cleanupStaleIndices(
            snapshotIds,
            foundIndices,
            survivingIndexIds,
            mockRemoteStoreLockManagerFactory,
            null,
            repositoryData,
            listener,
            mockSnapshotShardPaths,
            Collections.emptyMap()
        );

        assertTrue("Cleanup did not complete within the expected time", latch.await(30, TimeUnit.SECONDS));

        Collection<DeleteResult> results = resultReference.get();
        assertNotNull("DeleteResult collection should not be null", results);
        assertFalse("DeleteResult collection should not be empty", results.isEmpty());

        DeleteResult combinedResult = results.stream().reduce(DeleteResult.ZERO, DeleteResult::add);

        assertTrue("Bytes deleted should be greater than 0", combinedResult.bytesDeleted() > 0);
        assertTrue("Blobs deleted should be greater than 0", combinedResult.blobsDeleted() > 0);

        // Verify that the stale index was processed for deletion
        verify(staleIndexContainer, times(1)).delete();

        // Verify that the current index was not processed for deletion
        verify(currentIndexContainer, never()).delete();

        // Verify that snapshot shard paths were considered in the cleanup process
        verify(mockSnapshotShardPathBlobContainer, times(1)).delete();

        // Verify the total number of bytes and blobs deleted
        assertEquals("Total bytes deleted should be 150", 150L, combinedResult.bytesDeleted());
        assertEquals("Total blobs deleted should be 2", 2, combinedResult.blobsDeleted());
    }

    public void testGetMetadata() {
        BlobStoreRepository repository = setupRepo();
        RepositoryMetadata metadata = repository.getMetadata();
        assertNotNull(metadata);
        assertEquals(metadata.name(), "test-repo");
        assertEquals(metadata.type(), REPO_TYPE);
        repository.close();
    }

    public void testGetNamedXContentRegistry() {
        BlobStoreRepository repository = setupRepo();
        NamedXContentRegistry registry = repository.getNamedXContentRegistry();
        assertNotNull(registry);
        repository.close();
    }

    public void testGetCompressor() {
        BlobStoreRepository repository = setupRepo();
        Compressor compressor = repository.getCompressor();
        assertNotNull(compressor);
        repository.close();
    }

    public void testGetStats() {
        BlobStoreRepository repository = setupRepo();
        RepositoryStats stats = repository.stats();
        assertNotNull(stats);
        repository.close();
    }

    public void testGetStats_When_Sse_Enabled_WithExtended_Stats() {
        BlobStoreRepository repository = setupRepo();
        BlobStoreRepository repoSpy = Mockito.spy(repository);

        BlobStore blobStore = getMockedBlobStoreWithStats(10L, 20L, true);
        BlobStore sseBlobStore = getMockedBlobStoreWithStats(5L, 10L, true);

        Mockito.doReturn(blobStore).when(repoSpy).getBlobStore(false);
        Mockito.doReturn(sseBlobStore).when(repoSpy).getBlobStore(true);

        RepositoryStats stats = repoSpy.stats();
        assertNotNull(stats);
        assertTrue(stats.detailed);
        Map<String, Long> mergedStats = stats.extendedStats.get(BlobStore.Metric.REQUEST_SUCCESS);

        assertEquals(15, mergedStats.get("GET").longValue());
        assertEquals(30, mergedStats.get("PUT").longValue());

        repository.close();
    }

    public void testGetStats_When_Sse_Only_Enabled_WithExtended_Stats() {
        BlobStoreRepository repository = setupRepo();
        BlobStoreRepository repoSpy = Mockito.spy(repository);

        BlobStore sseBlobStore = getMockedBlobStoreWithStats(5L, 10L, true);
        Mockito.doReturn(sseBlobStore).when(repoSpy).getBlobStore(true);

        RepositoryStats stats = repoSpy.stats();
        assertNotNull(stats);
        assertTrue(stats.detailed);
        Map<String, Long> mergedStats = stats.extendedStats.get(BlobStore.Metric.REQUEST_SUCCESS);

        assertEquals(5, mergedStats.get("GET").longValue());
        assertEquals(10, mergedStats.get("PUT").longValue());

        repository.close();
    }

    public void testGetStats_When_Sse_not_Enabled_WithExtended_Stats() {
        BlobStoreRepository repository = setupRepo();
        BlobStoreRepository repoSpy = Mockito.spy(repository);

        BlobStore blobStore = getMockedBlobStoreWithStats(10L, 20L, true);
        Mockito.doReturn(blobStore).when(repoSpy).getBlobStore(false);

        RepositoryStats stats = repoSpy.stats();
        assertNotNull(stats);
        assertTrue(stats.detailed);
        Map<String, Long> mergedStats = stats.extendedStats.get(BlobStore.Metric.REQUEST_SUCCESS);

        assertEquals(10, mergedStats.get("GET").longValue());
        assertEquals(20, mergedStats.get("PUT").longValue());

        repository.close();
    }

    public void testGetStats_When_Sse_Enabled() {
        BlobStoreRepository repository = setupRepo();
        BlobStoreRepository repoSpy = Mockito.spy(repository);

        BlobStore blobStore = getMockedBlobStoreWithStats(10L, 20L, false);
        BlobStore sseBlobStore = getMockedBlobStoreWithStats(5L, 10L, false);

        Mockito.doReturn(blobStore).when(repoSpy).getBlobStore(false);
        Mockito.doReturn(sseBlobStore).when(repoSpy).getBlobStore(true);

        RepositoryStats stats = repoSpy.stats();
        assertNotNull(stats);
        assertFalse(stats.detailed);

        assertEquals(45, stats.requestCounts.get("requests_count").longValue());
        repository.close();
    }

    public void testGetStats_When_Sse_Disabled() {
        BlobStoreRepository repository = setupRepo();
        BlobStoreRepository repoSpy = Mockito.spy(repository);

        BlobStore blobStore = getMockedBlobStoreWithStats(10L, 20L, false);

        Mockito.doReturn(blobStore).when(repoSpy).getBlobStore(false);

        RepositoryStats stats = repoSpy.stats();
        assertNotNull(stats);
        assertFalse(stats.detailed);

        assertEquals(30, stats.requestCounts.get("requests_count").longValue());
        repository.close();
    }

    public void testGetStats_When_Sse_Only_Enabled() {
        BlobStoreRepository repository = setupRepo();
        BlobStoreRepository repoSpy = Mockito.spy(repository);

        BlobStore sseBlobStore = getMockedBlobStoreWithStats(5L, 10L, false);
        Mockito.doReturn(sseBlobStore).when(repoSpy).getBlobStore(true);

        RepositoryStats stats = repoSpy.stats();
        assertNotNull(stats);
        assertFalse(stats.detailed);

        assertEquals(15, stats.requestCounts.get("requests_count").longValue());
        repository.close();
    }

    private BlobStore getMockedBlobStoreWithStats(long getCount, long putCount, boolean extendedStats) {
        BlobStore blobStore = Mockito.mock(BlobStore.class);
        HashMap<String, Long> blobStoreStatsMap = new HashMap<>();
        if (extendedStats) {
            blobStoreStatsMap.put("GET", getCount);
            blobStoreStatsMap.put("PUT", putCount);
            Map<BlobStore.Metric, Map<String, Long>> blobStoreMetricMap = Map.of(BlobStore.Metric.REQUEST_SUCCESS, blobStoreStatsMap);
            Mockito.when(blobStore.extendedStats()).thenReturn(blobStoreMetricMap);
        } else {
            blobStoreStatsMap.put("requests_count", getCount + putCount);
            Mockito.when(blobStore.stats()).thenReturn(blobStoreStatsMap);
        }
        return blobStore;
    }

    public void testGetSnapshotThrottleTimeInNanos() {
        BlobStoreRepository repository = setupRepo();
        long throttleTime = repository.getSnapshotThrottleTimeInNanos();
        assertTrue(throttleTime >= 0);
        repository.close();
    }

    public void testGetRestoreThrottleTimeInNanos() {
        BlobStoreRepository repository = setupRepo();
        long throttleTime = repository.getRestoreThrottleTimeInNanos();
        assertTrue(throttleTime >= 0);
        repository.close();
    }

    public void testGetRemoteUploadThrottleTimeInNanos() {
        BlobStoreRepository repository = setupRepo();
        long throttleTime = repository.getRemoteUploadThrottleTimeInNanos();
        assertTrue(throttleTime >= 0);
        repository.close();
    }

    public void testGetLowPriorityRemoteUploadThrottleTimeInNanos() {
        BlobStoreRepository repository = setupRepo();
        long throttleTime = repository.getLowPriorityRemoteUploadThrottleTimeInNanos();
        assertTrue(throttleTime >= 0);
        repository.close();
    }

    public void testGetRemoteDownloadThrottleTimeInNanos() {
        BlobStoreRepository repository = setupRepo();
        long throttleTime = repository.getRemoteDownloadThrottleTimeInNanos();
        assertTrue(throttleTime >= 0);
        repository.close();
    }

    public void testIsReadOnly() {
        BlobStoreRepository repository = setupRepo();
        assertFalse(repository.isReadOnly());
        repository.close();
    }

    public void testIsSystemRepository() {
        BlobStoreRepository repository = setupRepo();
        assertFalse(repository.isSystemRepository());
        repository.close();
    }

    public void testGetRestrictedSystemRepositorySettings() {
        BlobStoreRepository repository = setupRepo();
        List<Setting<?>> settings = repository.getRestrictedSystemRepositorySettings();
        assertNotNull(settings);
        assertTrue(settings.contains(BlobStoreRepository.SYSTEM_REPOSITORY_SETTING));
        assertTrue(settings.contains(BlobStoreRepository.READONLY_SETTING));
        assertTrue(settings.contains(BlobStoreRepository.REMOTE_STORE_INDEX_SHALLOW_COPY));
        repository.close();
    }

    public void testSnapshotRepositoryDataCacheDefaultSetting() {
        // given
        BlobStoreRepository repository = setupRepo();
        long maxThreshold = BlobStoreRepository.calculateMaxSnapshotRepositoryDataCacheThreshold();

        // when
        long expectedThreshold = Math.max(ByteSizeUnit.KB.toBytes(500), maxThreshold / 2);

        // then
        assertEquals(repository.repositoryDataCacheThreshold, expectedThreshold);
    }

    public void testHeapThresholdUsed() {
        // given
        long defaultThresholdOfHeap = ByteSizeUnit.GB.toBytes(1);
        long defaultAbsoluteThreshold = ByteSizeUnit.KB.toBytes(500);

        // when
        long expectedThreshold = calculateMaxWithinIntLimit(defaultThresholdOfHeap, defaultAbsoluteThreshold);

        // then
        assertEquals(defaultThresholdOfHeap, expectedThreshold);
    }

    public void testAbsoluteThresholdUsed() {
        // given
        long defaultThresholdOfHeap = ByteSizeUnit.KB.toBytes(499);
        long defaultAbsoluteThreshold = ByteSizeUnit.KB.toBytes(500);

        // when
        long result = calculateMaxWithinIntLimit(defaultThresholdOfHeap, defaultAbsoluteThreshold);

        // then
        assertEquals(defaultAbsoluteThreshold, result);
    }

    public void testThresholdCappedAtIntMax() {
        // given
        int maxSafeArraySize = Integer.MAX_VALUE - 8;
        long defaultThresholdOfHeap = (long) maxSafeArraySize + 1;
        long defaultAbsoluteThreshold = ByteSizeUnit.KB.toBytes(500);

        // when
        long expectedThreshold = calculateMaxWithinIntLimit(defaultThresholdOfHeap, defaultAbsoluteThreshold);

        // then
        assertEquals(maxSafeArraySize, expectedThreshold);
    }

    /**
     * Verifies that {@code BlobStoreRepository.remoteDirectoryCleanupAsync} propagates the
     * {@link IndexMetadata} argument through to {@code RemoteSegmentStoreDirectory.remoteDirectoryCleanup},
     * which in turn passes it as an {@link IndexSettings} to the factory's 8-arg {@code newDirectory}.
     * Guards against regressions where IndexMetadata is dropped or replaced with null during cleanup.
     */
    public void testRemoteDirectoryCleanupAsyncPropagatesIndexMetadata() throws Exception {
        RemoteSegmentStoreDirectoryFactory factory = mock(RemoteSegmentStoreDirectoryFactory.class);
        // factory.newDirectory throws IOException to short-circuit; we only care about the args passed
        when(factory.newDirectory(anyString(), anyString(), any(), any(), nullable(String.class), eq(false), eq(false), any())).thenThrow(
            new IOException("expected-short-circuit")
        );

        ThreadPool tp = mock(ThreadPool.class);
        ExecutorService directExecutor = OpenSearchExecutors.newDirectExecutorService();
        when(tp.executor(ThreadPool.Names.REMOTE_PURGE)).thenReturn(directExecutor);

        String indexUUID = "test-uuid";
        ShardId shardId = new ShardId(new Index("idx", indexUUID), 0);
        RemoteStorePathStrategy pathStrategy = new RemoteStorePathStrategy(RemoteStoreEnums.PathType.FIXED);

        IndexMetadata indexMetadata = IndexMetadata.builder("idx")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_INDEX_UUID, indexUUID)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            )
            .build();

        // Case (a): non-null IndexMetadata propagated
        BlobStoreRepository.remoteDirectoryCleanupAsync(
            factory,
            tp,
            "repo",
            indexUUID,
            shardId,
            ThreadPool.Names.REMOTE_PURGE,
            pathStrategy,
            false,
            indexMetadata
        );
        ArgumentCaptor<IndexSettings> captor = ArgumentCaptor.forClass(IndexSettings.class);
        verify(factory).newDirectory(
            eq("repo"),
            eq(indexUUID),
            eq(shardId),
            eq(pathStrategy),
            eq(null),
            eq(false),
            eq(false),
            captor.capture()
        );
        assertNotNull("IndexSettings should not be null when IndexMetadata is provided", captor.getValue());

        // Case (b): null IndexMetadata propagated as null
        Mockito.reset(factory);
        when(factory.newDirectory(anyString(), anyString(), any(), any(), nullable(String.class), eq(false), eq(false), any())).thenThrow(
            new IOException("expected-short-circuit")
        );
        BlobStoreRepository.remoteDirectoryCleanupAsync(
            factory,
            tp,
            "repo",
            indexUUID,
            shardId,
            ThreadPool.Names.REMOTE_PURGE,
            pathStrategy,
            false,
            null
        );
        verify(factory).newDirectory(
            eq("repo"),
            eq(indexUUID),
            eq(shardId),
            eq(pathStrategy),
            eq(null),
            eq(false),
            eq(false),
            (IndexSettings) eq(null)
        );
    }
}
