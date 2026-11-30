/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.repositories.blobstore;

import org.opensearch.Version;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.RepositoryMetadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodeRole;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.UUIDs;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.env.Environment;
import org.opensearch.env.TestEnvironment;
import org.opensearch.index.store.RemoteSegmentStoreDirectoryFactory;
import org.opensearch.indices.RemoteStoreSettings;
import org.opensearch.indices.recovery.RecoverySettings;
import org.opensearch.indices.replication.common.ReplicationType;
import org.opensearch.repositories.IndexId;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.repositories.RepositoryData;
import org.opensearch.repositories.ShardGenerations;
import org.opensearch.repositories.fs.FsRepository;
import org.opensearch.snapshots.SnapshotId;
import org.opensearch.snapshots.SnapshotState;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Covers the remote-store cleanup that snapshot deletion submits for shards of already-deleted indices
 * ({@code BlobStoreRepository#cleanRemoteStoreDirectoryIfNeeded}).
 */
public class BlobStoreRepositoryRemoteStoreCleanupTests extends OpenSearchTestCase {

    private static final int SHARDS = 3;

    private ThreadPool threadPool;
    private ClusterService clusterService;
    private List<Runnable> submittedToRemotePurge;
    private RecordingExecutorService recordingExecutor;
    private BlobStoreRepository repository;

    @Before
    public void setup() {
        // A real thread pool for everything (cluster applier, generic, ...) except remote_purge, which is replaced by
        // a recording executor so the queue can be inspected instead of run.
        submittedToRemotePurge = Collections.synchronizedList(new ArrayList<>());
        recordingExecutor = new RecordingExecutorService(submittedToRemotePurge);
        threadPool = new TestThreadPool(getTestName()) {
            @Override
            public ExecutorService executor(String name) {
                return ThreadPool.Names.REMOTE_PURGE.equals(name) ? recordingExecutor : super.executor(name);
            }
        };

        Settings nodeSettings = Settings.builder()
            .put("path.home", createTempDir())
            .put(Environment.PATH_REPO_SETTING.getKey(), createTempDir().toAbsolutePath())
            .build();
        ClusterSettings clusterSettings = new ClusterSettings(nodeSettings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        // Started cluster service with an initial state that holds no indices, so isIndexPresent() reports every
        // index as deleted, which is what the deleted-index cleanup path expects.
        DiscoveryNode localNode = new DiscoveryNode(
            "node",
            buildNewFakeTransportAddress(),
            Collections.emptyMap(),
            DiscoveryNodeRole.BUILT_IN_ROLES,
            Version.CURRENT
        );
        clusterService = ClusterServiceUtils.createClusterService(threadPool, localNode, clusterSettings);
        Environment environment = TestEnvironment.newEnvironment(nodeSettings);
        Path location = environment.repoFiles()[0];
        RepositoryMetadata metadata = new RepositoryMetadata(
            "test-repo",
            FsRepository.TYPE,
            Settings.builder().put(FsRepository.LOCATION_SETTING.getKey(), location).build()
        );
        repository = new FsRepository(
            metadata,
            environment,
            NamedXContentRegistry.EMPTY,
            clusterService,
            new RecoverySettings(nodeSettings, clusterSettings)
        ) {
            @Override
            protected void assertSnapshotOrGenericThread() {
                // test threads
            }
        };
        repository.start();
    }

    @After
    public void teardown() {
        repository.close();
        clusterService.close();
        terminate(threadPool);
        RemoteStoreShardCleanupTask.pendingRemoteDirectoryCleanups.clear();
        RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.clear();
    }

    /**
     * Two snapshot deletions that both reference the same deleted index must not queue two sets of cleanup tasks
     * while the first set is still waiting: one segment and one translog task per shard, total.
     */
    public void testCleanupForDeletedIndexIsCoalescedAcrossSnapshotDeletions() throws Exception {
        IndexId indexId = new IndexId("deleted-idx", UUIDs.randomBase64UUID());
        String indexUUID = UUIDs.randomBase64UUID();
        SnapshotId snap1 = new SnapshotId("snap-1", UUIDs.randomBase64UUID());
        SnapshotId snap2 = new SnapshotId("snap-2", UUIDs.randomBase64UUID());
        RepositoryData repoData = repoDataWithRemoteStoreIndex(indexId, indexUUID, snap1, snap2);
        RemoteSegmentStoreDirectoryFactory factory = segmentDirectoryFactory();

        // First deletion: everything is queued.
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap1), indexId.getId(), repoData, factory, false);
        assertEquals("one segment and one translog task per shard", SHARDS * 2, cleanupTasksQueued());

        // Second deletion while nothing has run yet: nothing new is queued.
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap2), indexId.getId(), repoData, factory, false);
        assertEquals("duplicates are coalesced while the first tasks are still queued", SHARDS * 2, cleanupTasksQueued());

        // Once the queued tasks have run to completion their slots are released, so a third deletion queues one more
        // set (and only one). Whatever S3 work a task fans out internally is not a top-level cleanup task.
        List<Runnable> firstWave = new ArrayList<>(submittedToRemotePurge);
        submittedToRemotePurge.clear();
        for (Runnable r : firstWave) {
            r.run();
        }
        submittedToRemotePurge.clear();
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap2), indexId.getId(), repoData, factory, false);
        assertEquals(SHARDS * 2, cleanupTasksQueued());
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap2), indexId.getId(), repoData, factory, false);
        assertEquals(SHARDS * 2, cleanupTasksQueued());
    }

    /**
     * Force clean runs once when an index drops out of its last snapshot and must never be coalesced away.
     */
    public void testForceCleanIsNeverCoalesced() throws Exception {
        IndexId indexId = new IndexId("deleted-idx", UUIDs.randomBase64UUID());
        String indexUUID = UUIDs.randomBase64UUID();
        SnapshotId snap1 = new SnapshotId("snap-1", UUIDs.randomBase64UUID());
        RepositoryData repoData = repoDataWithRemoteStoreIndex(indexId, indexUUID, snap1);
        RemoteSegmentStoreDirectoryFactory factory = segmentDirectoryFactory();

        // Fill the pending slots as a non-force deletion would.
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap1), indexId.getId(), repoData, factory, false);
        assertEquals(SHARDS * 2, cleanupTasksQueued());
        submittedToRemotePurge.clear();

        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap1), indexId.getId(), repoData, factory, true);
        assertEquals("force clean is queued even though non-force tasks are pending", SHARDS * 2, cleanupTasksQueued());

        // Force cleanup must not go through the wrapper: it runs exactly once and must not be skipped by the ongoing
        // check or release a pending slot it does not own.
        List<Runnable> forceWave = new ArrayList<>(submittedToRemotePurge);
        long plainTasks = forceWave.stream().filter(r -> (r instanceof RemoteStoreShardCleanupTask) == false).count();
        assertEquals("every force task (segment and translog) is a plain, unwrapped runnable", SHARDS * 2, plainTasks);

        // And the non-force slots are still held after the force tasks have run (plain runnables never touch them).
        for (Runnable r : forceWave) {
            r.run();
        }
        for (int i = 0; i < SHARDS; i++) {
            ShardId shard = new ShardId(new Index(indexId.getName(), indexUUID), i);
            assertFalse(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, RemoteStoreShardCleanupTask.Kind.SEGMENT));
            assertFalse(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, RemoteStoreShardCleanupTask.Kind.TRANSLOG));
        }
    }

    /**
     * If the executor refuses the task for any reason, the pending slot must be released; otherwise the shard is
     * silently never cleaned again.
     */
    public void testPendingSlotIsReleasedWhenSubmissionFails() throws Exception {
        IndexId indexId = new IndexId("deleted-idx", UUIDs.randomBase64UUID());
        String indexUUID = UUIDs.randomBase64UUID();
        SnapshotId snap1 = new SnapshotId("snap-1", UUIDs.randomBase64UUID());
        RepositoryData repoData = repoDataWithRemoteStoreIndex(indexId, indexUUID, snap1);
        RemoteSegmentStoreDirectoryFactory factory = segmentDirectoryFactory();

        // A plain RejectedExecutionException, not the OpenSearch subclass, to cover the general case.
        recordingExecutor.rejectWith = new java.util.concurrent.RejectedExecutionException("executor shut down");
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap1), indexId.getId(), repoData, factory, false);
        assertEquals(0, submittedToRemotePurge.size());

        // Submission works again: every shard's slot must be free, so a full set is queued.
        recordingExecutor.rejectWith = null;
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap1), indexId.getId(), repoData, factory, false);
        assertEquals(SHARDS * 2, submittedToRemotePurge.size());
    }

    /**
     * With the setting disabled the behaviour is the pre-existing one: every deletion queues every task again.
     */
    public void testCoalescingCanBeDisabled() throws Exception {
        clusterService.getClusterSettings()
            .applySettings(
                Settings.builder().put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_SNAPSHOT_CLEANUP_COALESCE_ENABLED.getKey(), false).build()
            );
        IndexId indexId = new IndexId("deleted-idx", UUIDs.randomBase64UUID());
        String indexUUID = UUIDs.randomBase64UUID();
        SnapshotId snap1 = new SnapshotId("snap-1", UUIDs.randomBase64UUID());
        SnapshotId snap2 = new SnapshotId("snap-2", UUIDs.randomBase64UUID());
        RepositoryData repoData = repoDataWithRemoteStoreIndex(indexId, indexUUID, snap1, snap2);
        RemoteSegmentStoreDirectoryFactory factory = segmentDirectoryFactory();

        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap1), indexId.getId(), repoData, factory, false);
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap2), indexId.getId(), repoData, factory, false);
        assertEquals(SHARDS * 4, submittedToRemotePurge.size());
    }

    /**
     * The {@code TranslogTransferManager} and its trackers for a translog cleanup must be constructed when the task
     * runs, not when it is queued. Pre-fix each queued task carried a fully built manager (~48 KB of moving-average
     * windows); with a deep queue that is what exhausted the cluster-manager heap.
     */
    public void testTranslogCleanupAllocatesTransferManagerOnlyWhenTaskRuns() throws Exception {
        IndexId indexId = new IndexId("deleted-idx", UUIDs.randomBase64UUID());
        String indexUUID = UUIDs.randomBase64UUID();
        SnapshotId snap1 = new SnapshotId("snap-1", UUIDs.randomBase64UUID());
        RepositoryData repoData = repoDataWithRemoteStoreIndex(indexId, indexUUID, snap1);

        AtomicInteger constructions = new AtomicInteger();
        Consumer<ShardId> previous = BlobStoreRepository.translogCleanupAllocationObserver;
        BlobStoreRepository.translogCleanupAllocationObserver = shardId -> constructions.incrementAndGet();
        try {
            repository.cleanRemoteStoreDirectoryIfNeeded(
                Collections.singletonList(snap1),
                indexId.getId(),
                repoData,
                segmentDirectoryFactory(),
                false
            );
            assertEquals(SHARDS * 2, cleanupTasksQueued());
            assertEquals("nothing is built while tasks only sit in the queue", 0, constructions.get());

            List<RemoteStoreShardCleanupTask> translogTasks = submittedToRemotePurge.stream()
                .filter(r -> r instanceof RemoteStoreShardCleanupTask)
                .map(r -> (RemoteStoreShardCleanupTask) r)
                .filter(task -> task.getShardIdentifier().endsWith("/translog"))
                .collect(Collectors.toList());
            assertEquals(SHARDS, translogTasks.size());

            translogTasks.get(0).run();
            assertEquals("the manager is built exactly once, when the task runs", 1, constructions.get());
        } finally {
            BlobStoreRepository.translogCleanupAllocationObserver = previous;
        }
    }

    /**
     * Same as {@link #testPendingSlotIsReleasedWhenSubmissionFails} but with the exception type the OpenSearch
     * executors actually throw on rejection.
     */
    public void testPendingSlotIsReleasedOnOpenSearchRejectedExecution() throws Exception {
        IndexId indexId = new IndexId("deleted-idx", UUIDs.randomBase64UUID());
        String indexUUID = UUIDs.randomBase64UUID();
        SnapshotId snap1 = new SnapshotId("snap-1", UUIDs.randomBase64UUID());
        RepositoryData repoData = repoDataWithRemoteStoreIndex(indexId, indexUUID, snap1);
        RemoteSegmentStoreDirectoryFactory factory = segmentDirectoryFactory();

        recordingExecutor.rejectWith = new OpenSearchRejectedExecutionException("rejected", false);
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap1), indexId.getId(), repoData, factory, false);
        assertEquals(0, cleanupTasksQueued());

        recordingExecutor.rejectWith = null;
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap1), indexId.getId(), repoData, factory, false);
        assertEquals(SHARDS * 2, cleanupTasksQueued());
    }

    /** Number of top-level cleanup tasks currently recorded (one per shard per kind). */
    private int cleanupTasksQueued() {
        return submittedToRemotePurge.size();
    }

    private RepositoryData repoDataWithRemoteStoreIndex(IndexId indexId, String indexUUID, SnapshotId... snapshots) throws Exception {
        IndexMetadata indexMetadata = IndexMetadata.builder(indexId.getName())
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_INDEX_UUID, indexUUID)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, SHARDS)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_REPLICATION_TYPE, ReplicationType.SEGMENT)
                    .put(IndexMetadata.SETTING_REMOTE_STORE_ENABLED, true)
                    .put(IndexMetadata.SETTING_REMOTE_SEGMENT_STORE_REPOSITORY, "rs-segment-repo")
                    .put(IndexMetadata.SETTING_REMOTE_TRANSLOG_STORE_REPOSITORY, "rs-translog-repo")
            )
            .build();

        RepositoryData repoData = RepositoryData.EMPTY;
        ShardGenerations.Builder gens = ShardGenerations.builder();
        for (int i = 0; i < SHARDS; i++) {
            gens.put(indexId, i, "1");
        }
        String metaIdentifier = "meta-" + indexUUID;
        String metaBlobId = UUIDs.randomBase64UUID();
        // write the index metadata blob where getSnapshotIndexMetaData expects it
        BlobStoreRepository.INDEX_METADATA_FORMAT.write(
            indexMetadata,
            repository.blobStore().blobContainer(repository.basePath().add("indices").add(indexId.getId())),
            metaBlobId,
            repository.getCompressor()
        );
        for (SnapshotId snapshotId : snapshots) {
            repoData = repoData.addSnapshot(
                snapshotId,
                SnapshotState.SUCCESS,
                Version.CURRENT,
                gens.build(),
                Collections.singletonMap(indexId, metaIdentifier),
                Collections.singletonMap(metaIdentifier, metaBlobId)
            );
        }
        return repoData;
    }

    private RemoteSegmentStoreDirectoryFactory segmentDirectoryFactory() {
        // The translog repository lookup goes through the factory's RepositoriesService; return our own
        // BlobStoreRepository so the (lazily built) TranslogTransferManager has something real to bind to.
        RepositoriesService repositoriesService = mock(RepositoriesService.class);
        when(repositoriesService.repository(anyString())).thenReturn(repository);
        Supplier<RepositoriesService> supplier = () -> repositoriesService;
        return new RemoteSegmentStoreDirectoryFactory(supplier, threadPool, "");
    }

    /** Collects submitted runnables without executing them; can be switched to reject every submission. */
    private static final class RecordingExecutorService implements ExecutorService {
        private final List<Runnable> recorded;
        volatile RuntimeException rejectWith;

        RecordingExecutorService(List<Runnable> recorded) {
            this.recorded = recorded;
        }

        @Override
        public void execute(Runnable command) {
            if (rejectWith != null) {
                throw rejectWith;
            }
            recorded.add(command);
        }

        @Override
        public void shutdown() {}

        @Override
        public List<Runnable> shutdownNow() {
            return Collections.emptyList();
        }

        @Override
        public boolean isShutdown() {
            return false;
        }

        @Override
        public boolean isTerminated() {
            return false;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return true;
        }

        @Override
        public <T> Future<T> submit(Callable<T> task) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> Future<T> submit(Runnable task, T result) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Future<?> submit(Runnable task) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> T invokeAny(Collection<? extends Callable<T>> tasks) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> T invokeAny(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit) {
            throw new UnsupportedOperationException();
        }
    }
}
