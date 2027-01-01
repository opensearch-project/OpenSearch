/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.repositories.blobstore;

import org.opensearch.Version;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.RepositoryMetadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodeRole;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.UUIDs;
import org.opensearch.common.blobstore.BlobStore;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.env.Environment;
import org.opensearch.env.TestEnvironment;
import org.opensearch.index.remote.RemoteStorePathStrategy;
import org.opensearch.index.store.RemoteSegmentStoreDirectoryFactory;
import org.opensearch.index.translog.transfer.TranslogTransferManager;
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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.mockito.ArgumentMatchers.any;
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
    private Environment environment;
    private BlobStoreRepository repository;
    /** Number of times the repository built a translog transfer manager for a cleanup task. */
    private final AtomicInteger translogManagerConstructions = new AtomicInteger();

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
        environment = TestEnvironment.newEnvironment(nodeSettings);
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

            @Override
            protected TranslogTransferManager buildCleanupTranslogTransferManager(
                BlobStoreRepository remoteTranslogRepository,
                ShardId shardId,
                RemoteStorePathStrategy remoteStorePathStrategy,
                boolean indexMetadataEnabled
            ) {
                translogManagerConstructions.incrementAndGet();
                return super.buildCleanupTranslogTransferManager(
                    remoteTranslogRepository,
                    shardId,
                    remoteStorePathStrategy,
                    indexMetadataEnabled
                );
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

        // Once the queued tasks have run to completion (including the listing and deletes a translog task fans out
        // to the pool) their slots are released, so a third deletion queues one more set, and only one.
        runQueuedTasksToCompletion();
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap2), indexId.getId(), repoData, factory, false);
        assertEquals(SHARDS * 2, cleanupTasksQueued());
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap2), indexId.getId(), repoData, factory, false);
        assertEquals(SHARDS * 2, cleanupTasksQueued());
    }

    /**
     * A translog cleanup task only schedules its metadata listing (and, from the listing's callback, its deletes) on
     * the {@code remote_purge} pool and then returns. The shard must stay reserved until that work has finished;
     * releasing when {@code run()} returns would let a second cleanup be queued, and later run concurrently, before the
     * first had even listed. Segment cleanup is synchronous and releases when {@code run()} returns.
     */
    public void testTranslogSlotIsHeldUntilListingAndDeletesComplete() throws Exception {
        IndexId indexId = new IndexId("deleted-idx", UUIDs.randomBase64UUID());
        String indexUUID = UUIDs.randomBase64UUID();
        SnapshotId snap1 = new SnapshotId("snap-1", UUIDs.randomBase64UUID());
        RepositoryData repoData = repoDataWithRemoteStoreIndex(indexId, indexUUID, snap1);
        RemoteSegmentStoreDirectoryFactory factory = segmentDirectoryFactory();

        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap1), indexId.getId(), repoData, factory, false);
        List<Runnable> topLevel = new ArrayList<>(submittedToRemotePurge);
        submittedToRemotePurge.clear();
        assertEquals(SHARDS * 2, topLevel.size());

        // Run only the top-level tasks. Each translog task hands its listing to the pool and returns.
        for (Runnable r : topLevel) {
            r.run();
        }
        assertTrue("the translog listings were scheduled", submittedToRemotePurge.size() >= SHARDS);
        assertTrue(submittedToRemotePurge.stream().noneMatch(r -> r instanceof RemoteStoreShardCleanupTask));
        for (int i = 0; i < SHARDS; i++) {
            ShardId shard = new ShardId(new Index(indexId.getName(), indexUUID), i);
            assertFalse(
                "translog slot still held while the listing is queued",
                RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, RemoteStoreShardCleanupTask.Kind.TRANSLOG)
            );
            assertTrue(
                "segment cleanup is synchronous, its slot is free",
                RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, RemoteStoreShardCleanupTask.Kind.SEGMENT)
            );
            RemoteStoreShardCleanupTask.clearPending(indexUUID, shard, RemoteStoreShardCleanupTask.Kind.SEGMENT);
        }
        // A second deletion in this window queues nothing for translog (segment tasks are queued again).
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap1), indexId.getId(), repoData, factory, false);
        assertEquals(0, wrappedTasksQueued(RemoteStoreShardCleanupTask.Kind.TRANSLOG));
        assertEquals(SHARDS, wrappedTasksQueued(RemoteStoreShardCleanupTask.Kind.SEGMENT));

        // Let the listings (and whatever they schedule) finish: now the translog slots are free.
        runQueuedTasksToCompletion();
        for (int i = 0; i < SHARDS; i++) {
            ShardId shard = new ShardId(new Index(indexId.getName(), indexUUID), i);
            assertTrue(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, RemoteStoreShardCleanupTask.Kind.TRANSLOG));
        }
    }

    /**
     * The translog slot is released from the listing's callback. If the blob store throws an unchecked exception on
     * the pool thread (closed repository, SDK failure), the transfer service must still fail the listener; otherwise
     * the slot and the ongoing mark would stay held for the life of the node and the shard would never be cleaned
     * again.
     */
    public void testTranslogSlotIsReleasedWhenBlobStoreThrowsOnPoolThread() throws Exception {
        IndexId indexId = new IndexId("deleted-idx", UUIDs.randomBase64UUID());
        String indexUUID = UUIDs.randomBase64UUID();
        SnapshotId snap1 = new SnapshotId("snap-1", UUIDs.randomBase64UUID());
        RepositoryData repoData = repoDataWithRemoteStoreIndex(indexId, indexUUID, snap1);

        BlobStore throwingBlobStore = mock(BlobStore.class);
        when(throwingBlobStore.blobContainer(any())).thenThrow(new IllegalStateException("blob store is closed"));
        BlobStoreRepository throwingTranslogRepository = new FsRepository(
            repository.getMetadata(),
            environment,
            NamedXContentRegistry.EMPTY,
            clusterService,
            new RecoverySettings(environment.settings(), clusterService.getClusterSettings())
        ) {
            @Override
            public BlobStore blobStore(boolean serverSideEncryptionEnabled) {
                return throwingBlobStore;
            }
        };
        RepositoriesService repositoriesService = mock(RepositoriesService.class);
        when(repositoriesService.repository(anyString())).thenReturn(throwingTranslogRepository);
        RemoteSegmentStoreDirectoryFactory factory = new RemoteSegmentStoreDirectoryFactory(() -> repositoriesService, threadPool, "");

        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap1), indexId.getId(), repoData, factory, false);
        List<Runnable> translogTasks = submittedToRemotePurge.stream()
            .filter(r -> r instanceof RemoteStoreShardCleanupTask)
            .filter(r -> ((RemoteStoreShardCleanupTask) r).getShardIdentifier().endsWith("/translog"))
            .collect(Collectors.toList());
        assertEquals(SHARDS, translogTasks.size());
        submittedToRemotePurge.clear();

        // Top-level tasks schedule the listing and return with the slot held ...
        for (Runnable r : translogTasks) {
            r.run();
        }
        ShardId shard0 = new ShardId(new Index(indexId.getName(), indexUUID), 0);
        assertFalse(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard0, RemoteStoreShardCleanupTask.Kind.TRANSLOG));

        // ... the listing blows up with a RuntimeException on the pool thread, and the slot must still be released.
        runQueuedTasksToCompletion();
        for (int i = 0; i < SHARDS; i++) {
            ShardId shard = new ShardId(new Index(indexId.getName(), indexUUID), i);
            assertTrue(
                "slot released although the blob store threw",
                RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, RemoteStoreShardCleanupTask.Kind.TRANSLOG)
            );
        }
        assertTrue(RemoteStoreShardCleanupTask.ongoingRemoteDirectoryCleanups.isEmpty());
    }

    /**
     * A snapshot deletion that arrives while a shard's cleanup is already running (its listing is queued, so it may
     * have read state the deletion changed) causes exactly one follow-up cleanup for that shard once the running one
     * completes. Several such deletions collapse into that single follow-up, and the follow-up itself schedules
     * nothing more.
     */
    public void testDeletionDuringRunningCleanupSchedulesOneFollowUpPass() throws Exception {
        IndexId indexId = new IndexId("deleted-idx", UUIDs.randomBase64UUID());
        String indexUUID = UUIDs.randomBase64UUID();
        SnapshotId snap1 = new SnapshotId("snap-1", UUIDs.randomBase64UUID());
        SnapshotId snap2 = new SnapshotId("snap-2", UUIDs.randomBase64UUID());
        RepositoryData repoData = repoDataWithRemoteStoreIndex(indexId, indexUUID, snap1, snap2);
        RemoteSegmentStoreDirectoryFactory factory = segmentDirectoryFactory();

        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap1), indexId.getId(), repoData, factory, false);
        List<Runnable> topLevel = new ArrayList<>(submittedToRemotePurge);
        submittedToRemotePurge.clear();
        // Start only the translog tasks: each hands its listing to the pool and is now "running" until it completes.
        topLevel.stream().filter(r -> ((RemoteStoreShardCleanupTask) r).getShardIdentifier().endsWith("/translog")).forEach(Runnable::run);
        assertEquals(0, wrappedTasksQueued(RemoteStoreShardCleanupTask.Kind.TRANSLOG));

        // Two deletions arrive while they run: nothing is queued now ...
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap2), indexId.getId(), repoData, factory, false);
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap2), indexId.getId(), repoData, factory, false);
        assertEquals(0, wrappedTasksQueued(RemoteStoreShardCleanupTask.Kind.TRANSLOG));
        // (segment tasks were never started here, so their slots are still simply queued: no new segment tasks either)
        assertEquals(0, wrappedTasksQueued(RemoteStoreShardCleanupTask.Kind.SEGMENT));

        // ... but when the running translog cleanups complete, exactly one follow-up per shard is submitted.
        drainNonWrappedTasks();
        assertEquals(SHARDS, wrappedTasksQueued(RemoteStoreShardCleanupTask.Kind.TRANSLOG));

        // The follow-up runs to completion with no further deletions and releases the slot.
        runQueuedTasksToCompletion();
        for (int i = 0; i < SHARDS; i++) {
            ShardId shard = new ShardId(new Index(indexId.getName(), indexUUID), i);
            assertTrue(RemoteStoreShardCleanupTask.tryMarkPending(indexUUID, shard, RemoteStoreShardCleanupTask.Kind.TRANSLOG));
        }
    }

    /**
     * Coalescing is turned on while tasks queued without it are still waiting. The older tasks own no slot and must
     * not release the slot of the newer, coalesced task when they finish; the newer task releases it itself.
     */
    public void testEnablingCoalescingWhileUncoalescedTasksAreQueued() throws Exception {
        IndexId indexId = new IndexId("deleted-idx", UUIDs.randomBase64UUID());
        String indexUUID = UUIDs.randomBase64UUID();
        SnapshotId snap1 = new SnapshotId("snap-1", UUIDs.randomBase64UUID());
        SnapshotId snap2 = new SnapshotId("snap-2", UUIDs.randomBase64UUID());
        RepositoryData repoData = repoDataWithRemoteStoreIndex(indexId, indexUUID, snap1, snap2);
        RemoteSegmentStoreDirectoryFactory factory = segmentDirectoryFactory();

        setCoalesceEnabled(false);
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap1), indexId.getId(), repoData, factory, false);
        List<Runnable> uncoalesced = new ArrayList<>(submittedToRemotePurge);
        submittedToRemotePurge.clear();
        assertEquals(SHARDS * 2, uncoalesced.size());

        setCoalesceEnabled(true);
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap2), indexId.getId(), repoData, factory, false);
        List<Runnable> coalesced = new ArrayList<>(submittedToRemotePurge);
        submittedToRemotePurge.clear();
        assertEquals("the uncoalesced tasks hold no slot, so a full set is queued", SHARDS * 2, coalesced.size());
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap2), indexId.getId(), repoData, factory, false);
        assertEquals("from now on duplicates are coalesced", 0, cleanupTasksQueued());

        // The older tasks finish first. They must leave the newer tasks' slots alone.
        for (Runnable r : uncoalesced) {
            r.run();
        }
        runQueuedTasksToCompletion();
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap2), indexId.getId(), repoData, factory, false);
        assertEquals("slots are still held by the coalesced tasks", 0, cleanupTasksQueued());

        // The newer tasks finish and release their own slots.
        for (Runnable r : coalesced) {
            r.run();
        }
        runQueuedTasksToCompletion();
        repository.cleanRemoteStoreDirectoryIfNeeded(Collections.singletonList(snap2), indexId.getId(), repoData, factory, false);
        assertEquals(SHARDS * 2, cleanupTasksQueued());
    }

    /**
     * When the last snapshots referencing an index are deleted in one request, force clean is still submitted once
     * per shard, not once per deleted snapshot.
     */
    public void testForceCleanIsSubmittedOncePerShardWhenSeveralDeletedSnapshotsReferenceTheIndex() throws Exception {
        IndexId indexId = new IndexId("deleted-idx", UUIDs.randomBase64UUID());
        String indexUUID = UUIDs.randomBase64UUID();
        SnapshotId snap1 = new SnapshotId("snap-1", UUIDs.randomBase64UUID());
        SnapshotId snap2 = new SnapshotId("snap-2", UUIDs.randomBase64UUID());
        RepositoryData repoData = repoDataWithRemoteStoreIndex(indexId, indexUUID, snap1, snap2);
        RemoteSegmentStoreDirectoryFactory factory = segmentDirectoryFactory();

        repository.cleanRemoteStoreDirectoryIfNeeded(List.of(snap1, snap2), indexId.getId(), repoData, factory, true);
        assertEquals(SHARDS * 2, cleanupTasksQueued());
        assertTrue(submittedToRemotePurge.stream().noneMatch(r -> r instanceof RemoteStoreShardCleanupTask));
    }

    public void testRetryAfterTranslogDeletionFails() throws Exception {
        IndexMetadata metadata = remoteIndexMetadata("deleted-idx", UUIDs.randomBase64UUID());
        ShardId shard = new ShardId(metadata.getIndex(), 0);
        Path shardRoot = environment.repoFiles()[0].resolve(metadata.getIndexUUID()).resolve("0");
        Path segment = shardRoot.resolve("segments/data/segment");
        Path translog = shardRoot.resolve("translog/data/1/translog-1.tlog");
        Files.createDirectories(segment.getParent());
        Files.createDirectories(translog.getParent());
        Files.createFile(segment);
        Files.createFile(translog);
        RemoteSegmentStoreDirectoryFactory factory = segmentDirectoryFactory();

        PlainActionFuture<Void> first = PlainActionFuture.newFuture();
        repository.deleteRemoteShard(factory, metadata, shard, first);
        assertEquals(2, submittedToRemotePurge.size());
        submittedToRemotePurge.remove(0).run();
        assertFalse(Files.exists(segment));
        assertFalse(first.isDone());
        recordingExecutor.rejectWith = new OpenSearchRejectedExecutionException("translog deletion rejected", false);
        drainNonWrappedTasks();
        assertTrue(first.isDone());
        assertTrue(expectThrows(ExecutionException.class, first::get).getCause() instanceof OpenSearchRejectedExecutionException);
        assertTrue(Files.exists(translog));

        recordingExecutor.rejectWith = null;
        PlainActionFuture<Void> retry = PlainActionFuture.newFuture();
        repository.deleteRemoteShard(factory, metadata, shard, retry);
        drainNonWrappedTasks();
        assertTrue(retry.isDone());
        retry.get();
        assertFalse(Files.exists(translog));
    }

    private void setCoalesceEnabled(boolean enabled) {
        clusterService.getClusterSettings()
            .applySettings(
                Settings.builder().put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_SNAPSHOT_CLEANUP_COALESCE_ENABLED.getKey(), enabled).build()
            );
    }

    /**
     * Runs the work that cleanup tasks fanned out to the pool (listings, deletes), repeatedly, without running any
     * {@link RemoteStoreShardCleanupTask} that gets submitted meanwhile. Leaves only wrapped tasks in the recorded list.
     */
    private void drainNonWrappedTasks() {
        while (submittedToRemotePurge.stream().anyMatch(r -> (r instanceof RemoteStoreShardCleanupTask) == false)) {
            List<Runnable> wave = new ArrayList<>(submittedToRemotePurge);
            submittedToRemotePurge.clear();
            for (Runnable r : wave) {
                if (r instanceof RemoteStoreShardCleanupTask) {
                    submittedToRemotePurge.add(r);
                } else {
                    r.run();
                }
            }
        }
    }

    /**
     * Runs everything handed to the recording {@code remote_purge} executor, including the work those tasks hand to
     * it in turn, until nothing new is submitted. Leaves the recorded list empty.
     */
    private void runQueuedTasksToCompletion() {
        while (submittedToRemotePurge.isEmpty() == false) {
            List<Runnable> wave = new ArrayList<>(submittedToRemotePurge);
            submittedToRemotePurge.clear();
            for (Runnable r : wave) {
                r.run();
            }
        }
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
        setCoalesceEnabled(false);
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

        repository.cleanRemoteStoreDirectoryIfNeeded(
            Collections.singletonList(snap1),
            indexId.getId(),
            repoData,
            segmentDirectoryFactory(),
            false
        );
        assertEquals(SHARDS * 2, cleanupTasksQueued());
        assertEquals("nothing is built while tasks only sit in the queue", 0, translogManagerConstructions.get());

        List<RemoteStoreShardCleanupTask> translogTasks = submittedToRemotePurge.stream()
            .filter(r -> r instanceof RemoteStoreShardCleanupTask)
            .map(r -> (RemoteStoreShardCleanupTask) r)
            .filter(task -> task.getShardIdentifier().endsWith("/translog"))
            .collect(Collectors.toList());
        assertEquals(SHARDS, translogTasks.size());

        translogTasks.get(0).run();
        assertEquals("the manager is built exactly once, when the task runs", 1, translogManagerConstructions.get());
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

    /** Number of recorded {@link RemoteStoreShardCleanupTask}s of the given kind. */
    private long wrappedTasksQueued(RemoteStoreShardCleanupTask.Kind kind) {
        return submittedToRemotePurge.stream()
            .filter(r -> r instanceof RemoteStoreShardCleanupTask)
            .map(r -> (RemoteStoreShardCleanupTask) r)
            .filter(t -> t.getShardIdentifier().endsWith("/translog") == (kind == RemoteStoreShardCleanupTask.Kind.TRANSLOG))
            .count();
    }

    private IndexMetadata remoteIndexMetadata(String name, String indexUUID) {
        return IndexMetadata.builder(name)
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
    }

    private RepositoryData repoDataWithRemoteStoreIndex(IndexId indexId, String indexUUID, SnapshotId... snapshots) throws Exception {
        IndexMetadata indexMetadata = remoteIndexMetadata(indexId.getName(), indexUUID);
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
