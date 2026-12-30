/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.translog;

import org.apache.logging.log4j.message.ParameterizedMessage;
import org.apache.lucene.backward_codecs.store.EndiannessReverserUtil;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.ByteArrayDataOutput;
import org.apache.lucene.store.DataOutput;
import org.apache.lucene.tests.mockfile.FilterFileChannel;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.opensearch.OpenSearchException;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.RepositoryMetadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.blobstore.BlobContainer;
import org.opensearch.common.blobstore.BlobMetadata;
import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.BlobStore;
import org.opensearch.common.blobstore.VersionedBlob;
import org.opensearch.common.blobstore.fs.FsBlobContainer;
import org.opensearch.common.blobstore.fs.FsBlobStore;
import org.opensearch.common.bytes.ReleasableBytesReference;
import org.opensearch.common.io.Channels;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.lease.Releasables;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.AbstractRunnable;
import org.opensearch.common.util.concurrent.ConcurrentCollections;
import org.opensearch.common.util.io.IOUtils;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.unit.ByteSizeUnit;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.util.FileSystemUtils;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.env.Environment;
import org.opensearch.env.TestEnvironment;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.engine.MissingHistoryOperationsException;
import org.opensearch.index.remote.RemoteStoreEnums;
import org.opensearch.index.remote.RemoteStorePathStrategy;
import org.opensearch.index.remote.RemoteTranslogTransferTracker;
import org.opensearch.index.seqno.LocalCheckpointTracker;
import org.opensearch.index.seqno.LocalCheckpointTrackerTests;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.index.translog.transfer.BlobStoreTransferService;
import org.opensearch.index.translog.transfer.FileTransferTracker;
import org.opensearch.index.translog.transfer.RemoteStoreFence;
import org.opensearch.index.translog.transfer.TranslogFencedException;
import org.opensearch.index.translog.transfer.TranslogTransferManager;
import org.opensearch.index.translog.transfer.TranslogTransferMetadata;
import org.opensearch.index.translog.transfer.TranslogUploadFailedException;
import org.opensearch.indices.DefaultRemoteStoreSettings;
import org.opensearch.indices.recovery.RecoverySettings;
import org.opensearch.indices.replication.common.ReplicationType;
import org.opensearch.repositories.blobstore.BlobStoreRepository;
import org.opensearch.repositories.blobstore.BlobStoreTestUtil;
import org.opensearch.repositories.fs.FsRepository;
import org.opensearch.test.IndexSettingsModule;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.io.Closeable;
import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongConsumer;
import java.util.stream.Collectors;
import java.util.zip.CRC32;
import java.util.zip.CheckedInputStream;

import org.mockito.Mockito;

import static org.opensearch.common.util.BigArrays.NON_RECYCLING_INSTANCE;
import static org.opensearch.index.IndexSettings.INDEX_REMOTE_TRANSLOG_KEEP_EXTRA_GEN_SETTING;
import static org.opensearch.index.remote.RemoteStoreEnums.DataCategory.TRANSLOG;
import static org.opensearch.index.translog.SnapshotMatchers.containsOperationsInAnyOrder;
import static org.opensearch.index.translog.TranslogDeletionPolicies.createTranslogDeletionPolicy;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@LuceneTestCase.SuppressFileSystems("ExtrasFS")
public class RemoteFsTranslogTests extends OpenSearchTestCase {

    protected final ShardId shardId = new ShardId("index", "_na_", 1);

    protected RemoteFsTranslog translog;
    protected AtomicLong globalCheckpoint;
    protected Path translogDir;
    // A default primary term is used by translog instances created in this test.
    protected final AtomicLong primaryTerm = new AtomicLong();
    protected final AtomicBoolean primaryMode = new AtomicBoolean(true);
    private final AtomicReference<LongConsumer> persistedSeqNoConsumer = new AtomicReference<>();
    protected ThreadPool threadPool;
    protected final static String METADATA_DIR = "metadata";
    protected final static String DATA_DIR = "data";
    AtomicInteger writeCalls = new AtomicInteger();
    BlobStoreRepository repository;

    BlobStoreTransferService blobStoreTransferService;

    TestTranslog.FailSwitch fail;

    TestTranslog.SlowDownWriteSwitch slowDown;

    protected final AtomicBoolean blockUpload = new AtomicBoolean();
    protected volatile CountDownLatch blockedUploadStarted = new CountDownLatch(1);
    protected volatile CountDownLatch releaseBlockedUpload = new CountDownLatch(1);

    protected LongConsumer getPersistedSeqNoConsumer() {
        return seqNo -> {
            final LongConsumer consumer = persistedSeqNoConsumer.get();
            if (consumer != null) {
                consumer.accept(seqNo);
            }
        };
    }

    @Override
    @Before
    public void setUp() throws Exception {
        super.setUp();
        primaryTerm.set(randomLongBetween(1, Integer.MAX_VALUE));
        blockUpload.set(false);
        blockedUploadStarted = new CountDownLatch(1);
        releaseBlockedUpload = new CountDownLatch(1);
        // if a previous test failed we clean up things here
        translogDir = createTempDir();
        translog = create(translogDir);
    }

    @Override
    @After
    public void tearDown() throws Exception {
        try {
            translog.getDeletionPolicy().assertNoOpenTranslogRefs();
            translog.close();
        } finally {
            super.tearDown();
            terminate(threadPool);
        }
    }

    protected RemoteFsTranslog create(Path path) throws IOException {
        final String translogUUID = Translog.createEmptyTranslog(path, SequenceNumbers.NO_OPS_PERFORMED, shardId, primaryTerm.get());
        return create(path, createRepository(), translogUUID, 0, false);
    }

    private RemoteFsTranslog create(
        Path path,
        BlobStoreRepository repository,
        String translogUUID,
        int extraGenToKeep,
        boolean isServerSideEncryptionEnabled
    ) throws IOException {
        this.repository = repository;
        globalCheckpoint = new AtomicLong(SequenceNumbers.NO_OPS_PERFORMED);
        final TranslogConfig translogConfig = getTranslogConfig(path, extraGenToKeep);
        final TranslogDeletionPolicy deletionPolicy = createTranslogDeletionPolicy(translogConfig.getIndexSettings());
        threadPool = new TestThreadPool(getClass().getName());
        blobStoreTransferService = new BlobStoreTransferService(repository.blobStore(), threadPool);
        return createTranslogInstance(translogConfig, translogUUID, deletionPolicy, isServerSideEncryptionEnabled);
    }

    protected RemoteFsTranslog createTranslogInstance(
        TranslogConfig translogConfig,
        String translogUUID,
        TranslogDeletionPolicy deletionPolicy,
        boolean isServerSideEncryptionEnabled
    ) throws IOException {
        return new RemoteFsTranslog(
            translogConfig,
            translogUUID,
            deletionPolicy,
            () -> globalCheckpoint.get(),
            primaryTerm::get,
            getPersistedSeqNoConsumer(),
            repository,
            threadPool,
            primaryMode::get,
            new RemoteTranslogTransferTracker(shardId, 10),
            DefaultRemoteStoreSettings.INSTANCE,
            TranslogOperationHelper.DEFAULT,
            null,
            isServerSideEncryptionEnabled
        ) {
            @Override
            protected boolean upload(long primaryTerm, long generation, long maxSeqNo) throws IOException {
                if (blockUpload.get()) {
                    blockedUploadStarted.countDown();
                    try {
                        if (releaseBlockedUpload.await(30, TimeUnit.SECONDS) == false) {
                            throw new IOException("timed out waiting to release blocked test upload");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException("interrupted while waiting to release blocked test upload", e);
                    }
                }
                return super.upload(primaryTerm, generation, maxSeqNo);
            }
        };
    }

    private RemoteFsTranslog create(Path path, BlobStoreRepository repository, String translogUUID, boolean isServerSideEncryptionEnabled)
        throws IOException {
        return create(path, repository, translogUUID, 0, isServerSideEncryptionEnabled);
    }

    private TranslogConfig getTranslogConfig(final Path path) {
        return getTranslogConfig(path, 0);
    }

    private TranslogConfig getTranslogConfig(final Path path, int gensToKeep) {
        final Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, org.opensearch.Version.CURRENT)
            // only randomize between nog age retention and a long one, so failures will have a chance of reproducing
            .put(IndexSettings.INDEX_TRANSLOG_RETENTION_AGE_SETTING.getKey(), randomBoolean() ? "-1ms" : "1h")
            .put(IndexSettings.INDEX_TRANSLOG_RETENTION_SIZE_SETTING.getKey(), randomIntBetween(-1, 2048) + "b")
            .put(IndexMetadata.SETTING_REPLICATION_TYPE, ReplicationType.SEGMENT)
            .put(IndexMetadata.SETTING_REMOTE_STORE_ENABLED, true)
            .put(INDEX_REMOTE_TRANSLOG_KEEP_EXTRA_GEN_SETTING.getKey(), gensToKeep)
            .build();
        return getTranslogConfig(path, settings);
    }

    private TranslogConfig getTranslogConfig(final Path path, final Settings settings) {
        return getTranslogConfig(path, settings, "");
    }

    private TranslogConfig getTranslogConfig(final Path path, final Settings settings, final String nodeId) {
        final ByteSizeValue bufferSize = randomFrom(
            TranslogConfig.DEFAULT_BUFFER_SIZE,
            new ByteSizeValue(8, ByteSizeUnit.KB),
            new ByteSizeValue(10 + randomInt(128 * 1024), ByteSizeUnit.BYTES)
        );
        // To simulate that the node is remote backed
        Settings nodeSettings = Settings.builder().put("node.attr.remote_store.translog.repository", "my-repo-1").build();
        final IndexSettings indexSettings = IndexSettingsModule.newIndexSettings(shardId.getIndex(), settings, nodeSettings);
        return new TranslogConfig(shardId, path, indexSettings, NON_RECYCLING_INSTANCE, bufferSize, nodeId, allocationIdOf(nodeId), false);
    }

    /** Allocation ids in these tests are derived from the node id so both identities stay legible in assertions. */
    private static String allocationIdOf(String nodeId) {
        return nodeId.isEmpty() ? "" : nodeId + "-alloc";
    }

    private BlobStoreRepository createRepository() {
        Settings settings = Settings.builder().put("location", randomAlphaOfLength(10)).build();
        RepositoryMetadata repositoryMetadata = new RepositoryMetadata(randomAlphaOfLength(10), FsRepository.TYPE, settings);
        final ClusterService clusterService = BlobStoreTestUtil.mockClusterService(repositoryMetadata);
        fail = new TestTranslog.FailSwitch();
        fail.failNever();
        slowDown = new TestTranslog.SlowDownWriteSwitch();
        final FsRepository repository = new ThrowingBlobRepository(
            repositoryMetadata,
            createEnvironment(),
            xContentRegistry(),
            clusterService,
            new RecoverySettings(Settings.EMPTY, new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)),
            fail,
            slowDown
        ) {
            @Override
            protected void assertSnapshotOrGenericThread() {
                // eliminate thread name check as we create repo manually
            }
        };
        clusterService.addStateApplier(event -> repository.updateState(event.state()));
        // Apply state once to initialize repo properly like RepositoriesService would
        repository.updateState(clusterService.state());
        repository.start();
        return repository;
    }

    /** Create a {@link Environment} with random path.home and path.repo **/
    private Environment createEnvironment() {
        Path home = createTempDir();
        return TestEnvironment.newEnvironment(
            Settings.builder()
                .put(Environment.PATH_HOME_SETTING.getKey(), home.toAbsolutePath())
                .put(Environment.PATH_REPO_SETTING.getKey(), home.resolve("repo").toAbsolutePath())
                .build()
        );
    }

    public void testBatchedAddAndRemoteSync() throws IOException {
        List<Translog.Operation> operations = List.of(
            new Translog.Index("1", 0L, primaryTerm.get(), new byte[] { 1 }),
            new Translog.Index("2", 1L, primaryTerm.get(), new byte[] { 2 }),
            new Translog.Index("3", 2L, primaryTerm.get(), new byte[] { 3 })
        );

        Translog.Location[] locations = translog.add(operations);

        assertThat(locations.length, equalTo(operations.size()));
        assertTrue(locations[0].compareTo(locations[1]) < 0);
        assertTrue(locations[1].compareTo(locations[2]) < 0);
        assertThat(translog.totalOperations(), equalTo(operations.size()));
        assertTrue(translog.ensureSynced(locations[locations.length - 1]));
    }

    private Translog.Location addToTranslogAndList(Translog translog, List<Translog.Operation> list, Translog.Operation op)
        throws IOException {
        Translog.Location loc = translog.add(op);
        Random random = random();
        if (random.nextBoolean()) {
            translog.ensureSynced(loc);
        }
        list.add(op);
        return loc;
    }

    protected Translog.Location addToTranslogAndListAndUpload(Translog translog, List<Translog.Operation> list, Translog.Operation op)
        throws IOException {
        Translog.Location loc = translog.add(op);
        translog.ensureSynced(loc);
        list.add(op);
        return loc;
    }

    private static void assertUploadStatsNoFailures(RemoteTranslogTransferTracker statsTracker) {
        assertTrue(statsTracker.getUploadBytesStarted() > 0);
        assertTrue(statsTracker.getTotalUploadsStarted() > 0);
        assertEquals(0, statsTracker.getUploadBytesFailed());
        assertEquals(0, statsTracker.getTotalUploadsFailed());
        assertTrue(statsTracker.getUploadBytesSucceeded() > 0);
        assertTrue(statsTracker.getTotalUploadsSucceeded() > 0);
        assertTrue(statsTracker.getLastSuccessfulUploadTimestamp() > 0);
    }

    private static void assertUploadStatsNoUploads(RemoteTranslogTransferTracker statsTracker) {
        assertEquals(0, statsTracker.getUploadBytesStarted());
        assertEquals(0, statsTracker.getUploadBytesFailed());
        assertEquals(0, statsTracker.getUploadBytesSucceeded());
        assertEquals(0, statsTracker.getTotalUploadsStarted());
        assertEquals(0, statsTracker.getTotalUploadsFailed());
        assertEquals(0, statsTracker.getTotalUploadsSucceeded());
        assertEquals(0, statsTracker.getTotalUploadTimeInMillis());
        assertEquals(0, statsTracker.getLastSuccessfulUploadTimestamp());
    }

    private static void assertDownloadStatsPopulated(RemoteTranslogTransferTracker statsTracker) {
        assertTrue(statsTracker.getDownloadBytesSucceeded() > 0);
        assertTrue(statsTracker.getTotalDownloadsSucceeded() > 0);
        // TODO: Need to simulate a delay for this assertion to avoid flakiness
        // assertTrue(statsTracker.getTotalDownloadTimeInMillis() > 0);
        assertTrue(statsTracker.getLastSuccessfulDownloadTimestamp() > 0);
    }

    private static void assertDownloadStatsNoDownloads(RemoteTranslogTransferTracker statsTracker) {
        assertEquals(0, statsTracker.getDownloadBytesSucceeded());
        assertEquals(0, statsTracker.getTotalDownloadsSucceeded());
        assertEquals(0, statsTracker.getTotalDownloadTimeInMillis());
        assertEquals(0, statsTracker.getLastSuccessfulDownloadTimestamp());
    }

    public void testUploadWithPrimaryModeFalse() {
        // Test setup
        primaryMode.set(false);

        // Validate
        assertTrue(translog.syncNeeded());
        assertFalse(primaryMode.get());
        try {
            translog.sync();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        assertTrue(translog.syncNeeded());
        RemoteTranslogTransferTracker statsTracker = translog.getRemoteTranslogTracker();
        assertUploadStatsNoUploads(statsTracker);
        assertDownloadStatsNoDownloads(statsTracker);
    }

    public void testUploadWithPrimaryModeTrue() {
        // Validate
        assertTrue(translog.syncNeeded());
        assertTrue(primaryMode.get());
        try {
            translog.sync();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        assertFalse(translog.syncNeeded());
        RemoteTranslogTransferTracker statsTracker = translog.getRemoteTranslogTracker();
        assertUploadStatsNoFailures(statsTracker);
        assertDownloadStatsNoDownloads(statsTracker);
    }

    public void testSimpleOperations() throws IOException {
        ArrayList<Translog.Operation> ops = new ArrayList<>();
        try (Translog.Snapshot snapshot = translog.newSnapshot()) {
            assertThat(snapshot, SnapshotMatchers.size(0));
        }

        addToTranslogAndList(translog, ops, new Translog.Index("1", 0, primaryTerm.get(), new byte[] { 1 }));
        try (Translog.Snapshot snapshot = translog.newSnapshot()) {
            assertThat(snapshot, SnapshotMatchers.equalsTo(ops));
            assertThat(snapshot.totalOperations(), equalTo(ops.size()));
        }

        addToTranslogAndList(translog, ops, new Translog.Delete("2", 1, primaryTerm.get()));
        try (Translog.Snapshot snapshot = translog.newSnapshot()) {
            assertThat(snapshot.totalOperations(), equalTo(ops.size()));
            assertThat(snapshot, containsOperationsInAnyOrder(ops));
        }

        final long seqNo = randomLongBetween(0, Integer.MAX_VALUE);
        final String reason = randomAlphaOfLength(16);
        final long noopTerm = randomLongBetween(1, primaryTerm.get());
        addToTranslogAndList(translog, ops, new Translog.NoOp(seqNo, noopTerm, reason));

        try (Translog.Snapshot snapshot = translog.newSnapshot()) {
            assertThat(snapshot, containsOperationsInAnyOrder(ops));
            assertThat(snapshot.totalOperations(), equalTo(ops.size()));
        }

        try (Translog.Snapshot snapshot = translog.newSnapshot(seqNo + 1, randomLongBetween(seqNo + 1, Long.MAX_VALUE))) {
            assertThat(snapshot, SnapshotMatchers.size(0));
            assertThat(snapshot.totalOperations(), equalTo(0));
        }

    }

    protected TranslogConfig getConfig(int gensToKeep) {
        Path tempDir = createTempDir();
        final TranslogConfig temp = getTranslogConfig(tempDir, gensToKeep);
        final TranslogConfig config = new TranslogConfig(
            temp.getShardId(),
            temp.getTranslogPath(),
            temp.getIndexSettings(),
            temp.getBigArrays(),
            new ByteSizeValue(1, ByteSizeUnit.KB),
            "",
            false
        );
        return config;
    }

    protected ChannelFactory getChannelFactory() {
        writeCalls = new AtomicInteger();
        final ChannelFactory channelFactory = (file, openOption) -> {
            FileChannel delegate = FileChannel.open(file, openOption);
            boolean success = false;
            try {
                // don't do partial writes for checkpoints we rely on the fact that the bytes are written as an atomic operation
                final boolean isCkpFile = file.getFileName().toString().endsWith(".ckp");

                final FileChannel channel;
                if (isCkpFile) {
                    channel = delegate;
                } else {
                    channel = new FilterFileChannel(delegate) {

                        @Override
                        public int write(ByteBuffer src) throws IOException {
                            writeCalls.incrementAndGet();
                            return super.write(src);
                        }
                    };
                }
                success = true;
                return channel;
            } finally {
                if (success == false) {
                    IOUtils.closeWhileHandlingException(delegate);
                }
            }
        };
        return channelFactory;
    }

    public void testExtraGenToKeep() throws Exception {
        TranslogConfig config = getConfig(1);
        ChannelFactory channelFactory = getChannelFactory();
        final Set<Long> persistedSeqNos = new HashSet<>();
        String translogUUID = Translog.createEmptyTranslog(
            config.getTranslogPath(),
            SequenceNumbers.NO_OPS_PERFORMED,
            shardId,
            channelFactory,
            primaryTerm.get()
        );
        TranslogDeletionPolicy deletionPolicy = createTranslogDeletionPolicy(config.getIndexSettings());
        ArrayList<Translog.Operation> ops = new ArrayList<>();
        try (
            RemoteFsTranslog translog = new RemoteFsTranslog(
                config,
                translogUUID,
                deletionPolicy,
                () -> SequenceNumbers.NO_OPS_PERFORMED,
                primaryTerm::get,
                persistedSeqNos::add,
                repository,
                threadPool,
                () -> Boolean.TRUE,
                new RemoteTranslogTransferTracker(shardId, 10),
                DefaultRemoteStoreSettings.INSTANCE,
                TranslogOperationHelper.DEFAULT,
                null,
                false
            )
        ) {
            addToTranslogAndListAndUpload(translog, ops, new Translog.Index("1", 0, primaryTerm.get(), new byte[] { 1 }));

            addToTranslogAndListAndUpload(translog, ops, new Translog.Index("2", 1, primaryTerm.get(), new byte[] { 1 }));

            addToTranslogAndListAndUpload(translog, ops, new Translog.Index("3", 2, primaryTerm.get(), new byte[] { 1 }));

            // expose the new checkpoint (simulating a commit), before we trim the translog
            translog.setMinSeqNoToKeep(2);

            // Trims from local
            translog.trimUnreferencedReaders();
            assertBusy(() -> assertTrue(translog.isRemoteGenerationDeletionPermitsAvailable()));

            addToTranslogAndListAndUpload(translog, ops, new Translog.Index("4", 3, primaryTerm.get(), new byte[] { 1 }));

            // Trims from remote now
            translog.trimUnreferencedReaders();
            assertBusy(() -> assertTrue(translog.isRemoteGenerationDeletionPermitsAvailable()));
            assertEquals(
                6,
                blobStoreTransferService.listAll(getTranslogDirectory().add(DATA_DIR).add(String.valueOf(primaryTerm.get()))).size()
            );
        }

    }

    public void testReadLocation() throws IOException {
        ArrayList<Translog.Operation> ops = new ArrayList<>();
        ArrayList<Translog.Location> locs = new ArrayList<>();
        locs.add(addToTranslogAndList(translog, ops, new Translog.Index("1", 0, primaryTerm.get(), new byte[] { 1 })));
        locs.add(addToTranslogAndList(translog, ops, new Translog.Index("2", 1, primaryTerm.get(), new byte[] { 1 })));
        locs.add(addToTranslogAndList(translog, ops, new Translog.Index("3", 2, primaryTerm.get(), new byte[] { 1 })));
        translog.sync();
        int i = 0;
        for (Translog.Operation op : ops) {
            assertEquals(op, translog.readOperation(locs.get(i++)));
        }
        assertNull(translog.readOperation(new Translog.Location(100, 0, 0)));
        RemoteTranslogTransferTracker statsTracker = translog.getRemoteTranslogTracker();
        assertUploadStatsNoFailures(statsTracker);
        assertDownloadStatsNoDownloads(statsTracker);
    }

    public void testReadLocationDownload() throws IOException {
        ArrayList<Translog.Operation> ops = new ArrayList<>();
        ArrayList<Translog.Location> locs = new ArrayList<>();
        locs.add(addToTranslogAndListAndUpload(translog, ops, new Translog.Index("1", 0, primaryTerm.get(), new byte[] { 1 })));
        locs.add(addToTranslogAndListAndUpload(translog, ops, new Translog.Index("2", 1, primaryTerm.get(), new byte[] { 1 })));
        locs.add(addToTranslogAndListAndUpload(translog, ops, new Translog.Index("3", 2, primaryTerm.get(), new byte[] { 1 })));

        translog.sync();
        int i = 0;
        for (Translog.Operation op : ops) {
            assertEquals(op, translog.readOperation(locs.get(i++)));
        }

        RemoteTranslogTransferTracker statsTracker = translog.getRemoteTranslogTracker();
        assertUploadStatsNoFailures(statsTracker);
        assertDownloadStatsNoDownloads(statsTracker);

        String translogUUID = translog.translogUUID;
        try {
            translog.getDeletionPolicy().assertNoOpenTranslogRefs();
            translog.close();
        } finally {
            terminate(threadPool);
        }

        // Delete translog files to test download flow
        for (Path file : FileSystemUtils.files(translogDir)) {
            Files.delete(file);
        }

        // Creating RemoteFsTranslog with the same location
        RemoteFsTranslog newTranslog = create(translogDir, repository, translogUUID, false);
        i = 0;
        for (Translog.Operation op : ops) {
            assertEquals(op, newTranslog.readOperation(locs.get(i++)));
        }

        statsTracker = newTranslog.getRemoteTranslogTracker();
        assertUploadStatsNoUploads(statsTracker);
        assertDownloadStatsPopulated(statsTracker);

        try {
            newTranslog.close();
        } catch (Exception e) {
            // Ignoring this exception for now. Once the download flow populates FileTracker,
            // we can remove this try-catch block
        }
    }

    public void testSnapshotWithNewTranslog() throws IOException {
        List<Closeable> toClose = new ArrayList<>();
        try {
            ArrayList<Translog.Operation> ops = new ArrayList<>();
            Translog.Snapshot snapshot = translog.newSnapshot();
            toClose.add(snapshot);
            assertThat(snapshot, SnapshotMatchers.size(0));

            addToTranslogAndList(translog, ops, new Translog.Index("1", 0, primaryTerm.get(), new byte[] { 1 }));
            Translog.Snapshot snapshot1 = translog.newSnapshot();
            toClose.add(snapshot1);

            addToTranslogAndList(translog, ops, new Translog.Index("2", 1, primaryTerm.get(), new byte[] { 2 }));

            assertThat(snapshot1, SnapshotMatchers.equalsTo(ops.get(0)));

            translog.rollGeneration();
            addToTranslogAndList(translog, ops, new Translog.Index("3", 2, primaryTerm.get(), new byte[] { 3 }));

            Translog.Snapshot snapshot2 = translog.newSnapshot();
            toClose.add(snapshot2);
            translog.getDeletionPolicy().setLocalCheckpointOfSafeCommit(2);
            assertThat(snapshot2, containsOperationsInAnyOrder(ops));
            assertThat(snapshot2.totalOperations(), equalTo(ops.size()));
        } finally {
            IOUtils.closeWhileHandlingException(toClose);
        }
    }

    public void testSnapshotOnClosedTranslog() throws IOException {
        assertTrue(Files.exists(translogDir.resolve(Translog.getFilename(1))));
        translog.add(new Translog.Index("1", 0, primaryTerm.get(), new byte[] { 1 }));
        translog.close();
        AlreadyClosedException ex = expectThrows(AlreadyClosedException.class, () -> translog.newSnapshot());
        assertEquals(ex.getMessage(), "translog is already closed");
    }

    public void testRangeSnapshot() throws Exception {
        long minSeqNo = SequenceNumbers.NO_OPS_PERFORMED;
        long maxSeqNo = SequenceNumbers.NO_OPS_PERFORMED;
        final int generations = between(2, 20);
        Map<Long, List<Translog.Operation>> operationsByGen = new HashMap<>();
        for (int gen = 0; gen < generations; gen++) {
            Set<Long> seqNos = new HashSet<>();
            int numOps = randomIntBetween(1, 100);
            for (int i = 0; i < numOps; i++) {
                final long seqNo = randomValueOtherThanMany(seqNos::contains, () -> randomLongBetween(0, 1000));
                minSeqNo = SequenceNumbers.min(minSeqNo, seqNo);
                maxSeqNo = SequenceNumbers.max(maxSeqNo, seqNo);
                seqNos.add(seqNo);
            }
            List<Translog.Operation> ops = new ArrayList<>(seqNos.size());
            for (long seqNo : seqNos) {
                Translog.Index op = new Translog.Index(randomAlphaOfLength(10), seqNo, primaryTerm.get(), new byte[] { randomByte() });
                translog.add(op);
                ops.add(op);
            }
            operationsByGen.put(translog.currentFileGeneration(), ops);
            translog.rollGeneration();
            if (rarely()) {
                translog.rollGeneration(); // empty generation
            }
        }

        if (minSeqNo > 0) {
            long fromSeqNo = randomLongBetween(0, minSeqNo - 1);
            long toSeqNo = randomLongBetween(fromSeqNo, minSeqNo - 1);
            try (Translog.Snapshot snapshot = translog.newSnapshot(fromSeqNo, toSeqNo)) {
                assertThat(snapshot.totalOperations(), equalTo(0));
                assertNull(snapshot.next());
            }
        }

        long fromSeqNo = randomLongBetween(maxSeqNo + 1, Long.MAX_VALUE);
        long toSeqNo = randomLongBetween(fromSeqNo, Long.MAX_VALUE);
        try (Translog.Snapshot snapshot = translog.newSnapshot(fromSeqNo, toSeqNo)) {
            assertThat(snapshot.totalOperations(), equalTo(0));
            assertNull(snapshot.next());
        }

        fromSeqNo = randomLongBetween(0, 2000);
        toSeqNo = randomLongBetween(fromSeqNo, 2000);
        try (Translog.Snapshot snapshot = translog.newSnapshot(fromSeqNo, toSeqNo)) {
            Set<Long> seenSeqNos = new HashSet<>();
            List<Translog.Operation> expectedOps = new ArrayList<>();
            for (long gen = translog.currentFileGeneration(); gen > 0; gen--) {
                for (Translog.Operation op : operationsByGen.getOrDefault(gen, Collections.emptyList())) {
                    if (fromSeqNo <= op.seqNo() && op.seqNo() <= toSeqNo && seenSeqNos.add(op.seqNo())) {
                        expectedOps.add(op);
                    }
                }
            }
            assertThat(TestTranslog.drainSnapshot(snapshot, false), equalTo(expectedOps));
        }
    }

    public void testSimpleOperationsUpload() throws Exception {
        ArrayList<Translog.Operation> ops = new ArrayList<>();
        try (Translog.Snapshot snapshot = translog.newSnapshot()) {
            assertThat(snapshot, SnapshotMatchers.size(0));
        }

        addToTranslogAndListAndUpload(translog, ops, new Translog.Index("1", 0, primaryTerm.get(), new byte[] { 1 }));
        try (Translog.Snapshot snapshot = translog.newSnapshot()) {
            assertThat(snapshot, SnapshotMatchers.equalsTo(ops));
            assertThat(snapshot.totalOperations(), equalTo(ops.size()));
        }

        assertEquals(4, translog.allUploaded().size());

        addToTranslogAndListAndUpload(translog, ops, new Translog.Index("1", 1, primaryTerm.get(), new byte[] { 1 }));
        assertEquals(6, translog.allUploaded().size());

        translog.rollGeneration();
        assertEquals(6, translog.allUploaded().size());

        Set<String> mdFiles = blobStoreTransferService.listAll(getTranslogDirectory().add(METADATA_DIR));
        assertEquals(2, mdFiles.size());
        logger.info("All md files {}", mdFiles);

        Set<String> tlogFiles = blobStoreTransferService.listAll(
            getTranslogDirectory().add(DATA_DIR).add(String.valueOf(primaryTerm.get()))
        );
        logger.info("All data files {}", tlogFiles);

        // assert content of ckp and tlog files
        BlobPath path = getTranslogDirectory().add(DATA_DIR).add(String.valueOf(primaryTerm.get()));
        for (TranslogReader reader : translog.readers) {
            final long readerGeneration = reader.getGeneration();
            logger.error("Asserting content of {}", readerGeneration);
            Path translogPath = reader.path();
            try (
                InputStream stream = new CheckedInputStream(Files.newInputStream(translogPath), new CRC32());
                InputStream tlogStream = blobStoreTransferService.downloadBlob(path, Translog.getFilename(readerGeneration));
            ) {
                byte[] content = stream.readAllBytes();
                byte[] tlog = tlogStream.readAllBytes();
                assertArrayEquals(tlog, content);
            }

            Path checkpointPath = translog.location().resolve(Translog.getCommitCheckpointFileName(readerGeneration));
            try (
                CheckedInputStream stream = new CheckedInputStream(Files.newInputStream(checkpointPath), new CRC32());
                InputStream ckpStream = blobStoreTransferService.downloadBlob(path, Translog.getCommitCheckpointFileName(readerGeneration))
            ) {
                byte[] content = stream.readAllBytes();
                byte[] ckp = ckpStream.readAllBytes();
                assertArrayEquals(ckp, content);
            }
        }

        // expose the new checkpoint (simulating a commit), before we trim the translog
        // simulating the remote segment upload .
        translog.setMinSeqNoToKeep(0);
        // This should not trim anything from local
        translog.trimUnreferencedReaders();
        assertBusy(() -> assertTrue(translog.isRemoteGenerationDeletionPermitsAvailable()));
        assertEquals(2, translog.readers.size());
        assertBusy(() -> {
            assertEquals(4, translog.allUploaded().size());
            assertEquals(
                4,
                blobStoreTransferService.listAll(getTranslogDirectory().add(DATA_DIR).add(String.valueOf(primaryTerm.get()))).size()
            );
        });

        // This should trim tlog-2 from local
        // This should not trim tlog-2.* files from remote as we not uploading any more translog to remote
        translog.setMinSeqNoToKeep(1);
        translog.trimUnreferencedReaders();
        assertBusy(() -> assertTrue(translog.isRemoteGenerationDeletionPermitsAvailable()));
        assertEquals(1, translog.readers.size());
        assertBusy(() -> {
            assertEquals(4, translog.allUploaded().size());
            assertEquals(
                4,
                blobStoreTransferService.listAll(getTranslogDirectory().add(DATA_DIR).add(String.valueOf(primaryTerm.get()))).size()
            );
        });

        // this should now trim as tlog-2 files from remote, but not tlog-3 and tlog-4
        addToTranslogAndListAndUpload(translog, ops, new Translog.Index("2", 2, primaryTerm.get(), new byte[] { 1 }));
        assertEquals(2, translog.stats().estimatedNumberOfOperations());
        assertBusy(() -> assertTrue(translog.isRemoteGenerationDeletionPermitsAvailable()));

        translog.setMinSeqNoToKeep(2);
        // this should now trim as tlog-2 files from remote, but not tlog-3 and tlog-4
        translog.trimUnreferencedReaders();
        assertBusy(() -> assertTrue(translog.isRemoteGenerationDeletionPermitsAvailable()));
        assertEquals(1, translog.readers.size());
        assertEquals(1, translog.stats().estimatedNumberOfOperations());
        assertBusy(() -> {
            assertEquals(4, translog.allUploaded().size());
            assertEquals(
                4,
                blobStoreTransferService.listAll(getTranslogDirectory().add(DATA_DIR).add(String.valueOf(primaryTerm.get()))).size()
            );
        });
    }

    public void testMetadataFileDeletion() throws Exception {
        ArrayList<Translog.Operation> ops = new ArrayList<>();
        // Test deletion of metadata files
        int numDocs = randomIntBetween(6, 10);
        for (int i = 0; i < numDocs; i++) {
            addToTranslogAndListAndUpload(translog, ops, new Translog.Index(String.valueOf(i), i, primaryTerm.get(), new byte[] { 1 }));
            translog.setMinSeqNoToKeep(i);
            translog.trimUnreferencedReaders();
            assertBusy(() -> assertTrue(translog.isRemoteGenerationDeletionPermitsAvailable()));
            assertEquals(1, translog.readers.size());
        }
        assertBusy(() -> assertEquals(4, translog.allUploaded().size()));
        assertBusy(() -> assertEquals(1, blobStoreTransferService.listAll(getTranslogDirectory().add(METADATA_DIR)).size()));
        int moreDocs = randomIntBetween(3, 10);
        logger.info("numDocs={} moreDocs={}", numDocs, moreDocs);
        for (int i = numDocs; i < numDocs + moreDocs; i++) {
            addToTranslogAndListAndUpload(translog, ops, new Translog.Index(String.valueOf(i), i, primaryTerm.get(), new byte[] { 1 }));
        }
        translog.trimUnreferencedReaders();
        assertBusy(() -> assertTrue(translog.isRemoteGenerationDeletionPermitsAvailable()));
        assertEquals(1 + moreDocs, translog.readers.size());
        assertBusy(() -> assertEquals(2 + 2L * moreDocs, translog.allUploaded().size()));
        assertBusy(() -> assertEquals(1, blobStoreTransferService.listAll(getTranslogDirectory().add(METADATA_DIR)).size()));

        int totalDocs = numDocs + moreDocs;
        translog.setMinSeqNoToKeep(totalDocs - 1);
        translog.trimUnreferencedReaders();
        assertBusy(() -> assertTrue(translog.isRemoteGenerationDeletionPermitsAvailable()));

        addToTranslogAndListAndUpload(
            translog,
            ops,
            new Translog.Index(String.valueOf(totalDocs), totalDocs, primaryTerm.get(), new byte[] { 1 })
        );
        translog.setMinSeqNoToKeep(totalDocs);
        translog.trimUnreferencedReaders();
        assertBusy(() -> assertTrue(translog.isRemoteGenerationDeletionPermitsAvailable()));
        assertBusy(() -> assertEquals(1, blobStoreTransferService.listAll(getTranslogDirectory().add(METADATA_DIR)).size()));

        // Change primary term and test the deletion of older primaries
        String translogUUID = translog.translogUUID;
        try {
            translog.getDeletionPolicy().assertNoOpenTranslogRefs();
            translog.close();
        } finally {
            terminate(threadPool);
        }

        // Increase primary term
        long oldPrimaryTerm = primaryTerm.get();
        long newPrimaryTerm = primaryTerm.incrementAndGet();

        // Creating RemoteFsTranslog with the same location
        Translog newTranslog = create(translogDir, repository, translogUUID, false);
        int newPrimaryTermDocs = randomIntBetween(5, 10);
        for (int i = totalDocs + 1; i <= totalDocs + newPrimaryTermDocs; i++) {
            addToTranslogAndListAndUpload(newTranslog, ops, new Translog.Index(String.valueOf(i), i, primaryTerm.get(), new byte[] { 1 }));
            // newTranslog.deletionPolicy.setLocalCheckpointOfSafeCommit(i - 1);
            newTranslog.setMinSeqNoToKeep(i);
            newTranslog.trimUnreferencedReaders();
        }

        try {
            newTranslog.close();
        } catch (Exception e) {
            // Ignoring this exception for now. Once the download flow populates FileTracker,
            // we can remove this try-catch block
        }
    }

    public void testSyncAndDrainForRelocationFailsWhenPermitWaitIsInterrupted() throws Exception {
        final Releasable permitHolder = translog.drainSync();
        final AtomicReference<Exception> failure = new AtomicReference<>();
        final AtomicBoolean interrupted = new AtomicBoolean();
        final Thread relocation = new Thread(() -> {
            try {
                translog.syncAndDrainForRelocation();
            } catch (Exception e) {
                failure.set(e);
                interrupted.set(Thread.currentThread().isInterrupted());
            }
        }, "test-interrupted-relocation-drain");
        try {
            relocation.start();
            assertBusy(() -> assertThat(relocation.getState(), anyOf(equalTo(Thread.State.WAITING), equalTo(Thread.State.TIMED_WAITING))));
            relocation.interrupt();
            relocation.join(TimeUnit.SECONDS.toMillis(30));
            assertFalse("relocation drain did not finish", relocation.isAlive());
            assertThat(failure.get(), instanceOf(TranslogUploadFailedException.class));
            assertThat(failure.get().getMessage(), containsString("Interrupted while waiting"));
            assertTrue(interrupted.get());
            assertEquals(0, translog.availablePermits());
        } finally {
            permitHolder.close();
            relocation.join(TimeUnit.SECONDS.toMillis(30));
        }
        assertEquals(1, translog.availablePermits());
        assertFalse(translog.pauseSync.get());
    }

    public void testSyncAndDrainForRelocationFailsWhenShardIsNotStartedPrimary() throws Exception {
        primaryMode.set(false);
        try {
            TranslogUploadFailedException failure = expectThrows(TranslogUploadFailedException.class, translog::syncAndDrainForRelocation);
            assertThat(failure.getMessage(), containsString("not the started primary"));
            assertEquals(1, translog.availablePermits());
            assertFalse(translog.pauseSync.get());
        } finally {
            primaryMode.set(true);
        }
    }

    public void testSyncAndDrainForRelocationWithNoPendingOperations() throws Exception {
        translog.sync();
        assertFalse(translog.syncNeeded());
        try (Releasable ignored = translog.syncAndDrainForRelocation()) {
            assertEquals(0, translog.availablePermits());
            assertTrue(translog.pauseSync.get());
        }
        assertEquals(1, translog.availablePermits());
        assertFalse(translog.pauseSync.get());
    }

    public void testSyncAndDrainForRelocationRetriesPreviouslyFailedGeneration() throws Exception {
        final Translog.Location pending = translog.add(new Translog.Index("0", 0, primaryTerm.get(), new byte[] { 1 }));
        fail.failAlways();
        expectThrows(TranslogUploadFailedException.class, () -> translog.ensureSynced(pending));
        fail.failNever();
        assertFalse(translog.allUploaded().contains(Translog.getFilename(pending.generation)));
        assertTrue(translog.currentFileGeneration() > pending.generation);

        try (Releasable ignored = translog.syncAndDrainForRelocation()) {
            assertTrue(translog.allUploaded().contains(Translog.getFilename(pending.generation)));
            assertEquals(0, translog.availablePermits());
        }
    }

    public void testEnsureSyncedWaitsForInflightUploadThenUploadsNewerGeneration() throws Exception {
        final Translog.Location first = translog.add(new Translog.Index("0", 0, primaryTerm.get(), new byte[] { 1 }));
        blockUpload.set(true);
        final AtomicReference<Boolean> firstResult = new AtomicReference<>();
        final AtomicReference<Exception> firstFailure = new AtomicReference<>();
        final Thread firstUpload = new Thread(() -> {
            try {
                firstResult.set(translog.ensureSynced(first));
            } catch (Exception e) {
                firstFailure.set(e);
            }
        }, "test-first-translog-upload");
        firstUpload.start();
        assertTrue(blockedUploadStarted.await(30, TimeUnit.SECONDS));

        blockUpload.set(false);
        final Translog.Location second = translog.add(new Translog.Index("1", 1, primaryTerm.get(), new byte[] { 1 }));
        final AtomicReference<Boolean> secondResult = new AtomicReference<>();
        final AtomicReference<Exception> secondFailure = new AtomicReference<>();
        final CountDownLatch secondCompleted = new CountDownLatch(1);
        final Thread secondUpload = new Thread(() -> {
            try {
                secondResult.set(translog.ensureSynced(second));
            } catch (Exception e) {
                secondFailure.set(e);
            } finally {
                secondCompleted.countDown();
            }
        }, "test-second-translog-upload");
        secondUpload.start();
        try {
            assertBusy(
                () -> assertThat(secondUpload.getState(), anyOf(equalTo(Thread.State.WAITING), equalTo(Thread.State.TIMED_WAITING)))
            );
            assertEquals("second sync should wait for the in-flight upload", 1L, secondCompleted.getCount());
        } finally {
            releaseBlockedUpload.countDown();
            firstUpload.join(TimeUnit.SECONDS.toMillis(30));
            secondUpload.join(TimeUnit.SECONDS.toMillis(30));
        }

        assertFalse(firstUpload.isAlive());
        assertFalse(secondUpload.isAlive());
        assertNull(firstFailure.get());
        assertNull(secondFailure.get());
        assertEquals(Boolean.TRUE, firstResult.get());
        assertEquals(Boolean.TRUE, secondResult.get());
        assertTrue(translog.allUploaded().contains(Translog.getFilename(first.generation)));
        assertTrue(translog.allUploaded().contains(Translog.getFilename(second.generation)));
    }

    public void testEnsureSyncedFailsWhenPermitWaitIsInterrupted() throws Exception {
        final Translog.Location inFlight = translog.add(new Translog.Index("0", 0, primaryTerm.get(), new byte[] { 1 }));
        blockUpload.set(true);
        final AtomicReference<Exception> uploadFailure = new AtomicReference<>();
        final Thread upload = new Thread(() -> {
            try {
                translog.ensureSynced(inFlight);
            } catch (Exception e) {
                uploadFailure.set(e);
            }
        }, "test-interrupted-wait-covering-upload");
        upload.start();
        assertTrue(blockedUploadStarted.await(30, TimeUnit.SECONDS));

        blockUpload.set(false);
        final Translog.Location waiting = translog.add(new Translog.Index("1", 1, primaryTerm.get(), new byte[] { 1 }));
        final AtomicReference<Exception> waiterFailure = new AtomicReference<>();
        final AtomicBoolean waiterInterrupted = new AtomicBoolean();
        final Thread waiter = new Thread(() -> {
            try {
                translog.ensureSynced(waiting);
            } catch (Exception e) {
                waiterFailure.set(e);
                waiterInterrupted.set(Thread.currentThread().isInterrupted());
            }
        }, "test-interrupted-permit-waiter");
        waiter.start();
        assertBusy(() -> assertThat(waiter.getState(), anyOf(equalTo(Thread.State.WAITING), equalTo(Thread.State.TIMED_WAITING))));

        try {
            waiter.interrupt();
            waiter.join(TimeUnit.SECONDS.toMillis(30));
        } finally {
            releaseBlockedUpload.countDown();
            upload.join(TimeUnit.SECONDS.toMillis(30));
        }

        assertFalse(upload.isAlive());
        assertFalse(waiter.isAlive());
        assertNull(uploadFailure.get());
        assertThat(waiterFailure.get(), instanceOf(TranslogUploadFailedException.class));
        assertThat(waiterFailure.get().getMessage(), containsString("Interrupted while waiting"));
        assertTrue(waiterInterrupted.get());
        assertFalse(translog.allUploaded().contains(Translog.getFilename(waiting.generation)));

        assertTrue(translog.ensureSynced(waiting));
    }

    public void testEnsureSyncedFailsIfPrimaryAuthorityIsLostWhileWaiting() throws Exception {
        final Translog.Location inFlight = translog.add(new Translog.Index("0", 0, primaryTerm.get(), new byte[] { 1 }));
        blockUpload.set(true);
        final AtomicReference<Exception> uploadFailure = new AtomicReference<>();
        final Thread upload = new Thread(() -> {
            try {
                translog.ensureSynced(inFlight);
            } catch (Exception e) {
                uploadFailure.set(e);
            }
        }, "test-authority-loss-covering-upload");
        upload.start();
        assertTrue(blockedUploadStarted.await(30, TimeUnit.SECONDS));

        blockUpload.set(false);
        final Translog.Location waiting = translog.add(new Translog.Index("1", 1, primaryTerm.get(), new byte[] { 1 }));
        final AtomicReference<Exception> waiterFailure = new AtomicReference<>();
        final Thread waiter = new Thread(() -> {
            try {
                translog.ensureSynced(waiting);
            } catch (Exception e) {
                waiterFailure.set(e);
            }
        }, "test-authority-loss-waiter");
        waiter.start();
        assertBusy(() -> assertThat(waiter.getState(), anyOf(equalTo(Thread.State.WAITING), equalTo(Thread.State.TIMED_WAITING))));

        primaryMode.set(false);
        try {
            releaseBlockedUpload.countDown();
            upload.join(TimeUnit.SECONDS.toMillis(30));
            waiter.join(TimeUnit.SECONDS.toMillis(30));
        } finally {
            releaseBlockedUpload.countDown();
            primaryMode.set(true);
        }

        assertFalse(upload.isAlive());
        assertFalse(waiter.isAlive());
        assertNull(uploadFailure.get());
        assertThat(waiterFailure.get(), instanceOf(TranslogUploadFailedException.class));
        assertThat(waiterFailure.get().getMessage(), containsString("Lost primary authority"));
        assertFalse(translog.allUploaded().contains(Translog.getFilename(waiting.generation)));
    }

    public void testEnsureSyncedWaitsForInflightUploadThatCoversLocation() throws Exception {
        final Translog.Location location = translog.add(new Translog.Index("0", 0, primaryTerm.get(), new byte[] { 1 }));
        blockUpload.set(true);
        final AtomicReference<Boolean> firstResult = new AtomicReference<>();
        final AtomicReference<Exception> firstFailure = new AtomicReference<>();
        final Thread firstUpload = new Thread(() -> {
            try {
                firstResult.set(translog.ensureSynced(location));
            } catch (Exception e) {
                firstFailure.set(e);
            }
        }, "test-covering-translog-upload");
        firstUpload.start();
        assertTrue(blockedUploadStarted.await(30, TimeUnit.SECONDS));

        blockUpload.set(false);
        final AtomicReference<Boolean> waiterResult = new AtomicReference<>();
        final AtomicReference<Exception> waiterFailure = new AtomicReference<>();
        final CountDownLatch waiterCompleted = new CountDownLatch(1);
        final Thread waiter = new Thread(() -> {
            try {
                waiterResult.set(translog.ensureSynced(location));
            } catch (Exception e) {
                waiterFailure.set(e);
            } finally {
                waiterCompleted.countDown();
            }
        }, "test-covered-location-waiter");
        waiter.start();
        try {
            assertBusy(() -> assertThat(waiter.getState(), anyOf(equalTo(Thread.State.WAITING), equalTo(Thread.State.TIMED_WAITING))));
            assertEquals("sync should wait until the covering upload completes", 1L, waiterCompleted.getCount());
        } finally {
            releaseBlockedUpload.countDown();
            firstUpload.join(TimeUnit.SECONDS.toMillis(30));
            waiter.join(TimeUnit.SECONDS.toMillis(30));
        }

        assertFalse(firstUpload.isAlive());
        assertFalse(waiter.isAlive());
        assertNull(firstFailure.get());
        assertNull(waiterFailure.get());
        assertEquals(Boolean.TRUE, firstResult.get());
        assertEquals(Boolean.FALSE, waiterResult.get());
        assertTrue(translog.allUploaded().contains(Translog.getFilename(location.generation)));
    }

    public void testEnsureSyncedSkipsUploadWhenShardIsNotStartedPrimary() throws Exception {
        final Translog.Location location = translog.add(new Translog.Index("0", 0, primaryTerm.get(), new byte[] { 1 }));
        primaryMode.set(false);
        assertFalse(translog.ensureSynced(location));
        assertFalse(translog.allUploaded().contains(Translog.getFilename(location.generation)));

        primaryMode.set(true);
        assertTrue(translog.ensureSynced(location));
    }

    public void testSyncAndDrainForRelocationUploadsPendingOperationsAndPausesUploads() throws Exception {
        final Translog.Location pending = translog.add(new Translog.Index("0", 0, primaryTerm.get(), new byte[] { 1 }));
        final long pendingGeneration = pending.generation;
        assertFalse(translog.allUploaded().contains(Translog.getFilename(pendingGeneration)));

        final Translog.Location whileDrained;
        try (Releasable ignored = translog.syncAndDrainForRelocation()) {
            assertTrue(translog.allUploaded().contains(Translog.getFilename(pendingGeneration)));
            assertEquals(0, translog.availablePermits());

            whileDrained = translog.add(new Translog.Index("1", 1, primaryTerm.get(), new byte[] { 1 }));
            TranslogUploadFailedException failure = expectThrows(
                TranslogUploadFailedException.class,
                () -> translog.ensureSynced(whileDrained)
            );
            assertThat(failure.getMessage(), containsString("remote translog syncs are paused"));
            assertFalse(translog.allUploaded().contains(Translog.getFilename(whileDrained.generation)));
        }

        assertTrue(translog.ensureSynced(whileDrained));
        assertTrue(translog.allUploaded().contains(Translog.getFilename(whileDrained.generation)));
    }

    public void testSyncAndDrainForRelocationWaitsForHeldPermitThenUploadsPendingOperations() throws Exception {
        Releasable permitHolder = translog.drainSync();
        final AtomicReference<Releasable> relocationDrain = new AtomicReference<>();
        final AtomicReference<Exception> relocationFailure = new AtomicReference<>();
        final CountDownLatch relocationStarted = new CountDownLatch(1);
        final Thread relocationThread = new Thread(() -> {
            relocationStarted.countDown();
            try {
                relocationDrain.set(translog.syncAndDrainForRelocation());
            } catch (Exception e) {
                relocationFailure.set(e);
            }
        }, "test-relocation-translog-upload");
        try {
            final Translog.Location pending = translog.add(new Translog.Index("0", 0, primaryTerm.get(), new byte[] { 1 }));
            relocationThread.start();
            assertTrue(relocationStarted.await(30, TimeUnit.SECONDS));
            assertBusy(() -> assertTrue("relocation should wait for the held permit", relocationThread.isAlive()));

            permitHolder.close();
            permitHolder = null;
            relocationThread.join(TimeUnit.SECONDS.toMillis(30));
            assertFalse("relocation upload did not finish", relocationThread.isAlive());
            assertNull(relocationFailure.get());
            assertNotNull(relocationDrain.get());
            assertTrue(translog.allUploaded().contains(Translog.getFilename(pending.generation)));
            assertEquals(0, translog.availablePermits());
        } finally {
            if (permitHolder != null) {
                permitHolder.close();
            }
            relocationThread.join(TimeUnit.SECONDS.toMillis(30));
            if (relocationDrain.get() != null) {
                relocationDrain.get().close();
            }
        }
        assertEquals(1, translog.availablePermits());
    }

    public void testSyncAndDrainForRelocationFailureReleasesPermitAndDoesNotPauseUploads() throws Exception {
        final Translog.Location pending = translog.add(new Translog.Index("0", 0, primaryTerm.get(), new byte[] { 1 }));
        fail.failAlways();

        expectThrows(TranslogUploadFailedException.class, translog::syncAndDrainForRelocation);
        assertEquals(1, translog.availablePermits());
        assertFalse(translog.pauseSync.get());
        assertTrue(translog.isOpen());

        fail.failNever();
        try (Releasable ignored = translog.syncAndDrainForRelocation()) {
            assertTrue(translog.allUploaded().contains(Translog.getFilename(pending.generation)));
            assertEquals(0, translog.availablePermits());
        }
    }

    public void testDrainSync() throws Exception {
        // This test checks following scenarios -
        // 1. During ongoing uploads, the available permits are 0.
        // 2. During an upload, if drainSync is called, it will wait for it to acquire and available permits are 0.
        // 3. After drainSync, if trimUnreferencedReaders is attempted, we do not delete from remote store.
        // 4. After drainSync, if an upload is an attempted, we do not upload to remote store.
        ArrayList<Translog.Operation> ops = new ArrayList<>();
        assertEquals(0, translog.allUploaded().size());
        assertEquals(1, translog.readers.size());

        addToTranslogAndListAndUpload(translog, ops, new Translog.Index(String.valueOf(0), 0, primaryTerm.get(), new byte[] { 1 }));
        assertEquals(4, translog.allUploaded().size());
        assertEquals(2, translog.readers.size());
        assertBusy(() -> assertEquals(1, blobStoreTransferService.listAll(getTranslogDirectory().add(METADATA_DIR)).size()));

        translog.setMinSeqNoToKeep(0);
        translog.trimUnreferencedReaders();
        assertBusy(() -> assertTrue(translog.isRemoteGenerationDeletionPermitsAvailable()));
        assertEquals(1, translog.readers.size());

        // Case 1 - During ongoing uploads, the available permits are 0.
        slowDown.setSleepSeconds(2);
        CountDownLatch latch = new CountDownLatch(1);
        Thread thread1 = new Thread(() -> {
            try {
                addToTranslogAndListAndUpload(translog, ops, new Translog.Index(String.valueOf(1), 1, primaryTerm.get(), new byte[] { 1 }));
                assertEquals(2, blobStoreTransferService.listAll(getTranslogDirectory().add(METADATA_DIR)).size());
                latch.countDown();
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        });
        thread1.start();
        assertBusy(() -> assertEquals(0, translog.availablePermits()));
        // Case 2 - During an upload, if drainSync is called, it will wait for it to acquire and available permits are 0.
        Releasable releasable = translog.drainSync();
        assertBusy(() -> assertEquals(0, latch.getCount()));
        assertEquals(0, translog.availablePermits());
        slowDown.setSleepSeconds(0);
        assertEquals(6, translog.allUploaded().size());
        assertEquals(2, translog.readers.size());
        Set<String> mdFiles = blobStoreTransferService.listAll(getTranslogDirectory().add(METADATA_DIR));

        // Case 3 - After drainSync, if trimUnreferencedReaders is attempted, we do not delete from remote store.
        translog.setMinSeqNoToKeep(1);
        translog.trimUnreferencedReaders();
        assertBusy(() -> assertTrue(translog.isRemoteGenerationDeletionPermitsAvailable()));
        assertEquals(1, translog.readers.size());
        assertEquals(6, translog.allUploaded().size());
        assertEquals(mdFiles, blobStoreTransferService.listAll(getTranslogDirectory().add(METADATA_DIR)));

        // Case 4 - After drainSync, an attempted upload fails instead of acknowledging a local-only operation.
        Translog.Index operation = new Translog.Index(String.valueOf(2), 2, primaryTerm.get(), new byte[] { 1 });
        Translog.Location loc = translog.add(operation);
        ops.add(operation);
        TranslogUploadFailedException failure = expectThrows(TranslogUploadFailedException.class, () -> translog.ensureSynced(loc));
        assertThat(failure.getMessage(), containsString("remote translog syncs are paused"));
        assertEquals(1, translog.readers.size());
        assertEquals(6, translog.allUploaded().size());
        assertEquals(mdFiles, blobStoreTransferService.listAll(getTranslogDirectory().add(METADATA_DIR)));

        // Refill the permits back
        Releasables.close(releasable);
        addToTranslogAndListAndUpload(translog, ops, new Translog.Index(String.valueOf(3), 3, primaryTerm.get(), new byte[] { 1 }));
        assertEquals(2, translog.readers.size());
        assertEquals(8, translog.allUploaded().size());
        assertEquals(3, blobStoreTransferService.listAll(getTranslogDirectory().add(METADATA_DIR)).size());

        translog.setMinSeqNoToKeep(3);
        translog.trimUnreferencedReaders();
        assertBusy(() -> assertTrue(translog.isRemoteGenerationDeletionPermitsAvailable()));
        assertEquals(1, translog.readers.size());
        assertBusy(() -> assertEquals(4, translog.allUploaded().size()));
        assertBusy(() -> assertEquals(1, blobStoreTransferService.listAll(getTranslogDirectory().add(METADATA_DIR)).size()));
    }

    protected BlobPath getTranslogDirectory() {
        return repository.basePath().add(shardId.getIndex().getUUID()).add(String.valueOf(shardId.id())).add(TRANSLOG.getName());
    }

    private Long populateTranslogOps(boolean withMissingOps) throws IOException {
        long minSeqNo = SequenceNumbers.NO_OPS_PERFORMED;
        long maxSeqNo = SequenceNumbers.NO_OPS_PERFORMED;
        final int generations = between(2, 20);
        long currentSeqNo = 0L;
        List<Translog.Operation> firstGenOps = null;
        Map<Long, List<Translog.Operation>> operationsByGen = new HashMap<>();
        for (int gen = 0; gen < generations; gen++) {
            List<Long> seqNos = new ArrayList<>();
            int numOps = randomIntBetween(4, 10);
            for (int i = 0; i < numOps; i++, currentSeqNo++) {
                minSeqNo = SequenceNumbers.min(minSeqNo, currentSeqNo);
                maxSeqNo = SequenceNumbers.max(maxSeqNo, currentSeqNo);
                seqNos.add(currentSeqNo);
            }
            Collections.shuffle(seqNos, new Random(100));
            List<Translog.Operation> ops = new ArrayList<>(seqNos.size());
            for (long seqNo : seqNos) {
                Translog.Index op = new Translog.Index(randomAlphaOfLength(10), seqNo, primaryTerm.get(), new byte[] { randomByte() });
                boolean shouldAdd = !withMissingOps || seqNo % 4 != 0;
                if (shouldAdd) {
                    translog.add(op);
                    ops.add(op);
                }
            }
            operationsByGen.put(translog.currentFileGeneration(), ops);
            if (firstGenOps == null) {
                firstGenOps = ops;
            }
            translog.rollGeneration();
            if (rarely()) {
                translog.rollGeneration(); // empty generation
            }
        }
        return currentSeqNo;
    }

    public void testFullRangeSnapshot() throws Exception {
        // Successful snapshot
        long nextSeqNo = populateTranslogOps(false);
        long fromSeqNo = 0L;
        long toSeqNo = Math.min(nextSeqNo - 1, fromSeqNo + 15);
        try (Translog.Snapshot snapshot = translog.newSnapshot(fromSeqNo, toSeqNo, true)) {
            int totOps = 0;
            for (Translog.Operation op = snapshot.next(); op != null; op = snapshot.next()) {
                totOps++;
            }
            assertEquals(totOps, toSeqNo - fromSeqNo + 1);
        }
    }

    public void testFullRangeSnapshotWithFailures() throws Exception {
        long nextSeqNo = populateTranslogOps(true);
        long fromSeqNo = 0L;
        long toSeqNo = Math.min(nextSeqNo - 1, fromSeqNo + 15);
        try (Translog.Snapshot snapshot = translog.newSnapshot(fromSeqNo, toSeqNo, true)) {
            int totOps = 0;
            for (Translog.Operation op = snapshot.next(); op != null; op = snapshot.next()) {
                totOps++;
            }
            fail("Should throw exception for missing operations");
        } catch (MissingHistoryOperationsException e) {
            assertTrue(e.getMessage().contains("Not all operations between from_seqno"));
        }
    }

    public void testConcurrentWritesWithVaryingSize() throws Throwable {
        final int opsPerThread = randomIntBetween(10, 200);
        int threadCount = 2 + randomInt(5);

        logger.info("testing with [{}] threads, each doing [{}] ops", threadCount, opsPerThread);
        final BlockingQueue<TestTranslog.LocationOperation> writtenOperations = new ArrayBlockingQueue<>(threadCount * opsPerThread);

        Thread[] threads = new Thread[threadCount];
        final Exception[] threadExceptions = new Exception[threadCount];
        final AtomicLong seqNoGenerator = new AtomicLong();
        final CountDownLatch downLatch = new CountDownLatch(1);
        for (int i = 0; i < threadCount; i++) {
            final int threadId = i;
            threads[i] = new TranslogThread(
                translog,
                downLatch,
                opsPerThread,
                threadId,
                writtenOperations,
                seqNoGenerator,
                threadExceptions
            );
            threads[i].setDaemon(true);
            threads[i].start();
        }

        downLatch.countDown();

        for (int i = 0; i < threadCount; i++) {
            if (threadExceptions[i] != null) {
                throw threadExceptions[i];
            }
            threads[i].join(60 * 1000);
        }

        List<TestTranslog.LocationOperation> collect = new ArrayList<>(writtenOperations);
        collect.sort(Comparator.comparing(op -> op.operation.seqNo()));

        List<Translog.Operation> opsList = new ArrayList<>(threadCount * opsPerThread);
        try (Translog.Snapshot snapshot = translog.newSnapshot()) {
            for (Translog.Operation op = snapshot.next(); op != null; op = snapshot.next()) {
                opsList.add(op);
            }
        }
        opsList.sort(Comparator.comparing(op -> op.seqNo()));

        for (int i = 0; i < threadCount * opsPerThread; i++) {
            assertEquals(opsList.get(i), collect.get(i).operation);
        }
    }

    /**
     * Tests that concurrent readers and writes maintain view and snapshot semantics
     */
    public void testConcurrentWriteViewsAndSnapshot() throws Throwable {
        final Thread[] writers = new Thread[randomIntBetween(1, 3)];
        final Thread[] readers = new Thread[randomIntBetween(1, 3)];
        final int flushEveryOps = randomIntBetween(5, 10);
        final int maxOps = randomIntBetween(20, 100);
        final Object signalReaderSomeDataWasIndexed = new Object();
        final AtomicLong idGenerator = new AtomicLong();
        final CyclicBarrier barrier = new CyclicBarrier(writers.length + readers.length + 1);

        // a map of all written ops and their returned location.
        final Map<Translog.Operation, Translog.Location> writtenOps = ConcurrentCollections.newConcurrentMap();

        // a signal for all threads to stop
        final AtomicBoolean run = new AtomicBoolean(true);

        final Object flushMutex = new Object();
        final AtomicLong lastCommittedLocalCheckpoint = new AtomicLong(SequenceNumbers.NO_OPS_PERFORMED);
        final LocalCheckpointTracker tracker = LocalCheckpointTrackerTests.createEmptyTracker();
        final TranslogDeletionPolicy deletionPolicy = translog.getDeletionPolicy();
        // any errors on threads
        final List<Exception> errors = new CopyOnWriteArrayList<>();
        logger.info("using [{}] readers. [{}] writers. flushing every ~[{}] ops.", readers.length, writers.length, flushEveryOps);
        for (int i = 0; i < writers.length; i++) {
            final String threadName = "writer_" + i;
            final int threadId = i;
            writers[i] = new Thread(new AbstractRunnable() {
                @Override
                public void doRun() throws Exception {
                    barrier.await();
                    int counter = 0;
                    while (run.get() && idGenerator.get() < maxOps) {
                        long id = idGenerator.getAndIncrement();
                        final Translog.Operation op;
                        final Translog.Operation.Type type = Translog.Operation.Type.values()[((int) (id % Translog.Operation.Type
                            .values().length))];
                        switch (type) {
                            case CREATE:
                            case INDEX:
                                op = new Translog.Index("" + id, id, primaryTerm.get(), new byte[] { (byte) id });
                                break;
                            case DELETE:
                                op = new Translog.Delete(Long.toString(id), id, primaryTerm.get());
                                break;
                            case NO_OP:
                                op = new Translog.NoOp(id, 1, Long.toString(id));
                                break;
                            default:
                                throw new AssertionError("unsupported operation type [" + type + "]");
                        }
                        Translog.Location location = translog.add(op);
                        tracker.markSeqNoAsProcessed(id);
                        Translog.Location existing = writtenOps.put(op, location);
                        if (existing != null) {
                            fail("duplicate op [" + op + "], old entry at " + location);
                        }
                        if (id % writers.length == threadId) {
                            translog.ensureSynced(location);
                        }
                        if (id % flushEveryOps == 0) {
                            synchronized (flushMutex) {
                                // we need not do this concurrently as we need to make sure that the generation
                                // we're committing - is still present when we're committing
                                long localCheckpoint = tracker.getProcessedCheckpoint();
                                translog.rollGeneration();
                                // expose the new checkpoint (simulating a commit), before we trim the translog
                                lastCommittedLocalCheckpoint.set(localCheckpoint);
                                // deletionPolicy.setLocalCheckpointOfSafeCommit(localCheckpoint);
                                translog.setMinSeqNoToKeep(localCheckpoint + 1);
                                translog.trimUnreferencedReaders();
                                assertBusy(() -> assertTrue(translog.isRemoteGenerationDeletionPermitsAvailable()));
                            }
                        }
                        if (id % 7 == 0) {
                            synchronized (signalReaderSomeDataWasIndexed) {
                                signalReaderSomeDataWasIndexed.notifyAll();
                            }
                        }
                        counter++;
                    }
                    logger.info("--> [{}] done. wrote [{}] ops.", threadName, counter);
                }

                @Override
                public void onFailure(Exception e) {
                    logger.error(() -> new ParameterizedMessage("--> writer [{}] had an error", threadName), e);
                    errors.add(e);
                }
            }, threadName);
            writers[i].start();
        }

        for (int i = 0; i < readers.length; i++) {
            final String threadId = "reader_" + i;
            readers[i] = new Thread(new AbstractRunnable() {
                Closeable retentionLock = null;
                long committedLocalCheckpointAtView;

                @Override
                public void onFailure(Exception e) {
                    logger.error(() -> new ParameterizedMessage("--> reader [{}] had an error", threadId), e);
                    errors.add(e);
                    try {
                        closeRetentionLock();
                    } catch (IOException inner) {
                        inner.addSuppressed(e);
                        logger.error("unexpected error while closing view, after failure", inner);
                    }
                }

                void closeRetentionLock() throws IOException {
                    if (retentionLock != null) {
                        retentionLock.close();
                    }
                }

                void acquireRetentionLock() throws IOException {
                    closeRetentionLock();
                    retentionLock = translog.acquireRetentionLock();
                    // captures the last committed checkpoint, while holding the view, simulating
                    // recovery logic which captures a view and gets a lucene commit
                    committedLocalCheckpointAtView = lastCommittedLocalCheckpoint.get();
                    logger.info("--> [{}] min gen after acquiring lock [{}]", threadId, translog.getMinFileGeneration());
                }

                @Override
                protected void doRun() throws Exception {
                    barrier.await();
                    int iter = 0;
                    while (idGenerator.get() < maxOps) {
                        if (iter++ % 10 == 0) {
                            acquireRetentionLock();
                        }

                        // captures al views that are written since the view was created (with a small caveat see bellow)
                        // these are what we expect the snapshot to return (and potentially some more).
                        Set<Translog.Operation> expectedOps = new HashSet<>(writtenOps.keySet());
                        expectedOps.removeIf(op -> op.seqNo() <= committedLocalCheckpointAtView);
                        try (Translog.Snapshot snapshot = translog.newSnapshot(committedLocalCheckpointAtView + 1L, Long.MAX_VALUE)) {
                            Translog.Operation op;
                            while ((op = snapshot.next()) != null) {
                                expectedOps.remove(op);
                            }
                        }
                        if (expectedOps.isEmpty() == false) {
                            StringBuilder missed = new StringBuilder("missed ").append(expectedOps.size())
                                .append(" operations from [")
                                .append(committedLocalCheckpointAtView + 1L)
                                .append("]");
                            boolean failed = false;
                            for (Translog.Operation expectedOp : expectedOps) {
                                final Translog.Location loc = writtenOps.get(expectedOp);
                                failed = true;
                                missed.append("\n --> [").append(expectedOp).append("] written at ").append(loc);
                            }
                            if (failed) {
                                fail(missed.toString());
                            }
                        }
                        // slow down things a bit and spread out testing..
                        synchronized (signalReaderSomeDataWasIndexed) {
                            if (idGenerator.get() < maxOps) {
                                signalReaderSomeDataWasIndexed.wait();
                            }
                        }
                    }
                    closeRetentionLock();
                    logger.info("--> [{}] done. tested [{}] snapshots", threadId, iter);
                }
            }, threadId);
            readers[i].start();
        }

        barrier.await();
        logger.debug("--> waiting for threads to stop");
        for (Thread thread : writers) {
            thread.join();
        }
        logger.debug("--> waiting for readers to stop");
        // force stopping, if all writers crashed
        synchronized (signalReaderSomeDataWasIndexed) {
            idGenerator.set(Long.MAX_VALUE);
            signalReaderSomeDataWasIndexed.notifyAll();
        }
        for (Thread thread : readers) {
            thread.join();
        }
        if (errors.size() > 0) {
            Throwable e = errors.get(0);
            for (Throwable suppress : errors.subList(1, errors.size())) {
                e.addSuppressed(suppress);
            }
            throw e;
        }
        logger.info("--> test done. total ops written [{}]", writtenOps.size());
    }

    public void testSyncUpTo() throws IOException {
        int translogOperations = randomIntBetween(10, 100);
        int count = 0;
        for (int op = 0; op < translogOperations; op++) {
            int seqNo = ++count;
            final Translog.Location location = translog.add(
                new Translog.Index("" + op, seqNo, primaryTerm.get(), Integer.toString(seqNo).getBytes(Charset.forName("UTF-8")))
            );
            if (randomBoolean()) {
                assertTrue("at least one operation pending", translog.syncNeeded());
                assertTrue("this operation has not been synced", translog.ensureSynced(location));
                // we are the last location so everything should be synced
                assertFalse("the last call to ensureSycned synced all previous ops", translog.syncNeeded());
                seqNo = ++count;
                translog.add(
                    new Translog.Index("" + op, seqNo, primaryTerm.get(), Integer.toString(seqNo).getBytes(Charset.forName("UTF-8")))
                );
                assertTrue("one pending operation", translog.syncNeeded());
                assertFalse("this op has been synced before", translog.ensureSynced(location)); // not syncing now
                assertTrue("we only synced a previous operation yet", translog.syncNeeded());
            }
            if (rarely()) {
                translog.rollGeneration();
                assertFalse("location is from a previous translog - already synced", translog.ensureSynced(location)); // not syncing now
                assertFalse("no sync needed since no operations in current translog", translog.syncNeeded());
            }

            if (randomBoolean()) {
                translog.sync();
                assertFalse("translog has been synced already", translog.ensureSynced(location));
                RemoteTranslogTransferTracker statsTracker = translog.getRemoteTranslogTracker();
                assertUploadStatsNoFailures(statsTracker);
                assertDownloadStatsNoDownloads(statsTracker);
            }
        }
    }

    public void testSyncUpLocationFailure() throws IOException {
        int translogOperations = randomIntBetween(1, 20);
        int count = 0;
        fail.failAlways();
        ArrayList<Translog.Location> locations = new ArrayList<>();
        boolean shouldFailAlways = randomBoolean();
        for (int op = 0; op < translogOperations; op++) {
            int seqNo = ++count;
            final Translog.Location location = translog.add(
                new Translog.Index("" + op, seqNo, primaryTerm.get(), Integer.toString(seqNo).getBytes(Charset.forName("UTF-8")))
            );
            if (shouldFailAlways) {
                fail.failAlways();
                try {
                    translog.ensureSynced(location);
                    fail("io exception expected");
                } catch (IOException e) {
                    assertTrue("at least one operation pending", translog.syncNeeded());
                }
            } else {
                fail.failNever();
                translog.ensureSynced(location);
                assertFalse("no sync needed since no operations in current translog", translog.syncNeeded());
            }
            locations.add(location);

        }
        // clean up
        fail.failNever();

        // writes should get synced up now
        translog.sync();
        assertFalse(translog.syncNeeded());
        for (Translog.Location location : locations) {
            assertFalse("all of the locations should be synced: " + location, translog.ensureSynced(location));
        }

        RemoteTranslogTransferTracker statsTracker = translog.getRemoteTranslogTracker();
        assertTrue(statsTracker.getUploadBytesStarted() > 0);
        assertTrue(statsTracker.getTotalUploadsStarted() > 0);

        if (shouldFailAlways) {
            assertTrue(statsTracker.getTotalUploadsFailed() > 0);
        } else {
            assertEquals(0, statsTracker.getTotalUploadsFailed());
        }

        assertTrue(statsTracker.getTotalUploadsSucceeded() > 0);
        assertTrue(statsTracker.getLastSuccessfulUploadTimestamp() > 0);
        assertDownloadStatsNoDownloads(statsTracker);
    }

    public void testSyncUpAlwaysFailure() throws IOException {
        int translogOperations = randomIntBetween(1, 20);
        int count = 0;
        fail.failAlways();
        for (int op = 0; op < translogOperations; op++) {
            translog.add(
                new Translog.Index(String.valueOf(op), count, primaryTerm.get(), Integer.toString(count).getBytes(StandardCharsets.UTF_8))
            );
            try {
                translog.sync();
                fail("io exception expected");
            } catch (TranslogUploadFailedException e) {
                assertTrue("at least one operation pending", translog.syncNeeded());
            }
        }
        assertTrue(translog.isOpen());
        fail.failNever();
        translog.sync();
    }

    public void testSyncUpToStream() throws IOException {
        int iters = randomIntBetween(5, 10);
        for (int i = 0; i < iters; i++) {
            int translogOperations = randomIntBetween(10, 100);
            int count = 0;
            ArrayList<Translog.Location> locations = new ArrayList<>();
            for (int op = 0; op < translogOperations; op++) {
                if (rarely()) {
                    translog.rollGeneration();
                }
                final Translog.Location location = translog.add(
                    new Translog.Index("" + op, op, primaryTerm.get(), Integer.toString(++count).getBytes(Charset.forName("UTF-8")))
                );
                locations.add(location);
            }
            Collections.shuffle(locations, random());
            if (randomBoolean()) {
                assertTrue("at least one operation pending", translog.syncNeeded());
                assertTrue("this operation has not been synced", translog.ensureSynced(locations.stream()));
                // we are the last location so everything should be synced
                assertFalse("the last call to ensureSycned synced all previous ops", translog.syncNeeded());
            } else if (rarely()) {
                translog.rollGeneration();
                // not syncing now
                assertFalse("location is from a previous translog - already synced", translog.ensureSynced(locations.stream()));
                assertFalse("no sync needed since no operations in current translog", translog.syncNeeded());
            } else {
                translog.sync();
                assertFalse("translog has been synced already", translog.ensureSynced(locations.stream()));
            }

            RemoteTranslogTransferTracker statsTracker = translog.getRemoteTranslogTracker();
            assertUploadStatsNoFailures(statsTracker);
            assertDownloadStatsNoDownloads(statsTracker);

            for (Translog.Location location : locations) {
                assertFalse("all of the locations should be synced: " + location, translog.ensureSynced(location));
            }
        }
    }

    public void testLocationComparison() throws IOException {
        List<Translog.Location> locations = new ArrayList<>();
        int translogOperations = randomIntBetween(10, 100);
        int count = 0;
        for (int op = 0; op < translogOperations; op++) {
            locations.add(
                translog.add(
                    new Translog.Index("" + op, op, primaryTerm.get(), Integer.toString(++count).getBytes(Charset.forName("UTF-8")))
                )
            );
            if (randomBoolean()) {
                translog.ensureSynced(locations.get(op));
            }
            if (rarely() && translogOperations > op + 1) {
                translog.rollGeneration();
            }
        }
        Collections.shuffle(locations, random());
        Translog.Location max = locations.get(0);
        for (Translog.Location location : locations) {
            max = max(max, location);
        }

        try (Translog.Snapshot snap = new TestTranslog.SortedSnapshot(translog.newSnapshot())) {
            Translog.Operation next;
            Translog.Operation maxOp = null;
            while ((next = snap.next()) != null) {
                maxOp = next;
            }
            assertNotNull(maxOp);
            assertEquals(maxOp.getSource().source.utf8ToString(), Integer.toString(count));
        }
    }

    public static Translog.Location max(Translog.Location a, Translog.Location b) {
        if (a.compareTo(b) > 0) {
            return a;
        }
        return b;
    }

    public void testTranslogWriter() throws IOException {
        final TranslogWriter writer = translog.createWriter(translog.currentFileGeneration() + 1);
        final Set<Long> persistedSeqNos = new HashSet<>();
        persistedSeqNoConsumer.set(persistedSeqNos::add);
        final int numOps = scaledRandomIntBetween(8, 250000);
        final Set<Long> seenSeqNos = new HashSet<>();
        boolean opsHaveValidSequenceNumbers = randomBoolean();
        for (int i = 0; i < numOps; i++) {
            byte[] bytes = new byte[4];
            DataOutput out = EndiannessReverserUtil.wrapDataOutput(new ByteArrayDataOutput(bytes));
            out.writeInt(i);
            long seqNo;
            do {
                seqNo = opsHaveValidSequenceNumbers ? randomNonNegativeLong() : SequenceNumbers.UNASSIGNED_SEQ_NO;
                opsHaveValidSequenceNumbers = opsHaveValidSequenceNumbers || !rarely();
            } while (seenSeqNos.contains(seqNo));
            if (seqNo != SequenceNumbers.UNASSIGNED_SEQ_NO) {
                seenSeqNos.add(seqNo);
            }
            writer.add(ReleasableBytesReference.wrap(new BytesArray(bytes)), seqNo);
        }
        assertThat(persistedSeqNos, empty());
        writer.sync();
        persistedSeqNos.remove(SequenceNumbers.UNASSIGNED_SEQ_NO);
        assertEquals(seenSeqNos, persistedSeqNos);

        final BaseTranslogReader reader = randomBoolean()
            ? writer
            : translog.openReader(writer.path(), Checkpoint.read(translog.location().resolve(Translog.CHECKPOINT_FILE_NAME)));
        for (int i = 0; i < numOps; i++) {
            ByteBuffer buffer = ByteBuffer.allocate(4);
            reader.readBytes(buffer, reader.getFirstOperationOffset() + 4 * i);
            buffer.flip();
            final int value = buffer.getInt();
            assertEquals(i, value);
        }
        final long minSeqNo = seenSeqNos.stream().min(Long::compareTo).orElse(SequenceNumbers.NO_OPS_PERFORMED);
        final long maxSeqNo = seenSeqNos.stream().max(Long::compareTo).orElse(SequenceNumbers.NO_OPS_PERFORMED);
        assertThat(reader.getCheckpoint().minSeqNo, equalTo(minSeqNo));
        assertThat(reader.getCheckpoint().maxSeqNo, equalTo(maxSeqNo));

        byte[] bytes = new byte[4];
        DataOutput out = EndiannessReverserUtil.wrapDataOutput(new ByteArrayDataOutput(bytes));
        out.writeInt(2048);
        writer.add(ReleasableBytesReference.wrap(new BytesArray(bytes)), randomNonNegativeLong());

        if (reader instanceof TranslogReader) {
            ByteBuffer buffer = ByteBuffer.allocate(4);
            try {
                reader.readBytes(buffer, reader.getFirstOperationOffset() + 4 * numOps);
                fail("read past EOF?");
            } catch (EOFException ex) {
                // expected
            }
            ((TranslogReader) reader).close();
        } else {
            // live reader!
            ByteBuffer buffer = ByteBuffer.allocate(4);
            final long pos = reader.getFirstOperationOffset() + 4 * numOps;
            reader.readBytes(buffer, pos);
            buffer.flip();
            final int value = buffer.getInt();
            assertEquals(2048, value);
        }
        IOUtils.close(writer);
    }

    public void testTranslogWriterCanFlushInAddOrReadCall() throws IOException {
        final TranslogConfig config = getConfig(1);
        final Set<Long> persistedSeqNos = new HashSet<>();
        writeCalls = new AtomicInteger();
        final ChannelFactory channelFactory = getChannelFactory();
        String translogUUID = Translog.createEmptyTranslog(
            config.getTranslogPath(),
            SequenceNumbers.NO_OPS_PERFORMED,
            shardId,
            channelFactory,
            primaryTerm.get()
        );

        try (
            Translog translog = new RemoteFsTranslog(
                config,
                translogUUID,
                new DefaultTranslogDeletionPolicy(-1, -1, 0),
                () -> SequenceNumbers.NO_OPS_PERFORMED,
                primaryTerm::get,
                persistedSeqNos::add,
                repository,
                threadPool,
                () -> Boolean.TRUE,
                new RemoteTranslogTransferTracker(shardId, 10),
                DefaultRemoteStoreSettings.INSTANCE,
                TranslogOperationHelper.DEFAULT,
                channelFactory,
                false
            )
        ) {
            TranslogWriter writer = translog.getCurrent();
            int initialWriteCalls = writeCalls.get();
            byte[] bytes = new byte[256];
            writer.add(ReleasableBytesReference.wrap(new BytesArray(bytes)), 1);
            writer.add(ReleasableBytesReference.wrap(new BytesArray(bytes)), 2);
            writer.add(ReleasableBytesReference.wrap(new BytesArray(bytes)), 3);
            writer.add(ReleasableBytesReference.wrap(new BytesArray(bytes)), 4);
            assertThat(persistedSeqNos, empty());
            assertEquals(initialWriteCalls, writeCalls.get());

            if (randomBoolean()) {
                // Since the buffer is full, this will flush before performing the add.
                writer.add(ReleasableBytesReference.wrap(new BytesArray(bytes)), 5);
                assertThat(persistedSeqNos, empty());
                assertThat(writeCalls.get(), greaterThan(initialWriteCalls));
            } else {
                // Will flush on read
                writer.readBytes(ByteBuffer.allocate(256), 0);
                assertThat(persistedSeqNos, empty());
                assertThat(writeCalls.get(), greaterThan(initialWriteCalls));

                // Add after we the read flushed the buffer
                writer.add(ReleasableBytesReference.wrap(new BytesArray(bytes)), 5);
            }

            writer.sync();

            // Sequence numbers are marked as persisted after sync
            assertThat(persistedSeqNos, contains(1L, 2L, 3L, 4L, 5L));
        }
    }

    public void testTranslogWriterFsyncDisabledInRemoteFsTranslog() throws IOException {
        Path tempDir = createTempDir();
        final TranslogConfig temp = getTranslogConfig(tempDir);
        final TranslogConfig config = new TranslogConfig(
            temp.getShardId(),
            temp.getTranslogPath(),
            temp.getIndexSettings(),
            temp.getBigArrays(),
            new ByteSizeValue(1, ByteSizeUnit.KB),
            "",
            false
        );

        final Set<Long> persistedSeqNos = new HashSet<>();
        final AtomicInteger translogFsyncCalls = new AtomicInteger();
        final AtomicInteger checkpointFsyncCalls = new AtomicInteger();

        final ChannelFactory channelFactory = (file, openOption) -> {
            FileChannel delegate = FileChannel.open(file, openOption);
            boolean success = false;
            try {
                // don't do partial writes for checkpoints we rely on the fact that the bytes are written as an atomic operation
                final boolean isCkpFile = file.getFileName().toString().endsWith(".ckp");

                final FileChannel channel;
                if (isCkpFile) {
                    channel = new FilterFileChannel(delegate) {
                        @Override
                        public void force(boolean metaData) throws IOException {
                            checkpointFsyncCalls.incrementAndGet();
                        }
                    };
                } else {
                    channel = new FilterFileChannel(delegate) {

                        @Override
                        public void force(boolean metaData) throws IOException {
                            translogFsyncCalls.incrementAndGet();
                        }
                    };
                }
                success = true;
                return channel;
            } finally {
                if (success == false) {
                    IOUtils.closeWhileHandlingException(delegate);
                }
            }
        };

        String translogUUID = Translog.createEmptyTranslog(
            config.getTranslogPath(),
            SequenceNumbers.NO_OPS_PERFORMED,
            shardId,
            channelFactory,
            primaryTerm.get()
        );

        try (
            Translog translog = new RemoteFsTranslog(
                config,
                translogUUID,
                new DefaultTranslogDeletionPolicy(-1, -1, 0),
                () -> SequenceNumbers.NO_OPS_PERFORMED,
                primaryTerm::get,
                persistedSeqNos::add,
                repository,
                threadPool,
                () -> Boolean.TRUE,
                new RemoteTranslogTransferTracker(shardId, 10),
                DefaultRemoteStoreSettings.INSTANCE,
                TranslogOperationHelper.DEFAULT,
                channelFactory,
                false
            )
        ) {
            TranslogWriter writer = translog.getCurrent();
            byte[] bytes = new byte[256];
            writer.add(ReleasableBytesReference.wrap(new BytesArray(bytes)), 1);
            writer.add(ReleasableBytesReference.wrap(new BytesArray(bytes)), 2);
            writer.add(ReleasableBytesReference.wrap(new BytesArray(bytes)), 3);
            writer.add(ReleasableBytesReference.wrap(new BytesArray(bytes)), 4);
            writer.sync();
            // Fsync is still enabled during empty translog creation.
            assertEquals(2, checkpointFsyncCalls.get());
            assertEquals(1, translogFsyncCalls.get());
            // Sequence numbers are marked as persisted after sync
            assertThat(persistedSeqNos, contains(1L, 2L, 3L, 4L));
        }
    }

    public void testCloseIntoReader() throws IOException {
        try (TranslogWriter writer = translog.createWriter(translog.currentFileGeneration() + 1)) {
            final int numOps = randomIntBetween(8, 128);
            for (int i = 0; i < numOps; i++) {
                final byte[] bytes = new byte[4];
                final DataOutput out = EndiannessReverserUtil.wrapDataOutput(new ByteArrayDataOutput(bytes));
                out.writeInt(i);
                writer.add(ReleasableBytesReference.wrap(new BytesArray(bytes)), randomNonNegativeLong());
            }
            writer.sync();
            final Long expectedContentChecksum;
            {
                // The footer carries the checksum of header + operations, i.e. of everything the writer has
                // synced so far; capture it before closeIntoReader folds the footer bytes into the writer's checksum.
                final Checkpoint syncedCheckpoint = writer.getCheckpoint();
                expectedContentChecksum = Long.valueOf(checksumOf(writer.path(), syncedCheckpoint.offset));
            }
            TranslogReader reader = writer.closeIntoReader();
            final Checkpoint writerCheckpoint = writer.getCheckpoint();
            try {
                // The footer must live past the checkpoint offset so that pre-footer readers never see it.
                assertEquals(writerCheckpoint.offset + TranslogFooter.footerLength(), Files.size(reader.path()));
                assertEquals(writerCheckpoint.offset, reader.sizeInBytes());
                assertEquals(expectedContentChecksum, reader.getTranslogContentChecksum());
                assertEquals(Long.valueOf(checksumOf(writer.path(), Files.size(writer.path()))), reader.getTranslogChecksum());

                if (randomBoolean()) {
                    reader.close();
                    reader = translog.openReader(reader.path(), writerCheckpoint);
                    // A re-opened reader recovers the content checksum from the footer but cannot know the
                    // whole-file checksum.
                    assertEquals(expectedContentChecksum, reader.getTranslogContentChecksum());
                    assertNull(reader.getTranslogChecksum());
                }
                for (int i = 0; i < numOps; i++) {
                    final ByteBuffer buffer = ByteBuffer.allocate(4);
                    reader.readBytes(buffer, reader.getFirstOperationOffset() + 4 * i);
                    buffer.flip();
                    final int value = buffer.getInt();
                    assertEquals(i, value);
                }

                // Reading at or past the checkpoint offset is EOF: the footer is not addressable through the reader.
                final TranslogReader finalReader = reader;
                assertThrows(
                    EOFException.class,
                    () -> finalReader.readBytes(ByteBuffer.allocate(4), finalReader.getFirstOperationOffset() + numOps * 4)
                );
                assertThrows(
                    EOFException.class,
                    () -> finalReader.readBytes(ByteBuffer.allocate(8), finalReader.getFirstOperationOffset() + numOps * 4 - 4)
                );

                // Validate the raw footer bytes.
                ByteBuffer footerBuffer = ByteBuffer.allocate(TranslogFooter.footerLength());
                Channels.readFromFileChannelWithEofException(reader.channel, writerCheckpoint.offset, footerBuffer);
                footerBuffer.flip();
                assertEquals(CodecUtil.FOOTER_MAGIC, footerBuffer.getInt());
                assertEquals(TranslogFooter.CHECKSUM_ALGORITHM_CRC32, footerBuffer.getInt());
                assertEquals(expectedContentChecksum.longValue(), footerBuffer.getLong());
                assertEquals(expectedContentChecksum, TranslogFooter.readChecksum(reader.path(), writerCheckpoint.offset));

                final Checkpoint readerCheckpoint = reader.getCheckpoint();
                assertThat(readerCheckpoint, equalTo(writerCheckpoint));
            } finally {
                IOUtils.close(reader);
            }
        }
    }

    /** CRC32 of the first {@code length} bytes of {@code path}, the algorithm used by {@link TranslogCheckedContainer}. */
    private static long checksumOf(Path path, long length) throws IOException {
        byte[] bytes = Files.readAllBytes(path);
        CRC32 crc = new CRC32();
        crc.update(bytes, 0, Math.toIntExact(length));
        return crc.getValue();
    }

    public void testDownloadWithRetries() throws IOException {
        long generation = 1, primaryTerm = 1;
        Path location = createTempDir();
        TranslogTransferMetadata translogTransferMetadata = new TranslogTransferMetadata(primaryTerm, generation, generation, 1);
        Map<String, String> generationToPrimaryTermMapper = new HashMap<>();
        Map<String, String> generationToChecksumMapper = new HashMap<>();
        generationToPrimaryTermMapper.put(String.valueOf(generation), String.valueOf(primaryTerm));
        translogTransferMetadata.setGenerationToPrimaryTermMapper(generationToPrimaryTermMapper);
        translogTransferMetadata.setGenerationToChecksumMapper(generationToChecksumMapper);

        TranslogTransferManager mockTransfer = mock(TranslogTransferManager.class);
        RemoteTranslogTransferTracker remoteTranslogTransferTracker = mock(RemoteTranslogTransferTracker.class);
        when(mockTransfer.readMetadata(0)).thenReturn(translogTransferMetadata);
        when(mockTransfer.getRemoteTranslogTransferTracker()).thenReturn(remoteTranslogTransferTracker);

        // Always File not found
        when(mockTransfer.downloadTranslogIfChanged(any(), any(), any(), any())).thenThrow(new NoSuchFileException("File not found"));
        TranslogTransferManager finalMockTransfer = mockTransfer;
        assertThrows(NoSuchFileException.class, () -> RemoteFsTranslog.download(finalMockTransfer, location, logger, false, 0));

        // File not found in first attempt . File found in second attempt.
        mockTransfer = mock(TranslogTransferManager.class);
        when(mockTransfer.readMetadata()).thenReturn(translogTransferMetadata);
        when(mockTransfer.getRemoteTranslogTransferTracker()).thenReturn(remoteTranslogTransferTracker);
        String msg = "File not found";
        Exception toThrow = randomBoolean() ? new NoSuchFileException(msg) : new FileNotFoundException(msg);
        when(mockTransfer.downloadTranslogIfChanged(any(), any(), any(), any())).thenThrow(toThrow).thenReturn(true);

        AtomicLong downloadCounter = new AtomicLong();
        doAnswer(invocation -> {
            if (downloadCounter.incrementAndGet() <= 1) {
                throw new NoSuchFileException("File not found");
            } else if (downloadCounter.get() == 2) {
                Files.createFile(location.resolve(Translog.getCommitCheckpointFileName(generation)));
            }
            return true;
        }).when(mockTransfer).downloadTranslogIfChanged(any(), any(), any(), any());

        // no exception thrown
        RemoteFsTranslog.download(mockTransfer, location, logger, false, 0);
    }

    // No translog data in local as well as remote, we skip creating empty translog
    public void testDownloadWithNoTranslogInLocalAndRemote() throws IOException {
        Path location = createTempDir();

        TranslogTransferManager mockTransfer = mock(TranslogTransferManager.class);
        RemoteTranslogTransferTracker remoteTranslogTransferTracker = mock(RemoteTranslogTransferTracker.class);
        when(mockTransfer.readMetadata()).thenReturn(null);
        when(mockTransfer.getRemoteTranslogTransferTracker()).thenReturn(remoteTranslogTransferTracker);

        Path[] filesBeforeDownload = FileSystemUtils.files(location);
        RemoteFsTranslog.download(mockTransfer, location, logger, false, 0);
        assertEquals(filesBeforeDownload, FileSystemUtils.files(location));
    }

    // No translog data in remote but non-empty translog is present in local. In this case, we delete all the files
    // from local file system and create empty translog
    public void testDownloadWithTranslogOnlyInLocal() throws IOException {
        TranslogTransferManager mockTransfer = mock(TranslogTransferManager.class);
        RemoteTranslogTransferTracker remoteTranslogTransferTracker = mock(RemoteTranslogTransferTracker.class);
        when(mockTransfer.readMetadata()).thenReturn(null);
        when(mockTransfer.getRemoteTranslogTransferTracker()).thenReturn(remoteTranslogTransferTracker);

        Path location = createTempDir();
        for (Path file : FileSystemUtils.files(translogDir)) {
            Files.copy(file, location.resolve(file.getFileName()));
        }

        Checkpoint existingCheckpoint = Translog.readCheckpoint(location);

        TranslogTransferManager finalMockTransfer = mockTransfer;
        RemoteFsTranslog.download(finalMockTransfer, location, logger, false, 0);

        Path[] filesPostDownload = FileSystemUtils.files(location);
        assertEquals(2, filesPostDownload.length);
        assertTrue(
            filesPostDownload[0].getFileName().toString().contains("translog.ckp")
                || filesPostDownload[1].getFileName().toString().contains("translog.ckp")
        );

        Checkpoint newEmptyTranslogCheckpoint = Translog.readCheckpoint(location);
        // Verify that the new checkpoint points to empty translog
        assertTrue(
            newEmptyTranslogCheckpoint.generation == newEmptyTranslogCheckpoint.minTranslogGeneration
                && newEmptyTranslogCheckpoint.minSeqNo == SequenceNumbers.NO_OPS_PERFORMED
                && newEmptyTranslogCheckpoint.maxSeqNo == SequenceNumbers.NO_OPS_PERFORMED
                && newEmptyTranslogCheckpoint.numOps == 0
        );
        assertTrue(newEmptyTranslogCheckpoint.generation > existingCheckpoint.generation);
        assertEquals(newEmptyTranslogCheckpoint.globalCheckpoint, existingCheckpoint.globalCheckpoint);
    }

    // No translog data in remote and empty translog in local. We skip creating another empty translog
    public void testDownloadWithEmptyTranslogOnlyInLocal() throws IOException {
        TranslogTransferManager mockTransfer = mock(TranslogTransferManager.class);
        RemoteTranslogTransferTracker remoteTranslogTransferTracker = mock(RemoteTranslogTransferTracker.class);
        when(mockTransfer.readMetadata()).thenReturn(null);
        when(mockTransfer.getRemoteTranslogTransferTracker()).thenReturn(remoteTranslogTransferTracker);

        Path location = createTempDir();
        for (Path file : FileSystemUtils.files(translogDir)) {
            Files.copy(file, location.resolve(file.getFileName()));
        }

        TranslogTransferManager finalMockTransfer = mockTransfer;

        // download first time will ensure creating empty translog
        RemoteFsTranslog.download(finalMockTransfer, location, logger, false, 0);
        Path[] filesPostFirstDownload = FileSystemUtils.files(location);

        // download on empty translog should be a no-op
        RemoteFsTranslog.download(finalMockTransfer, location, logger, false, 0);
        Path[] filesPostSecondDownload = FileSystemUtils.files(location);

        assertArrayEquals(filesPostFirstDownload, filesPostSecondDownload);
    }

    /**
     * Writes a closed translog generation (header + a few operation bytes + footer) and its checkpoint file at
     * {@code location}, exactly as {@link TranslogWriter#closeIntoReader()} would leave them. Returns the
     * content checksum that ended up in the footer.
     */
    private long createTranslogGeneration(Path location, long generation) throws IOException {
        return TestTranslog.createTranslogGeneration(random(), location, generation, true);
    }

    private TranslogTransferManager mockTransferManagerFor(TranslogTransferMetadata metadata) throws IOException {
        TranslogTransferManager mockTransfer = mock(TranslogTransferManager.class);
        when(mockTransfer.readMetadata(0)).thenReturn(metadata);
        when(mockTransfer.getRemoteTranslogTransferTracker()).thenReturn(mock(RemoteTranslogTransferTracker.class));
        return mockTransfer;
    }

    private static TranslogTransferMetadata metadataFor(long minGeneration, long maxGeneration, Map<Long, Long> checksums) {
        TranslogTransferMetadata metadata = new TranslogTransferMetadata(
            1,
            maxGeneration,
            minGeneration,
            Math.toIntExact(maxGeneration - minGeneration + 1)
        );
        Map<String, String> generationToPrimaryTermMapper = new HashMap<>();
        for (long g = minGeneration; g <= maxGeneration; g++) {
            generationToPrimaryTermMapper.put(String.valueOf(g), "1");
        }
        Map<String, String> generationToChecksumMapper = new HashMap<>();
        checksums.forEach((g, c) -> generationToChecksumMapper.put(String.valueOf(g), String.valueOf(c)));
        metadata.setGenerationToPrimaryTermMapper(generationToPrimaryTermMapper);
        metadata.setGenerationToChecksumMapper(generationToChecksumMapper);
        return metadata;
    }

    /**
     * The advertised checksum for each generation is handed to the transfer manager, which owns the decision to
     * reuse the local copy; a generation it reports as reused is not downloaded and counts as skipped.
     */
    public void testIncrementalDownloadSkipsMatchingGeneration() throws IOException {
        Path location = createTempDir();
        long checksum = createTranslogGeneration(location, 1);
        TranslogTransferManager mockTransfer = mockTransferManagerFor(metadataFor(1, 1, Map.of(1L, checksum)));
        when(mockTransfer.downloadTranslogIfChanged("1", "1", location, String.valueOf(checksum))).thenReturn(false);

        RemoteFsTranslog.download(mockTransfer, location, logger, false, 0);

        verify(mockTransfer).downloadTranslogIfChanged("1", "1", location, String.valueOf(checksum));
        verify(mockTransfer, times(0)).downloadTranslog(any(), any(), any());
        // translog.ckp is re-derived from the latest generation's checkpoint.
        assertTrue(Files.exists(location.resolve(Translog.CHECKPOINT_FILE_NAME)));
    }

    /**
     * Only the generations the manager reports as downloaded are counted as such; the one already present is kept.
     */
    public void testIncrementalDownloadFetchesOnlyMissingGenerations() throws IOException {
        Path location = createTempDir();
        long checksum1 = createTranslogGeneration(location, 1);
        TranslogTransferManager mockTransfer = mockTransferManagerFor(metadataFor(1, 2, Map.of(1L, checksum1, 2L, 5678L)));
        when(mockTransfer.downloadTranslogIfChanged("1", "1", location, String.valueOf(checksum1))).thenReturn(false);
        AtomicLong downloadCounter = new AtomicLong();
        doAnswer(invocation -> {
            downloadCounter.incrementAndGet();
            createTranslogGeneration(location, 2);
            return true;
        }).when(mockTransfer).downloadTranslogIfChanged("1", "2", location, "5678");

        RemoteFsTranslog.download(mockTransfer, location, logger, false, 0);

        assertEquals(1, downloadCounter.get());
        verify(mockTransfer).downloadTranslogIfChanged("1", "1", location, String.valueOf(checksum1));
        verify(mockTransfer).downloadTranslogIfChanged("1", "2", location, "5678");
        // A generation the remote does not advertise a checksum for is passed through with null.
        TranslogTransferManager noChecksum = mockTransferManagerFor(metadataFor(1, 1, Map.of()));
        RemoteFsTranslog.download(noChecksum, location, logger, false, 0);
        verify(noChecksum).downloadTranslogIfChanged("1", "1", location, null);
    }

    /**
     * Metadata whose minimum generation exceeds its maximum would make the reconciliation loop a no-op and the final
     * translog.ckp copy fail with an opaque NoSuchFileException after all retries; it is rejected up front instead.
     */
    public void testDownloadRejectsInvertedGenerationRange() throws IOException {
        Path location = createTempDir();
        TranslogTransferMetadata inverted = new TranslogTransferMetadata(1, 3, 5, 0);
        inverted.setGenerationToPrimaryTermMapper(Map.of());
        inverted.setGenerationToChecksumMapper(Map.of());
        TranslogTransferManager mockTransfer = mockTransferManagerFor(inverted);

        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> RemoteFsTranslog.download(mockTransfer, location, logger, false, 0)
        );
        assertThat(e.getMessage(), containsString("min generation [5] greater than max generation [3]"));
        verify(mockTransfer, times(1)).readMetadata(0);
        verify(mockTransfer, times(0)).downloadTranslogIfChanged(any(), any(), any(), any());
    }

    /**
     * A stale top-level translog.ckp is removed with the other out-of-range files before the download starts, so a
     * download that fails leaves the directory without one rather than with a checkpoint naming a generation from a
     * previous remote state; a successful download recreates it from the latest generation's checkpoint.
     */
    public void testStaleTopLevelCheckpointIsRemovedUpFrontAndRecreated() throws IOException {
        Path location = createTempDir();
        createTranslogGeneration(location, 1);
        long checksum2 = createTranslogGeneration(location, 2);
        Files.write(location.resolve(Translog.CHECKPOINT_FILE_NAME), randomByteArrayOfLength(randomIntBetween(8, 32)));

        // A failing download has already removed the stale checkpoint.
        TranslogTransferManager failing = mockTransferManagerFor(metadataFor(2, 2, Map.of(2L, checksum2)));
        when(failing.downloadTranslogIfChanged("1", "2", location, String.valueOf(checksum2))).thenThrow(new IOException("boom"));
        expectThrows(IOException.class, () -> RemoteFsTranslog.download(failing, location, logger, false, 0));
        assertFalse(Files.exists(location.resolve(Translog.CHECKPOINT_FILE_NAME)));

        // A successful one recreates it from the latest generation's checkpoint.
        TranslogTransferManager succeeding = mockTransferManagerFor(metadataFor(2, 2, Map.of(2L, checksum2)));
        when(succeeding.downloadTranslogIfChanged("1", "2", location, String.valueOf(checksum2))).thenReturn(false);
        RemoteFsTranslog.download(succeeding, location, logger, false, 0);
        assertArrayEquals(
            Files.readAllBytes(location.resolve(Translog.getCommitCheckpointFileName(2))),
            Files.readAllBytes(location.resolve(Translog.CHECKPOINT_FILE_NAME))
        );
    }

    /**
     * Files outside the remote generation range, and files that are not translog files at all, are removed before
     * the download reconciles the remaining generations.
     */
    public void testIncrementalDownloadRemovesGenerationsOutsideRemoteRange() throws IOException {
        Path location = createTempDir();
        createTranslogGeneration(location, 1);
        long checksum2 = createTranslogGeneration(location, 2);
        createTranslogGeneration(location, 3);
        Files.createFile(location.resolve("unrelated.tmp"));
        Files.createFile(location.resolve(Translog.CHECKPOINT_FILE_NAME));
        TranslogTransferManager mockTransfer = mockTransferManagerFor(metadataFor(2, 2, Map.of(2L, checksum2)));
        when(mockTransfer.downloadTranslogIfChanged("1", "2", location, String.valueOf(checksum2))).thenReturn(false);

        RemoteFsTranslog.download(mockTransfer, location, logger, false, 0);

        verify(mockTransfer).downloadTranslogIfChanged("1", "2", location, String.valueOf(checksum2));
        verify(mockTransfer, times(0)).downloadTranslog(any(), any(), any());
        Set<String> remaining = Arrays.stream(FileSystemUtils.files(location))
            .map(p -> p.getFileName().toString())
            .collect(Collectors.toSet());
        assertEquals(Set.of(Translog.getFilename(2), Translog.getCommitCheckpointFileName(2), Translog.CHECKPOINT_FILE_NAME), remaining);
    }

    /**
     * End to end against the real (filesystem backed) transfer manager: generations uploaded by this translog are
     * downloaded once into a fresh directory, and a second download of the same remote state fetches nothing but
     * the metadata. Corrupting one local generation makes exactly that generation download again.
     */
    public void testRepeatedDownloadReusesLocalGenerations() throws IOException {
        ArrayList<Translog.Operation> ops = new ArrayList<>();
        int numOps = randomIntBetween(2, 6);
        for (int i = 0; i < numOps; i++) {
            addToTranslogAndListAndUpload(
                translog,
                ops,
                new Translog.Index(String.valueOf(i), i, primaryTerm.get(), new byte[] { (byte) i })
            );
        }
        TranslogTransferManager manager = Mockito.spy(translog.translogTransferManager);
        TranslogTransferMetadata remoteMetadata = manager.readMetadata();
        long minGeneration = remoteMetadata.getMinTranslogGeneration();
        long maxGeneration = remoteMetadata.getGeneration();
        int remoteGenerations = Math.toIntExact(maxGeneration - minGeneration + 1);
        // Every generation closed by a writer carries a footer and therefore advertises a checksum. The only
        // exception is the initial empty generation laid down by Translog.createEmptyTranslog, which is written
        // without a writer and is re-downloaded every time (it is header-only, a few dozen bytes).
        Set<String> withChecksum = remoteMetadata.getGenerationToChecksumMapper().keySet();
        Set<String> withoutChecksum = new HashSet<>();
        for (long g = minGeneration; g <= maxGeneration; g++) {
            if (withChecksum.contains(String.valueOf(g)) == false) {
                withoutChecksum.add(String.valueOf(g));
            }
        }
        assertThat(withoutChecksum, anyOf(empty(), contains(String.valueOf(minGeneration))));
        assertFalse(withChecksum.isEmpty());

        Path location = createTempDir();
        RemoteFsTranslog.download(manager, location, logger, false, 0);
        verify(manager, times(remoteGenerations)).downloadTranslog(any(), any(), any());
        Map<String, byte[]> contentAfterFirst = new HashMap<>();
        for (Path file : FileSystemUtils.files(location)) {
            contentAfterFirst.put(file.getFileName().toString(), Files.readAllBytes(file));
        }

        // Same remote state, same local directory: only footer-less generations are fetched again, files are untouched.
        Mockito.clearInvocations(manager);
        RemoteFsTranslog.download(manager, location, logger, false, 0);
        verify(manager, times(withoutChecksum.size())).downloadTranslog(any(), any(), any());
        for (String generation : withChecksum) {
            verify(manager, times(0)).downloadTranslog(any(), Mockito.eq(generation), any());
        }
        for (Path file : FileSystemUtils.files(location)) {
            assertArrayEquals(
                file.getFileName().toString(),
                contentAfterFirst.get(file.getFileName().toString()),
                Files.readAllBytes(file)
            );
        }

        // Damage one local generation's footer checksum: that generation is re-downloaded, and it comes back intact.
        String damaged = randomFrom(new ArrayList<>(withChecksum));
        Path damagedPath = location.resolve(Translog.getFilename(Long.parseLong(damaged)));
        byte[] damagedBytes = Files.readAllBytes(damagedPath);
        damagedBytes[damagedBytes.length - 1] ^= 0x1;
        Files.write(damagedPath, damagedBytes);
        Mockito.clearInvocations(manager);
        RemoteFsTranslog.download(manager, location, logger, false, 0);
        verify(manager, times(withoutChecksum.size() + 1)).downloadTranslog(any(), any(), any());
        verify(manager).downloadTranslog(any(), Mockito.eq(damaged), any());
        assertArrayEquals(contentAfterFirst.get(damagedPath.getFileName().toString()), Files.readAllBytes(damagedPath));
    }

    public void testSyncWithGlobalCheckpointUpdate() throws IOException {
        ArrayList<Translog.Operation> ops = new ArrayList<>();
        addToTranslogAndListAndUpload(translog, ops, new Translog.Index("1", 0, primaryTerm.get(), new byte[] { 1 }));
        addToTranslogAndListAndUpload(translog, ops, new Translog.Index("2", 1, primaryTerm.get(), new byte[] { 2 }));

        // Set a global checkpoint
        long initialGlobalCheckpoint = 1L;
        globalCheckpoint.set(initialGlobalCheckpoint);

        // Sync the translog
        translog.sync();

        // Verify that the globalCheckpointSynced is updated
        assertEquals(initialGlobalCheckpoint, ((RemoteFsTranslog) translog).getLastSyncedCheckpoint().globalCheckpoint);

        // Update global checkpoint
        long newGlobalCheckpoint = 2L;
        globalCheckpoint.set(newGlobalCheckpoint);

        // Add a new operation and sync
        addToTranslogAndListAndUpload(translog, ops, new Translog.Index("3", 2, primaryTerm.get(), new byte[] { 3 }));
        translog.sync();

        // Verify that the globalCheckpointSynced is updated to the new value
        assertEquals(newGlobalCheckpoint, ((RemoteFsTranslog) translog).getLastSyncedCheckpoint().globalCheckpoint);
    }

    public void testSyncNeededWithGlobalCheckpointUpdate() throws IOException {
        ArrayList<Translog.Operation> ops = new ArrayList<>();
        addToTranslogAndListAndUpload(translog, ops, new Translog.Index("1", 0, primaryTerm.get(), new byte[] { 1 }));

        // Set initial global checkpoint
        long initialGlobalCheckpoint = 0L;
        globalCheckpoint.set(initialGlobalCheckpoint);

        // Sync the translog
        translog.sync();

        // Verify that sync is not needed
        assertFalse(translog.syncNeeded());

        // Update global checkpoint
        long newGlobalCheckpoint = 1L;
        globalCheckpoint.set(newGlobalCheckpoint);

        // Verify that sync is now needed due to global checkpoint update
        assertTrue(translog.syncNeeded());

        // Sync again
        translog.sync();

        // Verify that sync is not needed after syncing
        assertFalse(translog.syncNeeded());
    }

    public void testGlobalCheckpointUpdateDuringClose() throws IOException {
        ArrayList<Translog.Operation> ops = new ArrayList<>();
        addToTranslogAndListAndUpload(translog, ops, new Translog.Index("1", 0, primaryTerm.get(), new byte[] { 1 }));

        // Set initial global checkpoint
        long initialGlobalCheckpoint = 0L;
        globalCheckpoint.set(initialGlobalCheckpoint);

        // Sync the translog
        translog.sync();

        // Update global checkpoint
        long newGlobalCheckpoint = 1L;
        globalCheckpoint.set(newGlobalCheckpoint);

        // Close the translog
        translog.close();

        // Verify that the last synced checkpoint includes the updated global checkpoint
        assertEquals(newGlobalCheckpoint, ((RemoteFsTranslog) translog).getLastSyncedCheckpoint().globalCheckpoint);
    }

    /**
     * Creates a repository that is isolated from the one backing {@link #translog}, so that a second translog
     * instance for the same shard id does not collide with it on remote paths.
     */
    private BlobStoreRepository createIsolatedRepository() {
        // createRepository() rebinds the shared fail/slowDown switches; keep the ones the setUp translog observes.
        final TestTranslog.FailSwitch currentFail = fail;
        final TestTranslog.SlowDownWriteSwitch currentSlowDown = slowDown;
        try {
            return createRepository();
        } finally {
            fail = currentFail;
            slowDown = currentSlowDown;
        }
    }

    /**
     * Creates a second translog instance for the same shard, on its own repository, with remote store fencing
     * enabled. The caller owns closing it.
     */
    private RemoteFsTranslog createFencedTranslog(String nodeId, BlobStoreRepository fencedRepository) throws IOException {
        Path path = createTempDir();
        String translogUUID = Translog.createEmptyTranslog(path, SequenceNumbers.NO_OPS_PERFORMED, shardId, primaryTerm.get());
        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, org.opensearch.Version.CURRENT)
            .put(IndexMetadata.SETTING_REPLICATION_TYPE, ReplicationType.SEGMENT)
            .put(IndexMetadata.SETTING_REMOTE_STORE_ENABLED, true)
            .put(IndexMetadata.SETTING_REMOTE_STORE_FENCING_ENABLED, true)
            .build();
        TranslogConfig config = getTranslogConfig(path, settings, nodeId);
        return new RemoteFsTranslog(
            config,
            translogUUID,
            createTranslogDeletionPolicy(config.getIndexSettings()),
            () -> globalCheckpoint.get(),
            primaryTerm::get,
            getPersistedSeqNoConsumer(),
            fencedRepository,
            threadPool,
            primaryMode::get,
            new RemoteTranslogTransferTracker(shardId, 10),
            DefaultRemoteStoreSettings.INSTANCE,
            TranslogOperationHelper.DEFAULT,
            null,
            false
        ) {
            @Override
            protected boolean upload(long primaryTerm, long generation, long maxSeqNo) throws IOException {
                if (blockUpload.get()) {
                    blockedUploadStarted.countDown();
                    try {
                        if (releaseBlockedUpload.await(30, TimeUnit.SECONDS) == false) {
                            throw new IOException("timed out waiting to release blocked fenced upload");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException("interrupted while waiting to release blocked fenced upload", e);
                    }
                }
                return super.upload(primaryTerm, generation, maxSeqNo);
            }
        };
    }

    private BlobPath fenceDirectory(BlobStoreRepository fencedRepository) {
        return fencedRepository.basePath()
            .add(shardId.getIndex().getUUID())
            .add(String.valueOf(shardId.id()))
            .add(TRANSLOG.getName())
            .add(METADATA_DIR);
    }

    public void testFencingEnabledTranslogUploadCreatesAndAdvancesFence() throws Exception {
        BlobStoreRepository fencedRepository = createIsolatedRepository();
        BlobPath fenceDirectory = fenceDirectory(fencedRepository);
        try (RemoteFsTranslog fenced = createFencedTranslog("node-1", fencedRepository)) {
            fenced.add(new Translog.Index("1", 0, primaryTerm.get(), new byte[] { 1 }));
            fenced.sync();

            BlobContainer fenceContainer = fencedRepository.blobStore().blobContainer(fenceDirectory);
            assertTrue(fenceContainer.listBlobs().containsKey(RemoteStoreFence.fenceBlobName(primaryTerm.get())));
            VersionedBlob afterFirst = fenceContainer.readBlobWithVersion(RemoteStoreFence.fenceBlobName(primaryTerm.get()));
            String afterFirstContent = new String(afterFirst.content(), StandardCharsets.UTF_8);
            assertTrue(
                afterFirstContent,
                afterFirstContent.contains("|" + primaryTerm.get() + "|" + allocationIdOf("node-1") + "|node-1|")
            );

            fenced.add(new Translog.Index("2", 1, primaryTerm.get(), new byte[] { 1 }));
            fenced.sync();
            VersionedBlob afterSecond = fenceContainer.readBlobWithVersion(RemoteStoreFence.fenceBlobName(primaryTerm.get()));
            // The CAS chain advanced: a new version token over new content
            assertNotEquals(afterFirst.versionToken(), afterSecond.versionToken());
            assertNotEquals(afterFirstContent, new String(afterSecond.content(), StandardCharsets.UTF_8));
        }
    }

    public void testWaitingSyncSeesClosedTranslogAfterInflightUploadIsFenced() throws Exception {
        BlobStoreRepository fencedRepository = createIsolatedRepository();
        RemoteFsTranslog fenced = createFencedTranslog("node-old", fencedRepository);
        AtomicReference<Thread> backgroundUploadRef = new AtomicReference<>();
        AtomicReference<Thread> waitingSyncRef = new AtomicReference<>();
        try {
            fenced.add(new Translog.Index("0", 0, primaryTerm.get(), new byte[] { 1 }));
            fenced.sync();

            fenced.add(new Translog.Index("1", 1, primaryTerm.get(), new byte[] { 1 }));
            blockUpload.set(true);
            AtomicReference<Exception> backgroundFailure = new AtomicReference<>();
            Thread backgroundUpload = new Thread(() -> {
                try {
                    fenced.sync();
                } catch (Exception e) {
                    backgroundFailure.set(e);
                }
            }, "test-fenced-background-upload");
            backgroundUploadRef.set(backgroundUpload);
            backgroundUpload.start();
            assertTrue("background upload did not acquire the permit", blockedUploadStarted.await(30, TimeUnit.SECONDS));

            blockUpload.set(false);
            Translog.Location pending = fenced.add(new Translog.Index("2", 2, primaryTerm.get(), new byte[] { 1 }));
            AtomicReference<Exception> waitingFailure = new AtomicReference<>();
            Thread waitingSync = new Thread(() -> {
                try {
                    fenced.ensureSynced(pending);
                } catch (Exception e) {
                    waitingFailure.set(e);
                }
            }, "test-sync-waiting-behind-fenced-upload");
            waitingSyncRef.set(waitingSync);
            waitingSync.start();
            assertBusy(() -> assertThat(waitingSync.getState(), anyOf(equalTo(Thread.State.WAITING), equalTo(Thread.State.TIMED_WAITING))));

            BlobContainer fenceContainer = fencedRepository.blobStore().blobContainer(fenceDirectory(fencedRepository));
            new RemoteStoreFence(fenceContainer, allocationIdOf("node-new"), "node-new", shardId).validateAndAdvance(primaryTerm.get() + 1);
            releaseBlockedUpload.countDown();

            backgroundUpload.join(TimeUnit.SECONDS.toMillis(30));
            waitingSync.join(TimeUnit.SECONDS.toMillis(30));
            assertFalse("background upload did not finish", backgroundUpload.isAlive());
            assertFalse("waiting sync did not finish", waitingSync.isAlive());
            assertThat(backgroundFailure.get(), instanceOf(TranslogFencedException.class));
            assertThat(waitingFailure.get(), instanceOf(AlreadyClosedException.class));
            assertFalse(fenced.allUploaded().contains(Translog.getFilename(pending.generation)));
            assertEquals(1, fenced.availablePermits());
        } finally {
            releaseBlockedUpload.countDown();
            if (backgroundUploadRef.get() != null) {
                backgroundUploadRef.get().join(TimeUnit.SECONDS.toMillis(30));
            }
            if (waitingSyncRef.get() != null) {
                waitingSyncRef.get().join(TimeUnit.SECONDS.toMillis(30));
            }
            try {
                fenced.close();
            } catch (Exception e) {
                // closing a tragically-failed translog is expected to rethrow
            }
        }
    }

    public void testFencingEnabledUploadIsFencedByASecondWriter() throws Exception {
        BlobStoreRepository fencedRepository = createIsolatedRepository();
        RemoteFsTranslog fenced = createFencedTranslog("node-old", fencedRepository);
        try {
            fenced.add(new Translog.Index("1", 0, primaryTerm.get(), new byte[] { 1 }));
            fenced.sync();

            // A new primary at a higher term seals the fence out of band
            BlobContainer fenceContainer = fencedRepository.blobStore().blobContainer(fenceDirectory(fencedRepository));
            new RemoteStoreFence(fenceContainer, allocationIdOf("node-new"), "node-new", shardId).validateAndAdvance(primaryTerm.get() + 1);

            fenced.add(new Translog.Index("2", 1, primaryTerm.get(), new byte[] { 1 }));
            expectThrows(TranslogFencedException.class, fenced::sync);
            // Fencing is fatal for the shard copy: the translog is marked with a tragic event
            assertTrue(fenced.getTragicException() instanceof TranslogFencedException);
        } finally {
            try {
                fenced.close();
            } catch (Exception e) {
                // closing a tragically-failed translog is expected to rethrow
            }
        }
    }

    /**
     * A superseded copy must not delete remote generations: the trim's remote phase is gated fail-closed on fence
     * ownership (see FenceSegmentFlow.tla). The call itself stays safe - it skips, it does not throw.
     */
    public void testTrimUnreferencedReadersSkipsRemoteDeletionWhenSuperseded() throws Exception {
        BlobStoreRepository fencedRepository = createIsolatedRepository();
        try (RemoteFsTranslog fenced = createFencedTranslog("node-old", fencedRepository)) {
            fenced.add(new Translog.Index("1", 0, primaryTerm.get(), new byte[] { 1 }));
            fenced.sync();

            // A higher term takes the fence out of band.
            BlobContainer fenceContainer = fencedRepository.blobStore().blobContainer(fenceDirectory(fencedRepository));
            new RemoteStoreFence(fenceContainer, allocationIdOf("node-new"), "node-new", shardId).validateAndAdvance(primaryTerm.get() + 1);

            assertTrue(fenced.isRemoteStoreFenceSuperseded());
            fenced.trimUnreferencedReaders(); // gated: skips the remote deletion, does not throw
        }
    }

    /**
     * A copy that begins a fresh lineage - a resize (shrink/split/clone) target, or a snapshot restore into a new
     * index UUID - seals against a repository holding no fence for its shard. The seal is then simply the fresh
     * chain's create-if-absent bootstrap: nothing beyond the shard's own identity and the repository is required.
     */
    public void testSealFenceOnAFreshShardCreatesTheChain() throws Exception {
        BlobStoreRepository freshRepository = createIsolatedRepository();
        RemoteFsTranslog.sealFence(
            freshRepository,
            shardId,
            new RemoteStorePathStrategy(RemoteStoreEnums.PathType.FIXED),
            DefaultRemoteStoreSettings.INSTANCE,
            false,
            allocationIdOf("node-new"),
            "node-new",
            1
        );
        BlobContainer fenceContainer = freshRepository.blobStore().blobContainer(fenceDirectory(freshRepository));
        String created = new String(
            fenceContainer.readBlobWithVersion(RemoteStoreFence.fenceBlobName(1)).content(),
            StandardCharsets.UTF_8
        );
        assertTrue(created, created.contains("|1|" + allocationIdOf("node-new") + "|node-new|"));
    }

    /**
     * The recovery seal: a copy taking over claims the chain before it reads its restore point, which invalidates the
     * incumbent's token immediately - without the new copy having uploaded anything. This is what stops a previous
     * primary that is still alive from acknowledging writes landing after the new copy's restore point.
     */
    public void testSealFenceClaimsChainAndFencesTheIncumbent() throws Exception {
        BlobStoreRepository fencedRepository = createIsolatedRepository();
        RemoteFsTranslog incumbent = createFencedTranslog("node-old", fencedRepository);
        try {
            incumbent.add(new Translog.Index("1", 0, primaryTerm.get(), new byte[] { 1 }));
            incumbent.sync();

            // A copy recovering at a higher term seals before reading its restore point
            RemoteFsTranslog.sealFence(
                fencedRepository,
                shardId,
                new RemoteStorePathStrategy(RemoteStoreEnums.PathType.FIXED),
                DefaultRemoteStoreSettings.INSTANCE,
                false,
                allocationIdOf("node-new"),
                "node-new",
                primaryTerm.get() + 1
            );

            BlobContainer fenceContainer = fencedRepository.blobStore().blobContainer(fenceDirectory(fencedRepository));
            String sealed = new String(
                fenceContainer.readBlobWithVersion(RemoteStoreFence.fenceBlobName(primaryTerm.get() + 1)).content(),
                StandardCharsets.UTF_8
            );
            assertTrue(sealed, sealed.contains("|" + (primaryTerm.get() + 1) + "|" + allocationIdOf("node-new") + "|node-new|"));

            // The incumbent now holds a stale token and cannot acknowledge another write
            incumbent.add(new Translog.Index("2", 1, primaryTerm.get(), new byte[] { 1 }));
            expectThrows(TranslogFencedException.class, incumbent::sync);
        } finally {
            try {
                incumbent.close();
            } catch (Exception e) {
                // closing a tragically-failed translog is expected to rethrow
            }
        }
    }

    /** Sealing at a term below the fence's must be refused: that copy has already been superseded. */
    public void testSealFenceIsRefusedForAStaleTerm() throws Exception {
        BlobStoreRepository fencedRepository = createIsolatedRepository();
        try (RemoteFsTranslog incumbent = createFencedTranslog("node-current", fencedRepository)) {
            incumbent.add(new Translog.Index("1", 0, primaryTerm.get(), new byte[] { 1 }));
            incumbent.sync();

            expectThrows(
                TranslogFencedException.class,
                () -> RemoteFsTranslog.sealFence(
                    fencedRepository,
                    shardId,
                    new RemoteStorePathStrategy(RemoteStoreEnums.PathType.FIXED),
                    DefaultRemoteStoreSettings.INSTANCE,
                    false,
                    allocationIdOf("node-stale"),
                    "node-stale",
                    primaryTerm.get() - 1
                )
            );
        }
    }

    public void testBuildTranslogTransferManagerRejectsRepositoryWithoutConditionalWrites() {
        BlobContainer container = mock(BlobContainer.class);
        assertFalse(container.isConditionalWriteSupported());
        BlobStore blobStore = mock(BlobStore.class);
        when(blobStore.blobContainer(any(BlobPath.class))).thenReturn(container);
        BlobStoreRepository unsupportedRepository = mock(BlobStoreRepository.class);
        when(unsupportedRepository.basePath()).thenReturn(BlobPath.cleanPath());
        when(unsupportedRepository.blobStore(anyBoolean())).thenReturn(blobStore);

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> RemoteFsTranslog.buildTranslogTransferManager(
                unsupportedRepository,
                threadPool,
                shardId,
                new FileTransferTracker(shardId, new RemoteTranslogTransferTracker(shardId, 10)),
                new RemoteTranslogTransferTracker(shardId, 10),
                new RemoteStorePathStrategy(RemoteStoreEnums.PathType.FIXED),
                DefaultRemoteStoreSettings.INSTANCE,
                false,
                false,
                true,
                allocationIdOf("node-1"),
                "node-1"
            )
        );
        assertTrue(e.getMessage(), e.getMessage().contains("does not support store-enforced conditional writes"));
    }

    /**
     * The local-filesystem container <em>implements</em> conditional writes, but only emulates the precondition within a
     * single JVM, so it must be refused: two nodes sharing a filesystem would both believe they held the fence, which is
     * worse than running unfenced because each shard would report itself protected. Uses a real {@link FsBlobStore}
     * rather than a mock, so the test fails if that container ever starts advertising support again.
     */
    public void testBuildTranslogTransferManagerRejectsEmulatedConditionalWrites() throws IOException {
        try (FsBlobStore fsBlobStore = new FsBlobStore(1024, createTempDir(), false)) {
            BlobContainer fsContainer = fsBlobStore.blobContainer(BlobPath.cleanPath());
            assertFalse("emulated conditional writes must not be advertised as supported", fsContainer.isConditionalWriteSupported());

            BlobStore blobStore = mock(BlobStore.class);
            when(blobStore.blobContainer(any(BlobPath.class))).thenReturn(fsContainer);
            BlobStoreRepository emulatedRepository = mock(BlobStoreRepository.class);
            when(emulatedRepository.basePath()).thenReturn(BlobPath.cleanPath());
            when(emulatedRepository.blobStore(anyBoolean())).thenReturn(blobStore);

            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> RemoteFsTranslog.buildTranslogTransferManager(
                    emulatedRepository,
                    threadPool,
                    shardId,
                    new FileTransferTracker(shardId, new RemoteTranslogTransferTracker(shardId, 10)),
                    new RemoteTranslogTransferTracker(shardId, 10),
                    new RemoteStorePathStrategy(RemoteStoreEnums.PathType.FIXED),
                    DefaultRemoteStoreSettings.INSTANCE,
                    false,
                    false,
                    true,
                    allocationIdOf("node-1"),
                    "node-1"
                )
            );
            assertTrue(e.getMessage(), e.getMessage().contains("does not support store-enforced conditional writes"));
        }
    }

    public class ThrowingBlobRepository extends FsRepository {

        private final Environment environment;
        private final TestTranslog.FailSwitch fail;
        private final TestTranslog.SlowDownWriteSwitch slowDown;

        public ThrowingBlobRepository(
            RepositoryMetadata metadata,
            Environment environment,
            NamedXContentRegistry namedXContentRegistry,
            ClusterService clusterService,
            RecoverySettings recoverySettings,
            TestTranslog.FailSwitch fail,
            TestTranslog.SlowDownWriteSwitch slowDown
        ) {
            super(metadata, environment, namedXContentRegistry, clusterService, recoverySettings);
            this.environment = environment;
            this.fail = fail;
            this.slowDown = slowDown;
        }

        @Override
        protected BlobStore createBlobStore() throws Exception {
            final String location = REPOSITORIES_LOCATION_SETTING.get(getMetadata().settings());
            final Path locationFile = environment.resolveRepoFile(location);
            return new ThrowingBlobStore(bufferSize, locationFile, isReadOnly(), fail, slowDown);
        }
    }

    private class ThrowingBlobStore extends FsBlobStore {

        private final TestTranslog.FailSwitch fail;
        private final TestTranslog.SlowDownWriteSwitch slowDown;

        public ThrowingBlobStore(
            int bufferSizeInBytes,
            Path path,
            boolean readonly,
            TestTranslog.FailSwitch fail,
            TestTranslog.SlowDownWriteSwitch slowDown
        ) throws IOException {
            super(bufferSizeInBytes, path, readonly);
            this.fail = fail;
            this.slowDown = slowDown;
        }

        @Override
        public BlobContainer blobContainer(BlobPath path) {
            try {
                return new ThrowingBlobContainer(this, path, buildAndCreate(path), fail, slowDown);
            } catch (IOException ex) {
                throw new OpenSearchException("failed to create blob container", ex);
            }
        }
    }

    private class ThrowingBlobContainer extends FsBlobContainer {

        private TestTranslog.FailSwitch fail;
        private final TestTranslog.SlowDownWriteSwitch slowDown;

        public ThrowingBlobContainer(
            FsBlobStore blobStore,
            BlobPath blobPath,
            Path path,
            TestTranslog.FailSwitch fail,
            TestTranslog.SlowDownWriteSwitch slowDown
        ) {
            super(blobStore, blobPath, path);
            this.fail = fail;
            this.slowDown = slowDown;
        }

        /**
         * Test support only. {@link FsBlobContainer} reports {@code false} because its conditional write is emulated per
         * JVM, which is no fencing primitive between hosts, and remote store fencing correctly refuses it. These tests
         * run entirely in one JVM and so share that emulation, making the precondition genuinely exclusive here.
         * Overriding lets the fence be exercised without weakening the production guard - see
         * {@link #testBuildTranslogTransferManagerRejectsEmulatedConditionalWrites}, which asserts an unmodified
         * {@code FsBlobContainer} is still rejected.
         */
        @Override
        public boolean isConditionalWriteSupported() {
            return true;
        }

        @Override
        public void writeBlobAtomic(final String blobName, final InputStream inputStream, final long blobSize, boolean failIfAlreadyExists)
            throws IOException {
            if (fail.fail()) {
                throw new IOException("blob container throwing error");
            }
            if (slowDown.getSleepSeconds() > 0) {
                try {
                    Thread.sleep(slowDown.getSleepSeconds() * 1000L);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
            super.writeBlobAtomic(blobName, inputStream, blobSize, failIfAlreadyExists);
        }

        @Override
        public void writeBlob(final String blobName, final InputStream inputStream, final long blobSize, boolean failIfAlreadyExists)
            throws IOException {
            if (fail.fail()) {
                throw new IOException("blob container throwing error");
            }
            if (slowDown.getSleepSeconds() > 0) {
                try {
                    Thread.sleep(slowDown.getSleepSeconds() * 1000L);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
            super.writeBlob(blobName, inputStream, blobSize, failIfAlreadyExists);
        }

        @Override
        public void listBlobsByPrefixInSortedOrder(
            String blobNamePrefix,
            int limit,
            BlobNameSortOrder blobNameSortOrder,
            ActionListener<List<BlobMetadata>> listener
        ) {
            if (fail.fail()) {
                listener.onFailure(new RuntimeException("blob container throwing error"));
                return;
            }
            if (slowDown.getSleepSeconds() > 0) {
                try {
                    Thread.sleep(slowDown.getSleepSeconds() * 1000L);
                } catch (InterruptedException e) {
                    listener.onFailure(new RuntimeException(e));
                    return;
                }
            }
            super.listBlobsByPrefixInSortedOrder(blobNamePrefix, limit, blobNameSortOrder, listener);
        }
    }

    class TranslogThread extends Thread {
        private final CountDownLatch downLatch;
        private final int opsPerThread;
        private final int threadId;
        private final Collection<TestTranslog.LocationOperation> writtenOperations;
        private final Exception[] threadExceptions;
        private final Translog translog;
        private final AtomicLong seqNoGenerator;

        TranslogThread(
            Translog translog,
            CountDownLatch downLatch,
            int opsPerThread,
            int threadId,
            Collection<TestTranslog.LocationOperation> writtenOperations,
            AtomicLong seqNoGenerator,
            Exception[] threadExceptions
        ) {
            this.translog = translog;
            this.downLatch = downLatch;
            this.opsPerThread = opsPerThread;
            this.threadId = threadId;
            this.writtenOperations = writtenOperations;
            this.seqNoGenerator = seqNoGenerator;
            this.threadExceptions = threadExceptions;
        }

        @Override
        public void run() {
            try {
                downLatch.await();
                for (int opCount = 0; opCount < opsPerThread; opCount++) {
                    Translog.Operation op;
                    final Translog.Operation.Type type = randomFrom(Translog.Operation.Type.values());
                    switch (type) {
                        case CREATE:
                        case INDEX:
                            op = new Translog.Index(
                                threadId + "_" + opCount,
                                seqNoGenerator.getAndIncrement(),
                                primaryTerm.get(),
                                randomUnicodeOfLengthBetween(1, 20 * 1024).getBytes("UTF-8")
                            );
                            break;
                        case DELETE:
                            op = new Translog.Delete(
                                threadId + "_" + opCount,
                                seqNoGenerator.getAndIncrement(),
                                primaryTerm.get(),
                                1 + randomInt(100000)
                            );
                            break;
                        case NO_OP:
                            op = new Translog.NoOp(seqNoGenerator.getAndIncrement(), primaryTerm.get(), randomAlphaOfLength(16));
                            break;
                        default:
                            throw new AssertionError("unsupported operation type [" + type + "]");
                    }

                    Translog.Location loc = add(op);
                    writtenOperations.add(new TestTranslog.LocationOperation(op, loc));
                    if (rarely()) { // lets verify we can concurrently read this
                        assertEquals(op, translog.readOperation(loc));
                    }
                    afterAdd();
                }
            } catch (Exception t) {
                threadExceptions[threadId] = t;
            }
        }

        protected Translog.Location add(Translog.Operation op) throws IOException {
            Translog.Location location = translog.add(op);
            if (randomBoolean()) {
                translog.ensureSynced(location);
            }
            return location;
        }

        protected void afterAdd() {}
    }

}
