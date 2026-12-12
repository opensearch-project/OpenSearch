/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.translog.transfer;

import org.opensearch.Version;
import org.opensearch.action.LatchedActionListener;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.RepositoryMetadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.blobstore.AsyncMultiStreamBlobContainer;
import org.opensearch.common.blobstore.BlobContainer;
import org.opensearch.common.blobstore.BlobMetadata;
import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.BlobStore;
import org.opensearch.common.blobstore.DeleteResult;
import org.opensearch.common.blobstore.InputStreamWithMetadata;
import org.opensearch.common.blobstore.fs.FsBlobContainer;
import org.opensearch.common.blobstore.fs.FsBlobStore;
import org.opensearch.common.blobstore.stream.read.ReadContext;
import org.opensearch.common.blobstore.stream.write.WriteContext;
import org.opensearch.common.blobstore.stream.write.WritePriority;
import org.opensearch.common.blobstore.transfer.RemoteTransferContainer;
import org.opensearch.common.blobstore.transfer.stream.OffsetRangeIndexInputStream;
import org.opensearch.common.blobstore.transfer.stream.OffsetRangeInputStream;
import org.opensearch.common.lucene.store.ByteArrayIndexInput;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.compress.NoneCompressor;
import org.opensearch.core.index.Index;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.env.Environment;
import org.opensearch.env.TestEnvironment;
import org.opensearch.indices.recovery.RecoverySettings;
import org.opensearch.repositories.Repository;
import org.opensearch.repositories.blobstore.BlobStoreRepository;
import org.opensearch.repositories.blobstore.BlobStoreTestUtil;
import org.opensearch.repositories.blobstore.ChecksumBlobStoreFormat;
import org.opensearch.repositories.fs.FsRepository;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import static org.opensearch.index.translog.transfer.TranslogTransferManager.CHECKPOINT_FILE_DATA_KEY;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class BlobStoreTransferServiceTests extends OpenSearchTestCase {

    private ThreadPool threadPool;

    private BlobStoreRepository repository;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        repository = createRepository();
        threadPool = new TestThreadPool(getClass().getName());
    }

    public void testUploadBlob() throws IOException {
        Path testFile = createTempFile();
        Files.write(testFile, randomByteArrayOfLength(128), StandardOpenOption.APPEND);
        FileSnapshot.TransferFileSnapshot transferFileSnapshot = new FileSnapshot.TransferFileSnapshot(
            testFile,
            randomNonNegativeLong(),
            null
        );
        TransferService transferService = new BlobStoreTransferService(repository.blobStore(), threadPool);
        transferService.uploadBlob(transferFileSnapshot, repository.basePath(), WritePriority.HIGH, null);
    }

    /**
     * Every async method must complete its listener even when the blob store throws an unchecked exception (for
     * example {@code BlobStoreException} or {@code AlreadyClosedException}). Callers such as the deleted-index translog
     * cleanup hold per-shard state until the listener fires; an exception that escaped to the pool's uncaught handler
     * would leave that state held for good.
     */
    public void testAsyncMethodsReportRuntimeExceptionsToListener() throws Exception {
        BlobStore blobStore = mock(BlobStore.class);
        when(blobStore.blobContainer(any())).thenThrow(new IllegalStateException("blob store is closed"));
        BlobStoreTransferService transferService = new BlobStoreTransferService(blobStore, threadPool);
        BlobPath path = repository.basePath();

        this.<Void>assertFailsWithRuntimeException(
            listener -> transferService.deleteBlobsAsync(ThreadPool.Names.GENERIC, path, List.of("f"), listener)
        );
        this.<Void>assertFailsWithRuntimeException(listener -> transferService.deleteAsync(ThreadPool.Names.GENERIC, path, listener));
        this.<Set<String>>assertFailsWithRuntimeException(
            listener -> transferService.listFoldersAsync(ThreadPool.Names.GENERIC, path, listener)
        );
        this.<List<BlobMetadata>>assertFailsWithRuntimeException(
            listener -> transferService.listAllInSortedOrderAsync(ThreadPool.Names.GENERIC, path, "metadata", Integer.MAX_VALUE, listener)
        );
    }

    private <T> void assertFailsWithRuntimeException(Consumer<ActionListener<T>> call) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Exception> failure = new AtomicReference<>();
        call.accept(new ActionListener<>() {
            @Override
            public void onResponse(T response) {
                latch.countDown();
            }

            @Override
            public void onFailure(Exception e) {
                failure.set(e);
                latch.countDown();
            }
        });
        assertTrue("listener was never completed", latch.await(10, TimeUnit.SECONDS));
        assertThat(failure.get(), instanceOf(IllegalStateException.class));
    }

    public void testUploadBlobFromByteArray() throws IOException {
        FileSnapshot.TransferFileSnapshot transferFileSnapshot = new FileSnapshot.TransferFileSnapshot(
            "dummy_name",
            randomByteArrayOfLength(128),
            1
        );
        TransferService transferService = new BlobStoreTransferService(repository.blobStore(), threadPool);
        transferService.uploadBlob(transferFileSnapshot, repository.basePath(), WritePriority.NORMAL, null);
    }

    @SuppressWarnings("unchecked")
    public void testSynchronousUploadIncludesCheckpointMetadata() throws IOException {
        byte[] checkpointBytes = "checkpoint-data".getBytes(StandardCharsets.UTF_8);
        TrackingInputStream metadataInputStream = new TrackingInputStream(checkpointBytes);
        FileSnapshot.TransferFileSnapshot transferFileSnapshot = new FileSnapshot.TransferFileSnapshot(
            "translog-1.tlog",
            "translog-data".getBytes(StandardCharsets.UTF_8),
            1
        );
        transferFileSnapshot.setMetadataFileInputStream(metadataInputStream);

        BlobContainer blobContainer = mock(BlobContainer.class);
        BlobStore blobStore = mock(BlobStore.class);
        when(blobStore.isBlobMetadataEnabled()).thenReturn(true);
        when(blobStore.blobContainer(any(BlobPath.class))).thenReturn(blobContainer);

        new BlobStoreTransferService(blobStore, threadPool).uploadBlob(
            transferFileSnapshot,
            BlobPath.cleanPath(),
            WritePriority.HIGH,
            null
        );

        ArgumentCaptor<Map<String, String>> metadataCaptor = ArgumentCaptor.forClass(Map.class);
        verify(blobContainer).writeBlobWithMetadata(
            Mockito.eq(transferFileSnapshot.getName()),
            any(InputStream.class),
            Mockito.eq(transferFileSnapshot.getContentLength()),
            Mockito.eq(true),
            metadataCaptor.capture(),
            Mockito.isNull()
        );
        assertEquals(Base64.getEncoder().encodeToString(checkpointBytes), metadataCaptor.getValue().get(CHECKPOINT_FILE_DATA_KEY));
        assertEquals(0, metadataInputStream.available());
        assertFalse(metadataInputStream.isClosed());
    }

    public void testSynchronousUploadWithoutMetadataPassesNull() throws IOException {
        FileSnapshot.TransferFileSnapshot transferFileSnapshot = new FileSnapshot.TransferFileSnapshot(
            "translog-1.tlog",
            "translog-data".getBytes(StandardCharsets.UTF_8),
            1
        );
        BlobContainer blobContainer = mock(BlobContainer.class);
        BlobStore blobStore = mock(BlobStore.class);
        when(blobStore.blobContainer(any(BlobPath.class))).thenReturn(blobContainer);

        new BlobStoreTransferService(blobStore, threadPool).uploadBlob(
            transferFileSnapshot,
            BlobPath.cleanPath(),
            WritePriority.HIGH,
            null
        );

        verify(blobContainer).writeBlobWithMetadata(
            Mockito.eq(transferFileSnapshot.getName()),
            any(InputStream.class),
            Mockito.eq(transferFileSnapshot.getContentLength()),
            Mockito.eq(true),
            Mockito.isNull(),
            Mockito.isNull()
        );
        verify(blobStore, Mockito.never()).isBlobMetadataEnabled();
    }

    public void testSynchronousUploadWithMetadataRequiresCapability() throws IOException {
        byte[] checkpointBytes = "checkpoint-data".getBytes(StandardCharsets.UTF_8);
        TrackingInputStream metadataInputStream = new TrackingInputStream(checkpointBytes);
        FileSnapshot.TransferFileSnapshot transferFileSnapshot = new FileSnapshot.TransferFileSnapshot(
            "translog-1.tlog",
            "translog-data".getBytes(StandardCharsets.UTF_8),
            1
        );
        transferFileSnapshot.setMetadataFileInputStream(metadataInputStream);

        BlobStore blobStore = mock(BlobStore.class);
        when(blobStore.isBlobMetadataEnabled()).thenReturn(false);

        IllegalStateException exception = expectThrows(
            IllegalStateException.class,
            () -> new BlobStoreTransferService(blobStore, threadPool).uploadBlob(
                transferFileSnapshot,
                BlobPath.cleanPath(),
                WritePriority.HIGH,
                null
            )
        );
        assertEquals("Blob metadata is not enabled for the configured blob store", exception.getMessage());
        verify(blobStore, Mockito.never()).blobContainer(any(BlobPath.class));
        assertEquals(checkpointBytes.length, metadataInputStream.available());
        assertFalse(metadataInputStream.isClosed());
    }

    public void testSynchronousUploadRejectsOversizedMetadataBeforeWrite() throws IOException {
        FileSnapshot.TransferFileSnapshot transferFileSnapshot = new FileSnapshot.TransferFileSnapshot(
            "translog-1.tlog",
            "translog-data".getBytes(StandardCharsets.UTF_8),
            1
        );
        transferFileSnapshot.setMetadataFileInputStream(new ByteArrayInputStream(new byte[1025]));

        BlobStore blobStore = mock(BlobStore.class);
        when(blobStore.isBlobMetadataEnabled()).thenReturn(true);

        IOException exception = expectThrows(
            IOException.class,
            () -> new BlobStoreTransferService(blobStore, threadPool).uploadBlob(
                transferFileSnapshot,
                BlobPath.cleanPath(),
                WritePriority.HIGH,
                null
            )
        );
        assertEquals("Input stream exceeds 1KB limit", exception.getMessage());
        verify(blobStore, Mockito.never()).blobContainer(any(BlobPath.class));
    }

    public void testUploadBlobAsync() throws IOException, InterruptedException {
        Path testFile = createTempFile();
        Files.write(testFile, randomByteArrayOfLength(128), StandardOpenOption.APPEND);
        AtomicBoolean succeeded = new AtomicBoolean(false);
        FileSnapshot.TransferFileSnapshot transferFileSnapshot = new FileSnapshot.TransferFileSnapshot(
            testFile,
            randomNonNegativeLong(),
            null
        );
        CountDownLatch latch = new CountDownLatch(1);
        TransferService transferService = new BlobStoreTransferService(repository.blobStore(), threadPool);
        transferService.uploadBlob(
            ThreadPool.Names.TRANSLOG_TRANSFER,
            transferFileSnapshot,
            repository.basePath(),
            new LatchedActionListener<>(new ActionListener<>() {
                @Override
                public void onResponse(FileSnapshot.TransferFileSnapshot fileSnapshot) {
                    assert succeeded.compareAndSet(false, true);
                    assertEquals(transferFileSnapshot.getPrimaryTerm(), fileSnapshot.getPrimaryTerm());
                    assertEquals(transferFileSnapshot.getName(), fileSnapshot.getName());
                }

                @Override
                public void onFailure(Exception e) {
                    throw new AssertionError("Failed to perform uploadBlobAsync", e);
                }
            }, latch),
            WritePriority.HIGH,
            null
        );
        assertTrue(latch.await(1000, TimeUnit.MILLISECONDS));
        assertTrue(succeeded.get());
    }

    public void testAsyncUploadIncludesCheckpointMetadata() throws Exception {
        byte[] checkpointBytes = "checkpoint-data".getBytes(StandardCharsets.UTF_8);
        TrackingInputStream metadataInputStream = new TrackingInputStream(checkpointBytes);
        FileSnapshot.TransferFileSnapshot transferFileSnapshot = new FileSnapshot.TransferFileSnapshot(
            "translog-1.tlog",
            "translog-data".getBytes(StandardCharsets.UTF_8),
            1
        );
        transferFileSnapshot.setMetadataFileInputStream(metadataInputStream);

        AsyncMultiStreamBlobContainer blobContainer = mock(AsyncMultiStreamBlobContainer.class);
        AtomicReference<WriteContext> writeContextRef = new AtomicReference<>();
        Mockito.doAnswer(invocation -> {
            writeContextRef.set(invocation.getArgument(0));
            ActionListener<Void> completionListener = invocation.getArgument(1);
            completionListener.onResponse(null);
            return null;
        }).when(blobContainer).asyncBlobUpload(any(WriteContext.class), any());

        BlobStore blobStore = mock(BlobStore.class);
        when(blobStore.isBlobMetadataEnabled()).thenReturn(true);
        when(blobStore.blobContainer(any(BlobPath.class))).thenReturn(blobContainer);

        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Exception> failure = new AtomicReference<>();
        new BlobStoreTransferService(blobStore, threadPool).uploadBlobs(
            Set.of(transferFileSnapshot),
            Map.of(transferFileSnapshot.getPrimaryTerm(), BlobPath.cleanPath()),
            new LatchedActionListener<>(ActionListener.wrap(ignored -> {}, failure::set), latch),
            WritePriority.HIGH,
            null
        );

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNull(failure.get());
        assertEquals(
            Base64.getEncoder().encodeToString(checkpointBytes),
            writeContextRef.get().getMetadata().get(CHECKPOINT_FILE_DATA_KEY)
        );
        assertEquals(0, metadataInputStream.available());
        assertFalse(metadataInputStream.isClosed());
    }

    public void testAsyncUploadWithMetadataRequiresCapability() throws Exception {
        byte[] checkpointBytes = "checkpoint-data".getBytes(StandardCharsets.UTF_8);
        TrackingInputStream metadataInputStream = new TrackingInputStream(checkpointBytes);
        FileSnapshot.TransferFileSnapshot transferFileSnapshot = new FileSnapshot.TransferFileSnapshot(
            "translog-1.tlog",
            "translog-data".getBytes(StandardCharsets.UTF_8),
            1
        );
        transferFileSnapshot.setMetadataFileInputStream(metadataInputStream);

        AsyncMultiStreamBlobContainer blobContainer = mock(AsyncMultiStreamBlobContainer.class);
        BlobStore blobStore = mock(BlobStore.class);
        when(blobStore.isBlobMetadataEnabled()).thenReturn(false);
        when(blobStore.blobContainer(any(BlobPath.class))).thenReturn(blobContainer);

        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Exception> failure = new AtomicReference<>();
        new BlobStoreTransferService(blobStore, threadPool).uploadBlobs(
            Set.of(transferFileSnapshot),
            Map.of(transferFileSnapshot.getPrimaryTerm(), BlobPath.cleanPath()),
            new LatchedActionListener<>(ActionListener.wrap(ignored -> fail("upload should have failed"), failure::set), latch),
            WritePriority.HIGH,
            null
        );

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNotNull(failure.get());
        assertTrue(failure.get() instanceof FileTransferException);
        assertTrue(failure.get().getCause() instanceof IllegalStateException);
        assertEquals("Blob metadata is not enabled for the configured blob store", failure.get().getCause().getMessage());
        verify(blobContainer, Mockito.never()).asyncBlobUpload(any(WriteContext.class), any());
        assertEquals(checkpointBytes.length, metadataInputStream.available());
        assertFalse(metadataInputStream.isClosed());
    }

    public void testDownloadBlobWithMetadataRequiresCapability() {
        BlobStore blobStore = mock(BlobStore.class);
        when(blobStore.isBlobMetadataEnabled()).thenReturn(false);

        IllegalStateException exception = expectThrows(
            IllegalStateException.class,
            () -> new BlobStoreTransferService(blobStore, threadPool).downloadBlobWithMetadata(BlobPath.cleanPath(), "translog-1.tlog")
        );
        assertEquals("Blob metadata is not enabled for the configured blob store", exception.getMessage());
        verify(blobStore, Mockito.never()).blobContainer(any(BlobPath.class));
    }

    public void testDownloadBlobWithMetadataAllowsCapabilityWithoutDeclaredSupportVersion() throws IOException {
        BlobContainer blobContainer = mock(BlobContainer.class);
        when(blobContainer.readBlobWithMetadata("translog-1.tlog")).thenReturn(
            new InputStreamWithMetadata(new ByteArrayInputStream(new byte[0]), Map.of())
        );
        BlobStore blobStore = new BlobStore() {
            @Override
            public BlobContainer blobContainer(BlobPath path) {
                return blobContainer;
            }

            @Override
            public boolean isBlobMetadataEnabled() {
                return true;
            }

            @Override
            public void close() {}
        };

        new BlobStoreTransferService(blobStore, threadPool).downloadBlobWithMetadata(BlobPath.cleanPath(), "translog-1.tlog").close();

        verify(blobContainer).readBlobWithMetadata("translog-1.tlog");
    }

    public void testDownloadBlobWithMetadataRechecksCapabilityAfterDowngrade() throws IOException {
        BlobContainer blobContainer = mock(BlobContainer.class);
        when(blobContainer.readBlobWithMetadata("translog-1.tlog")).thenReturn(
            new InputStreamWithMetadata(new ByteArrayInputStream(new byte[0]), Map.of())
        );
        BlobStore blobStore = mock(BlobStore.class);
        when(blobStore.isBlobMetadataEnabled()).thenReturn(true, false);
        when(blobStore.blobContainer(any(BlobPath.class))).thenReturn(blobContainer);
        BlobStoreTransferService transferService = new BlobStoreTransferService(blobStore, threadPool);

        transferService.downloadBlobWithMetadata(BlobPath.cleanPath(), "translog-1.tlog").close();
        IllegalStateException exception = expectThrows(
            IllegalStateException.class,
            () -> transferService.downloadBlobWithMetadata(BlobPath.cleanPath(), "translog-1.tlog")
        );

        assertEquals("Blob metadata is not enabled for the configured blob store", exception.getMessage());
        verify(blobContainer, Mockito.times(1)).readBlobWithMetadata("translog-1.tlog");
    }

    public void testUploadBlobAsyncUsesSnapshotSuppliedPartStreams() throws IOException, InterruptedException {
        // The file on disk holds one payload; the snapshot's supplier serves a different one. The async
        // upload must take its parts from the supplier, so a snapshot that transforms its bytes is honoured
        // without the transfer service reading -- and therefore buffering -- the file itself.
        // Named like a first-generation translog so the checksum assert in uploadBlob is satisfied.
        Path testFile = createTempFile("translog-1.", ".tlog");
        Files.write(testFile, "on-disk-bytes".getBytes(StandardCharsets.UTF_8), StandardOpenOption.APPEND);
        byte[] supplied = "supplied-bytes".getBytes(StandardCharsets.UTF_8);

        FileSnapshot.TransferFileSnapshot transferFileSnapshot = new FileSnapshot.TransferFileSnapshot(
            testFile,
            randomNonNegativeLong(),
            null
        ) {
            @Override
            public RemoteTransferContainer.OffsetRangeInputStreamSupplier offsetRangeInputStreamSupplier() {
                return (size, position) -> new OffsetRangeIndexInputStream(new ByteArrayIndexInput("supplied", supplied), size, position);
            }

            @Override
            public long getContentLength() {
                return supplied.length;
            }
        };

        BlobStore blobStore = createTestBlobStore();
        MockAsyncFsContainer mockAsyncFsContainer = new MockAsyncFsContainer((FsBlobStore) blobStore, BlobPath.cleanPath(), null);
        FsBlobStore fsBlobStore = mock(FsBlobStore.class);
        when(fsBlobStore.blobContainer(any())).thenReturn(mockAsyncFsContainer);

        BlobStoreTransferService transferServiceSpy = Mockito.spy(new BlobStoreTransferService(fsBlobStore, threadPool));
        CountDownLatch latch = new CountDownLatch(1);
        transferServiceSpy.uploadBlobs(
            Set.of(transferFileSnapshot),
            Map.of(transferFileSnapshot.getPrimaryTerm(), BlobPath.cleanPath()),
            new LatchedActionListener<>(new ActionListener<>() {
                @Override
                public void onResponse(FileSnapshot.TransferFileSnapshot fileSnapshot) {}

                @Override
                public void onFailure(Exception e) {
                    throw new AssertionError("Failed to upload blob", e);
                }
            }, latch),
            WritePriority.HIGH,
            null
        );
        assertTrue(latch.await(5000, TimeUnit.MILLISECONDS));

        ArgumentCaptor<RemoteTransferContainer.OffsetRangeInputStreamSupplier> supplierCaptor = ArgumentCaptor.forClass(
            RemoteTransferContainer.OffsetRangeInputStreamSupplier.class
        );
        ArgumentCaptor<Long> contentLengthCaptor = ArgumentCaptor.forClass(Long.class);
        verify(transferServiceSpy).uploadBlobAsyncInternal(
            Mockito.anyString(),
            Mockito.anyString(),
            contentLengthCaptor.capture(),
            Mockito.any(),
            Mockito.any(),
            supplierCaptor.capture(),
            Mockito.any(),
            Mockito.any(),
            Mockito.any(),
            Mockito.any()
        );

        assertEquals(
            "Length must come from the snapshot, not the file on disk",
            supplied.length,
            contentLengthCaptor.getValue().longValue()
        );
        try (OffsetRangeInputStream whole = supplierCaptor.getValue().get(supplied.length, 0)) {
            assertEquals("supplied-bytes", new String(whole.readAllBytes(), StandardCharsets.UTF_8));
        }
        // A part from a non-zero offset, which is what a multipart upload actually requests.
        try (OffsetRangeInputStream part = supplierCaptor.getValue().get(5, 9)) {
            assertEquals("bytes", new String(part.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    public void testUploadBlobFromInputStreamSyncFSRepo() throws IOException, InterruptedException {
        TransferService transferService = new BlobStoreTransferService(repository.blobStore(), threadPool);
        uploadBlobFromInputStream(transferService);
    }

    public void testUploadBlobFromInputStreamAsyncFSRepo() throws IOException, InterruptedException {
        BlobStore blobStore = createTestBlobStore();
        MockAsyncFsContainer mockAsyncFsContainer = new MockAsyncFsContainer((FsBlobStore) blobStore, BlobPath.cleanPath(), null);
        FsBlobStore fsBlobStore = mock(FsBlobStore.class);
        when(fsBlobStore.blobContainer(any())).thenReturn(mockAsyncFsContainer);

        BlobStoreTransferService transferServiceSpy = Mockito.spy(new BlobStoreTransferService(fsBlobStore, threadPool));
        uploadBlobFromInputStream(transferServiceSpy);

        ArgumentCaptor<RemoteTransferContainer.OffsetRangeInputStreamSupplier> inputStreamCaptor = ArgumentCaptor.forClass(
            RemoteTransferContainer.OffsetRangeInputStreamSupplier.class
        );
        verify(transferServiceSpy).uploadBlobAsyncInternal(
            Mockito.anyString(),
            Mockito.anyString(),
            Mockito.anyLong(),
            Mockito.any(),
            Mockito.any(),
            inputStreamCaptor.capture(),
            Mockito.anyLong(),
            Mockito.any(),
            Mockito.any(),
            Mockito.any()
        );
        RemoteTransferContainer.OffsetRangeInputStreamSupplier inputStreamSupplier = inputStreamCaptor.getValue();
        OffsetRangeInputStream inputStream1 = inputStreamSupplier.get(1, 0);
        OffsetRangeInputStream inputStream2 = inputStreamSupplier.get(1, 2);
        assertNotEquals(inputStream1, inputStream2);
        assertNotEquals(inputStream1.getFilePointer(), inputStream2.getFilePointer());
    }

    private IndexMetadata getIndexMetadata() {
        final Index index = new Index("test-index", "index-uuid");
        final Settings idxSettings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put(IndexMetadata.SETTING_INDEX_UUID, index.getUUID())
            .build();
        return new IndexMetadata.Builder(index.getName()).settings(idxSettings).version(5L).numberOfShards(1).numberOfReplicas(0).build();
    }

    private void uploadBlobFromInputStream(TransferService transferService) throws IOException, InterruptedException {
        TestClass testObject = new TestClass("field1", "value1");
        AtomicBoolean succeeded = new AtomicBoolean(false);
        ChecksumBlobStoreFormat<IndexMetadata> blobStoreFormat = new ChecksumBlobStoreFormat<>(
            "coordination",
            "%s",
            IndexMetadata::fromXContent
        );
        IndexMetadata indexMetadata = getIndexMetadata();
        try (
            InputStream inputStream = blobStoreFormat.serialize(
                indexMetadata,
                "index-metadata",
                new NoneCompressor(),
                new ToXContent.MapParams(Map.of())
            ).streamInput()
        ) {
            CountDownLatch latch = new CountDownLatch(1);
            ActionListener<TestClass> listener = new LatchedActionListener<>(new ActionListener<>() {
                @Override
                public void onResponse(TestClass testObject) {
                    assert succeeded.compareAndSet(false, true);
                    assert testObject.name.equals("field1");
                }

                @Override
                public void onFailure(Exception e) {
                    throw new AssertionError("Failed to perform uploadBlobAsync", e);
                }
            }, latch);
            ActionListener<Void> completionListener = ActionListener.wrap(
                resp -> listener.onResponse(testObject),
                ex -> listener.onFailure(ex)
            );
            transferService.uploadBlob(inputStream, repository.basePath(), "test-object", WritePriority.URGENT, completionListener);
            assertTrue(latch.await(1000, TimeUnit.MILLISECONDS));
            assertTrue(succeeded.get());
        }
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        repository.stop();
        ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
    }

    /** Create a {@link Repository} with a random name **/
    private BlobStoreRepository createRepository() {
        Settings settings = Settings.builder().put("location", randomAlphaOfLength(10)).build();
        RepositoryMetadata repositoryMetadata = new RepositoryMetadata(randomAlphaOfLength(10), FsRepository.TYPE, settings);
        final ClusterService clusterService = BlobStoreTestUtil.mockClusterService(repositoryMetadata);
        final FsRepository repository = new FsRepository(
            repositoryMetadata,
            createEnvironment(),
            xContentRegistry(),
            clusterService,
            new RecoverySettings(Settings.EMPTY, new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS))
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

    private BlobStore createTestBlobStore() throws IOException {
        return new FsBlobStore(randomIntBetween(1, 8) * 1024, createTempDir(), false);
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

    public void testBuildTransferFileMetadata_EmptyInputStream() throws IOException {
        InputStream emptyInputStream = new ByteArrayInputStream(new byte[0]);
        Map<String, String> metadata = BlobStoreTransferService.buildTransferFileMetadata(emptyInputStream);
        assertTrue(metadata.containsKey(CHECKPOINT_FILE_DATA_KEY));
        assertEquals("", metadata.get(CHECKPOINT_FILE_DATA_KEY));
    }

    public void testBuildTransferFileMetadata_NonEmptyInputStream() throws IOException {
        String inputData = "This is a test input stream.";
        InputStream inputStream = new ByteArrayInputStream(inputData.getBytes(StandardCharsets.UTF_8));
        Map<String, String> metadata = BlobStoreTransferService.buildTransferFileMetadata(inputStream);
        assertTrue(metadata.containsKey(CHECKPOINT_FILE_DATA_KEY));
        String expectedBase64String = Base64.getEncoder().encodeToString(inputData.getBytes(StandardCharsets.UTF_8));
        assertEquals(expectedBase64String, metadata.get(CHECKPOINT_FILE_DATA_KEY));
    }

    public void testBuildTransferFileMetadata_InputStreamExceedsLimit() {
        byte[] largeData = new byte[1025]; // 1025 bytes, exceeding the 1KB limit
        InputStream largeInputStream = new ByteArrayInputStream(largeData);
        IOException exception = assertThrows(IOException.class, () -> BlobStoreTransferService.buildTransferFileMetadata(largeInputStream));
        assertEquals(exception.getMessage(), "Input stream exceeds 1KB limit");
    }

    public void testBuildTransferFileMetadata_SmallInputStreamOptimization() throws IOException {
        String inputData = "Small input";
        InputStream inputStream = new ByteArrayInputStream(inputData.getBytes(StandardCharsets.UTF_8));
        Map<String, String> metadata = BlobStoreTransferService.buildTransferFileMetadata(inputStream);
        assertTrue(metadata.containsKey(CHECKPOINT_FILE_DATA_KEY));
        String expectedBase64String = Base64.getEncoder().encodeToString(inputData.getBytes(StandardCharsets.UTF_8));
        assertEquals(expectedBase64String, metadata.get(CHECKPOINT_FILE_DATA_KEY));
    }

    private static class TestClass implements Serializable {
        private TestClass(String name, String value) {
            this.name = name;
            this.value = value;
        }

        private final String name;
        private final String value;

        @Override
        public String toString() {
            return "TestClass{ name: " + name + ", value: " + value + " }";
        }
    }

    private static class TrackingInputStream extends ByteArrayInputStream {
        private boolean closed;

        TrackingInputStream(byte[] bytes) {
            super(bytes);
        }

        @Override
        public void close() throws IOException {
            closed = true;
            super.close();
        }

        boolean isClosed() {
            return closed;
        }
    }

    private static class MockAsyncFsContainer extends FsBlobContainer implements AsyncMultiStreamBlobContainer {

        private BlobContainer delegate;

        public MockAsyncFsContainer(FsBlobStore blobStore, BlobPath blobPath, Path path) {
            super(blobStore, blobPath, path);
            delegate = blobStore.blobContainer(BlobPath.cleanPath());
        }

        @Override
        public void asyncBlobUpload(WriteContext writeContext, ActionListener<Void> completionListener) throws IOException {
            InputStream inputStream = writeContext.getStreamProvider(Integer.MAX_VALUE).provideStream(0).getInputStream();
            delegate.writeBlob(writeContext.getFileName(), inputStream, writeContext.getFileSize(), true);
            completionListener.onResponse(null);
        }

        @Override
        public void readBlobAsync(String blobName, ActionListener<ReadContext> listener) {
            throw new RuntimeException("read not supported");
        }

        @Override
        public boolean remoteIntegrityCheckSupported() {
            return false;
        }

        public BlobContainer getDelegate() {
            return delegate;
        }

        @Override
        public void deleteBlobsAsyncIgnoringIfNotExists(List<String> blobNames, ActionListener<Void> completionListener) {
            throw new RuntimeException("deleteBlobsAsyncIgnoringIfNotExists not supported");
        }

        @Override
        public void deleteAsync(ActionListener<DeleteResult> completionListener) {
            throw new RuntimeException("deleteAsync not supported");
        }
    }
}
