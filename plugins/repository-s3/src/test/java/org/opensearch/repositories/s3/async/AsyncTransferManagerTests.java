/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.repositories.s3.async;

import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.http.HttpStatusCode;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

import org.opensearch.ExceptionsHelper;
import org.opensearch.common.StreamContext;
import org.opensearch.common.blobstore.exception.CorruptFileException;
import org.opensearch.common.blobstore.stream.write.WritePriority;
import org.opensearch.common.blobstore.transfer.stream.OffsetRangeIndexInputStream;
import org.opensearch.common.blobstore.transfer.stream.ResettableCheckedInputStream;
import org.opensearch.common.io.InputStreamContainer;
import org.opensearch.common.lucene.store.ByteArrayIndexInput;
import org.opensearch.core.common.unit.ByteSizeUnit;
import org.opensearch.repositories.blobstore.ZeroInputStream;
import org.opensearch.repositories.s3.GenericStatsMetricPublisher;
import org.opensearch.repositories.s3.StatsMetricPublisher;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.CRC32;

import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;

import static org.hamcrest.Matchers.lessThan;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class AsyncTransferManagerTests extends OpenSearchTestCase {

    private AsyncTransferManager asyncTransferManager;
    private S3AsyncClient s3AsyncClient;
    private ExecutorService streamReader;

    @Override
    @Before
    public void setUp() throws Exception {
        s3AsyncClient = mock(S3AsyncClient.class);
        GenericStatsMetricPublisher genericStatsMetricPublisher = new GenericStatsMetricPublisher(10000L, 10, 10000L, 10);
        streamReader = Executors.newSingleThreadExecutor();
        asyncTransferManager = new AsyncTransferManager(
            ByteSizeUnit.MB.toBytes(5),
            streamReader,
            streamReader,
            streamReader,
            new TransferSemaphoresHolder(
                3,
                Math.max(Runtime.getRuntime().availableProcessors() * 5, 10),
                5,
                TimeUnit.MINUTES,
                genericStatsMetricPublisher
            )
        );
        super.setUp();
    }

    @Override
    @After
    public void tearDown() throws Exception {
        ThreadPool.terminate(streamReader, 30, TimeUnit.SECONDS);
        super.tearDown();
    }

    public void testOneChunkUpload() {
        CompletableFuture<PutObjectResponse> putObjectResponseCompletableFuture = new CompletableFuture<>();
        putObjectResponseCompletableFuture.complete(PutObjectResponse.builder().build());
        when(s3AsyncClient.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class))).thenReturn(
            putObjectResponseCompletableFuture
        );

        AtomicReference<InputStream> streamRef = new AtomicReference<>();
        Map<String, String> metadata = new HashMap<>();
        metadata.put("key1", "value1");
        metadata.put("key2", "value2");
        CompletableFuture<Void> resultFuture = asyncTransferManager.uploadObject(
            s3AsyncClient,
            new UploadRequest("bucket", "key", ByteSizeUnit.MB.toBytes(1), WritePriority.HIGH, uploadSuccess -> {
                // do nothing
            }, false, null, true, metadata, ServerSideEncryption.AWS_KMS.toString(), randomAlphaOfLength(10), true, null, null),
            new StreamContext((partIdx, partSize, position) -> {
                streamRef.set(new ZeroInputStream(partSize));
                return new InputStreamContainer(streamRef.get(), partSize, position);
            }, ByteSizeUnit.MB.toBytes(1), ByteSizeUnit.MB.toBytes(1), 1),
            new StatsMetricPublisher()
        );

        try {
            resultFuture.get();
        } catch (ExecutionException | InterruptedException e) {
            fail("did not expect resultFuture to fail");
        }

        verify(s3AsyncClient, times(1)).putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class));

        boolean closeError = false;
        try {
            streamRef.get().available();
        } catch (IOException e) {
            closeError = e.getMessage().equals("Stream closed");
        }
        assertTrue("InputStream was still open after upload", closeError);
    }

    public void testOneChunkUploadCorruption() {
        CompletableFuture<PutObjectResponse> putObjectResponseCompletableFuture = new CompletableFuture<>();
        putObjectResponseCompletableFuture.completeExceptionally(
            S3Exception.builder()
                .statusCode(HttpStatusCode.BAD_REQUEST)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("BadDigest").build())
                .build()
        );
        when(s3AsyncClient.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class))).thenReturn(
            putObjectResponseCompletableFuture
        );

        CompletableFuture<DeleteObjectResponse> deleteObjectResponseCompletableFuture = new CompletableFuture<>();
        deleteObjectResponseCompletableFuture.complete(DeleteObjectResponse.builder().build());
        when(s3AsyncClient.deleteObject(any(DeleteObjectRequest.class))).thenReturn(deleteObjectResponseCompletableFuture);

        Map<String, String> metadata = new HashMap<>();
        metadata.put("key1", "value1");
        metadata.put("key2", "value2");

        CompletableFuture<Void> resultFuture = asyncTransferManager.uploadObject(
            s3AsyncClient,
            new UploadRequest("bucket", "key", ByteSizeUnit.MB.toBytes(1), WritePriority.HIGH, uploadSuccess -> {
                // do nothing
            }, false, null, true, metadata, ServerSideEncryption.AWS_KMS.toString(), randomAlphaOfLength(10), true, null, null),
            new StreamContext(
                (partIdx, partSize, position) -> new InputStreamContainer(new ZeroInputStream(partSize), partSize, position),
                ByteSizeUnit.MB.toBytes(1),
                ByteSizeUnit.MB.toBytes(1),
                1
            ),
            new StatsMetricPublisher()
        );

        try {
            resultFuture.get();
            fail("did not expect resultFuture to pass");
        } catch (ExecutionException | InterruptedException e) {
            Throwable throwable = ExceptionsHelper.unwrap(e, CorruptFileException.class);
            assertNotNull(throwable);
            assertTrue(throwable instanceof CorruptFileException);
        }

        verify(s3AsyncClient, times(1)).putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class));
        verify(s3AsyncClient, times(1)).deleteObject(any(DeleteObjectRequest.class));
    }

    public void testMultipartUpload() {
        CompletableFuture<CreateMultipartUploadResponse> createMultipartUploadRequestCompletableFuture = new CompletableFuture<>();
        createMultipartUploadRequestCompletableFuture.complete(CreateMultipartUploadResponse.builder().uploadId("uploadId").build());
        when(s3AsyncClient.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(
            createMultipartUploadRequestCompletableFuture
        );

        CompletableFuture<UploadPartResponse> uploadPartResponseCompletableFuture = new CompletableFuture<>();
        uploadPartResponseCompletableFuture.complete(UploadPartResponse.builder().checksumCRC32("pzjqHA==").build());
        when(s3AsyncClient.uploadPart(any(UploadPartRequest.class), any(AsyncRequestBody.class))).thenReturn(
            uploadPartResponseCompletableFuture
        );

        CompletableFuture<CompleteMultipartUploadResponse> completeMultipartUploadResponseCompletableFuture = new CompletableFuture<>();
        completeMultipartUploadResponseCompletableFuture.complete(CompleteMultipartUploadResponse.builder().build());
        when(s3AsyncClient.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenReturn(
            completeMultipartUploadResponseCompletableFuture
        );

        CompletableFuture<AbortMultipartUploadResponse> abortMultipartUploadResponseCompletableFuture = new CompletableFuture<>();
        abortMultipartUploadResponseCompletableFuture.complete(AbortMultipartUploadResponse.builder().build());
        when(s3AsyncClient.abortMultipartUpload(any(AbortMultipartUploadRequest.class))).thenReturn(
            abortMultipartUploadResponseCompletableFuture
        );

        Map<String, String> metadata = new HashMap<>();
        metadata.put("key1", "value1");
        metadata.put("key2", "value2");

        List<InputStream> streams = new ArrayList<>();
        CompletableFuture<Void> resultFuture = asyncTransferManager.uploadObject(
            s3AsyncClient,
            new UploadRequest("bucket", "key", ByteSizeUnit.MB.toBytes(5), WritePriority.HIGH, uploadSuccess -> {
                // do nothing
            }, true, 3376132981L, true, metadata, ServerSideEncryption.AWS_KMS.toString(), randomAlphaOfLength(10), true, null, null),
            new StreamContext((partIdx, partSize, position) -> {
                InputStream stream = new ZeroInputStream(partSize);
                streams.add(stream);
                return new InputStreamContainer(stream, partSize, position);
            }, ByteSizeUnit.MB.toBytes(1), ByteSizeUnit.MB.toBytes(1), 5),
            new StatsMetricPublisher()
        );

        try {
            resultFuture.get();
        } catch (ExecutionException | InterruptedException e) {
            fail("did not expect resultFuture to fail");
        }

        streams.forEach(stream -> {
            boolean closeError = false;
            try {
                stream.available();
            } catch (IOException e) {
                closeError = e.getMessage().equals("Stream closed");
            }
            assertTrue("InputStream was still open after upload", closeError);
        });

        verify(s3AsyncClient, times(1)).createMultipartUpload(any(CreateMultipartUploadRequest.class));
        verify(s3AsyncClient, times(5)).uploadPart(any(UploadPartRequest.class), any(AsyncRequestBody.class));
        verify(s3AsyncClient, times(1)).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
        verify(s3AsyncClient, times(0)).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
    }

    public void testMultipartUploadCorruption() {
        CompletableFuture<CreateMultipartUploadResponse> createMultipartUploadRequestCompletableFuture = new CompletableFuture<>();
        createMultipartUploadRequestCompletableFuture.complete(CreateMultipartUploadResponse.builder().uploadId("uploadId").build());
        when(s3AsyncClient.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(
            createMultipartUploadRequestCompletableFuture
        );

        CompletableFuture<UploadPartResponse> uploadPartResponseCompletableFuture = new CompletableFuture<>();
        uploadPartResponseCompletableFuture.complete(UploadPartResponse.builder().checksumCRC32("pzjqHA==").build());
        when(s3AsyncClient.uploadPart(any(UploadPartRequest.class), any(AsyncRequestBody.class))).thenReturn(
            uploadPartResponseCompletableFuture
        );

        CompletableFuture<CompleteMultipartUploadResponse> completeMultipartUploadResponseCompletableFuture = new CompletableFuture<>();
        completeMultipartUploadResponseCompletableFuture.complete(CompleteMultipartUploadResponse.builder().build());
        when(s3AsyncClient.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenReturn(
            completeMultipartUploadResponseCompletableFuture
        );

        CompletableFuture<AbortMultipartUploadResponse> abortMultipartUploadResponseCompletableFuture = new CompletableFuture<>();
        abortMultipartUploadResponseCompletableFuture.complete(AbortMultipartUploadResponse.builder().build());
        when(s3AsyncClient.abortMultipartUpload(any(AbortMultipartUploadRequest.class))).thenReturn(
            abortMultipartUploadResponseCompletableFuture
        );

        Map<String, String> metadata = new HashMap<>();
        metadata.put("key1", "value1");
        metadata.put("key2", "value2");

        CompletableFuture<Void> resultFuture = asyncTransferManager.uploadObject(
            s3AsyncClient,
            new UploadRequest("bucket", "key", ByteSizeUnit.MB.toBytes(5), WritePriority.HIGH, uploadSuccess -> {
                // do nothing
            }, true, 0L, true, metadata, ServerSideEncryption.AWS_KMS.toString(), randomAlphaOfLength(10), true, null, null),
            new StreamContext(
                (partIdx, partSize, position) -> new InputStreamContainer(new ZeroInputStream(partSize), partSize, position),
                ByteSizeUnit.MB.toBytes(1),
                ByteSizeUnit.MB.toBytes(1),
                5
            ),
            new StatsMetricPublisher()
        );

        try {
            resultFuture.get();
            fail("did not expect resultFuture to pass");
        } catch (ExecutionException | InterruptedException e) {
            Throwable throwable = ExceptionsHelper.unwrap(e, CorruptFileException.class);
            assertNotNull(throwable);
            assertTrue(throwable instanceof CorruptFileException);
        }

        verify(s3AsyncClient, times(1)).createMultipartUpload(any(CreateMultipartUploadRequest.class));
        verify(s3AsyncClient, times(5)).uploadPart(any(UploadPartRequest.class), any(AsyncRequestBody.class));
        verify(s3AsyncClient, times(0)).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
        verify(s3AsyncClient, times(1)).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
    }

    /**
     * Regression: when provideStream() throws for one part (e.g., AlreadyClosedException from a
     * concurrently-merged Lucene segment), the upload must fail cleanly rather than silently
     * leaving a null slot in inputStreamContainers and later NPE-ing in mergeAndVerifyChecksum.
     *
     * Root cause: the catch block in AsyncPartsHandler.uploadParts() swallowed the exception and
     * added no future, so allOfExceptionForwarded() completed successfully on the shorter futures
     * list, then mergeAndVerifyChecksum() dereferenced the null slot — producing a confusing
     * "Failed to send multipart upload requests" SdkClientException wrapping an NPE instead of
     * the original IOException.
     *
     * Fix: add a pre-failed CompletableFuture for any part whose provideStream() throws, so
     * allOfExceptionForwarded() sees the failure, the upload is aborted, and the original
     * exception propagates to the caller.
     */
    public void testMultipartUploadProvideStreamExceptionOnMiddlePart() throws Exception {
        setUpMultipartMocks();

        // Part index 2 (middle) throws — simulates AlreadyClosedException from mmap'd segment
        CompletableFuture<Void> result = asyncTransferManager.uploadObject(
            s3AsyncClient,
            buildUploadRequest(true, 3376132981L),
            new StreamContext((partIdx, partSize, position) -> {
                if (partIdx == 2) {
                    throw new IOException("Already closed: MemorySegmentIndexInput(path=\"_merged_430d.parquet\")");
                }
                return new InputStreamContainer(new ZeroInputStream(partSize), partSize, position);
            }, ByteSizeUnit.MB.toBytes(1), ByteSizeUnit.MB.toBytes(1), 5),
            new StatsMetricPublisher()
        );

        ExecutionException ex = expectThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));

        // Must NOT be NPE (was the pre-fix symptom)
        assertFalse(
            "Must not surface as NullPointerException",
            ExceptionsHelper.<IOException>unwrapCausesAndSuppressed(ex, t -> t instanceof NullPointerException).isPresent()
        );
        // Original IOException must appear in the cause chain
        assertTrue(
            "Original IOException from provideStream must be in the cause chain",
            ExceptionsHelper.<IOException>unwrapCausesAndSuppressed(
                ex,
                t -> t instanceof IOException && t.getMessage().contains("Already closed")
            ).isPresent()
        );

        verify(s3AsyncClient, times(1)).createMultipartUpload(any(CreateMultipartUploadRequest.class));
        verify(s3AsyncClient, times(0)).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
        verify(s3AsyncClient, times(1)).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
    }

    /**
     * Regression: same fix, first part fails. Ensures the mismatch between futures list size (0)
     * and numberOfParts (5) is handled — previously allOfExceptionForwarded on an empty list
     * completed immediately, then mergeAndVerifyChecksum NPE'd on slot 0.
     */
    public void testMultipartUploadProvideStreamExceptionOnFirstPart() throws Exception {
        setUpMultipartMocks();

        CompletableFuture<Void> result = asyncTransferManager.uploadObject(
            s3AsyncClient,
            buildUploadRequest(true, 3376132981L),
            new StreamContext((partIdx, partSize, position) -> {
                if (partIdx == 0) {
                    throw new IOException("Already closed: MemorySegmentIndexInput(path=\"_merged_430d.parquet\")");
                }
                return new InputStreamContainer(new ZeroInputStream(partSize), partSize, position);
            }, ByteSizeUnit.MB.toBytes(1), ByteSizeUnit.MB.toBytes(1), 5),
            new StatsMetricPublisher()
        );

        ExecutionException ex = expectThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
        assertFalse(
            "Must not surface as NullPointerException",
            ExceptionsHelper.<IOException>unwrapCausesAndSuppressed(ex, t -> t instanceof NullPointerException).isPresent()
        );
        assertTrue(
            "Original IOException must be in the cause chain",
            ExceptionsHelper.<IOException>unwrapCausesAndSuppressed(
                ex,
                t -> t instanceof IOException && t.getMessage().contains("Already closed")
            ).isPresent()
        );
        verify(s3AsyncClient, times(1)).createMultipartUpload(any(CreateMultipartUploadRequest.class));
        verify(s3AsyncClient, times(0)).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
        verify(s3AsyncClient, times(1)).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
    }

    /**
     * Regression: all parts fail — futures list is empty. allOfExceptionForwarded on [] used to
     * complete immediately with success, then NPE on every slot. With the fix every part adds a
     * failed future so the first failure propagates correctly.
     */
    public void testMultipartUploadProvideStreamExceptionOnAllParts() throws Exception {
        setUpMultipartMocks();

        CompletableFuture<Void> result = asyncTransferManager.uploadObject(
            s3AsyncClient,
            buildUploadRequest(true, 3376132981L),
            new StreamContext((partIdx, partSize, position) -> {
                throw new IOException("Already closed: MemorySegmentIndexInput(path=\"_merged_430d.parquet\")");
            }, ByteSizeUnit.MB.toBytes(1), ByteSizeUnit.MB.toBytes(1), 5),
            new StatsMetricPublisher()
        );

        ExecutionException ex = expectThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
        assertFalse(
            "Must not surface as NullPointerException",
            ExceptionsHelper.<IOException>unwrapCausesAndSuppressed(ex, t -> t instanceof NullPointerException).isPresent()
        );
        assertTrue(
            "Original IOException must be in the cause chain",
            ExceptionsHelper.<IOException>unwrapCausesAndSuppressed(
                ex,
                t -> t instanceof IOException && t.getMessage().contains("Already closed")
            ).isPresent()
        );
        verify(s3AsyncClient, times(1)).createMultipartUpload(any(CreateMultipartUploadRequest.class));
        verify(s3AsyncClient, times(0)).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
        verify(s3AsyncClient, times(1)).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
    }

    // ── Helpers ────────────────────────────────────────────────────────────────

    private void setUpMultipartMocks() {
        CompletableFuture<CreateMultipartUploadResponse> createFuture = new CompletableFuture<>();
        createFuture.complete(CreateMultipartUploadResponse.builder().uploadId("uploadId").build());
        when(s3AsyncClient.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(createFuture);

        CompletableFuture<UploadPartResponse> partFuture = new CompletableFuture<>();
        partFuture.complete(UploadPartResponse.builder().checksumCRC32("pzjqHA==").build());
        when(s3AsyncClient.uploadPart(any(UploadPartRequest.class), any(AsyncRequestBody.class))).thenReturn(partFuture);

        CompletableFuture<AbortMultipartUploadResponse> abortFuture = new CompletableFuture<>();
        abortFuture.complete(AbortMultipartUploadResponse.builder().build());
        when(s3AsyncClient.abortMultipartUpload(any(AbortMultipartUploadRequest.class))).thenReturn(abortFuture);
    }

    /**
     * Segment and translog part streams rewind by seeking. A retried part must be re-read from the source rather than
     * replayed from a part-sized heap copy, and both the bytes sent and the checksum of the stream must survive the retry.
     */
    public void testMultipartUploadRetriesMarkableStreamsWithoutBufferingParts() throws Exception {
        final int partSize = (int) ByteSizeUnit.MB.toBytes(1);
        final int lastPartSize = randomIntBetween(1, partSize);
        final int numberOfParts = 4;
        final byte[] content = randomByteArrayOfLength((numberOfParts - 1) * partSize + lastPartSize);

        CompletableFuture<CreateMultipartUploadResponse> createFuture = new CompletableFuture<>();
        createFuture.complete(CreateMultipartUploadResponse.builder().uploadId("uploadId").build());
        when(s3AsyncClient.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(createFuture);
        CompletableFuture<CompleteMultipartUploadResponse> completeFuture = new CompletableFuture<>();
        completeFuture.complete(CompleteMultipartUploadResponse.builder().build());
        when(s3AsyncClient.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenReturn(completeFuture);
        CompletableFuture<AbortMultipartUploadResponse> abortFuture = new CompletableFuture<>();
        abortFuture.complete(AbortMultipartUploadResponse.builder().build());
        when(s3AsyncClient.abortMultipartUpload(any(AbortMultipartUploadRequest.class))).thenReturn(abortFuture);

        Map<Integer, byte[]> uploadedParts = new ConcurrentHashMap<>();
        when(s3AsyncClient.uploadPart(any(UploadPartRequest.class), any(AsyncRequestBody.class))).thenAnswer(invocation -> {
            UploadPartRequest request = invocation.getArgument(0);
            int abandonAfter = randomIntBetween(1, request.contentLength().intValue());
            uploadedParts.put(request.partNumber(), readWithOneRetry(invocation.getArgument(1), abandonAfter));
            return CompletableFuture.completedFuture(UploadPartResponse.builder().eTag("etag").build());
        });

        AtomicInteger largestRead = new AtomicInteger();
        Map<Integer, ResettableCheckedInputStream> checkedStreams = new ConcurrentHashMap<>();
        CompletableFuture<Void> resultFuture = asyncTransferManager.uploadObject(
            s3AsyncClient,
            new UploadRequest(
                "bucket",
                "key",
                content.length,
                randomFrom(WritePriority.values()),
                uploadSuccess -> {},
                false,
                null,
                true,
                new HashMap<>(),
                ServerSideEncryption.AWS_KMS.toString(),
                randomAlphaOfLength(10),
                true,
                null,
                null
            ),
            new StreamContext((partIdx, size, position) -> {
                ResettableCheckedInputStream checkedStream = new ResettableCheckedInputStream(
                    new OffsetRangeIndexInputStream(new ByteArrayIndexInput("part", content), size, position),
                    "file"
                );
                checkedStreams.put(partIdx + 1, checkedStream);
                return new InputStreamContainer(new FilterInputStream(checkedStream) {
                    @Override
                    public int read(byte[] b, int off, int len) throws IOException {
                        largestRead.accumulateAndGet(len, Math::max);
                        return super.read(b, off, len);
                    }
                }, size, position);
            }, partSize, lastPartSize, numberOfParts),
            new StatsMetricPublisher()
        );
        resultFuture.get(30, TimeUnit.SECONDS);

        for (int part = 1; part <= numberOfParts; part++) {
            int from = (part - 1) * partSize;
            byte[] expected = Arrays.copyOfRange(content, from, Math.min(content.length, from + partSize));
            assertArrayEquals("bytes sent for part " + part, expected, uploadedParts.get(part));
            CRC32 crc32 = new CRC32();
            crc32.update(expected);
            assertEquals("checksum of part " + part, crc32.getValue(), checkedStreams.get(part).getChecksum());
        }
        assertThat("a part was copied into memory in one read", largestRead.get(), lessThan(partSize));
        verify(s3AsyncClient, times(1)).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
        verify(s3AsyncClient, times(0)).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
    }

    /**
     * A stream that cannot rewind itself still has to be retryable, which takes the in-memory copy.
     */
    public void testUploadRetriesStreamWithoutMarkSupport() throws Exception {
        final byte[] content = randomByteArrayOfLength(randomIntBetween(1, (int) ByteSizeUnit.MB.toBytes(1)));
        InputStream source = new FilterInputStream(new ByteArrayInputStream(content)) {
            @Override
            public boolean markSupported() {
                return false;
            }

            @Override
            public void mark(int readlimit) {}

            @Override
            public void reset() throws IOException {
                throw new IOException("mark/reset not supported");
            }
        };

        assertArrayEquals(content, uploadInOneChunkWithOneRetry(source, content.length, randomIntBetween(1, content.length)));
    }

    /**
     * A stream may drop its mark once more than the read limit has been read. A retry after the whole content was sent
     * must still be able to rewind such a stream.
     */
    public void testUploadRetriesMarkableStreamThatHonorsReadLimit() throws Exception {
        final byte[] content = randomByteArrayOfLength(randomIntBetween(1 << 18, (int) ByteSizeUnit.MB.toBytes(1)));
        InputStream source = new BufferedInputStream(new ByteArrayInputStream(content), 1024);

        assertArrayEquals(content, uploadInOneChunkWithOneRetry(source, content.length, content.length));
    }

    /**
     * The SDK resets the stream for a retry without waiting for the reader of the abandoned attempt, so a reset must not
     * reach a self-rewinding stream while a read is still in progress on it.
     */
    public void testResetOfMarkableStreamWaitsForReadInProgress() throws Exception {
        CountDownLatch readEntered = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        AtomicBoolean readInProgress = new AtomicBoolean();
        AtomicBoolean resetDuringRead = new AtomicBoolean();
        InputStream source = new InputStream() {
            @Override
            public int read() throws IOException {
                readInProgress.set(true);
                readEntered.countDown();
                try {
                    releaseRead.await();
                } catch (InterruptedException e) {
                    throw new IOException(e);
                }
                readInProgress.set(false);
                return 0;
            }

            @Override
            public boolean markSupported() {
                return true;
            }

            @Override
            public void reset() {
                resetDuringRead.compareAndSet(false, readInProgress.get());
            }
        };
        InputStream uploadStream = AsyncPartsHandler.maybeRetryInputStream(source, randomFrom(WritePriority.values()), true, 1, 1);
        uploadStream.mark(1);

        AtomicReference<Exception> failure = new AtomicReference<>();
        Thread reader = new Thread(() -> {
            try {
                uploadStream.read(new byte[1], 0, 1);
            } catch (Exception e) {
                failure.set(e);
            }
        });
        Thread resetter = new Thread(() -> {
            try {
                uploadStream.reset();
            } catch (Exception e) {
                failure.set(e);
            }
        });
        reader.start();
        assertTrue(readEntered.await(30, TimeUnit.SECONDS));
        resetter.start();
        // The resetter either parks on the stream's lock or, without one, runs to completion.
        assertBusy(() -> assertTrue(resetter.getState() == Thread.State.BLOCKED || resetter.getState() == Thread.State.TERMINATED));
        releaseRead.countDown();
        reader.join(30_000);
        resetter.join(30_000);

        assertNull(failure.get());
        assertFalse("reset reached the stream while a read was in progress", resetDuringRead.get());
    }

    /**
     * Uploads {@code source} as a single request that is abandoned after {@code abandonAfter} bytes and retried once.
     *
     * @return the bytes delivered by the retry
     */
    private byte[] uploadInOneChunkWithOneRetry(InputStream source, int contentLength, int abandonAfter) throws Exception {
        AtomicReference<byte[]> uploaded = new AtomicReference<>();
        when(s3AsyncClient.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class))).thenAnswer(invocation -> {
            uploaded.set(readWithOneRetry(invocation.getArgument(1), abandonAfter));
            return CompletableFuture.completedFuture(PutObjectResponse.builder().build());
        });

        CompletableFuture<Void> resultFuture = asyncTransferManager.uploadObject(
            s3AsyncClient,
            new UploadRequest(
                "bucket",
                "key",
                contentLength,
                randomFrom(WritePriority.values()),
                uploadSuccess -> {},
                false,
                null,
                true,
                new HashMap<>(),
                ServerSideEncryption.AWS_KMS.toString(),
                randomAlphaOfLength(10),
                true,
                null,
                null
            ),
            new StreamContext(
                (partIdx, size, position) -> new InputStreamContainer(source, size, position),
                contentLength,
                contentLength,
                1
            ),
            new StatsMetricPublisher()
        );
        resultFuture.get(30, TimeUnit.SECONDS);
        return uploaded.get();
    }

    /**
     * Reads a request body the way the SDK does for a request it retries once: the first attempt is abandoned after
     * {@code abandonAfter} bytes, then, once that attempt has stopped reading the stream as it has by the time a retry
     * is due, the body is subscribed to again and read to the end.
     *
     * @return the bytes delivered by the second attempt
     */
    private byte[] readWithOneRetry(AsyncRequestBody body, int abandonAfter) throws Exception {
        subscribe(body, abandonAfter).get(30, TimeUnit.SECONDS);
        streamReader.submit(() -> {}).get(30, TimeUnit.SECONDS);
        return subscribe(body, -1).get(30, TimeUnit.SECONDS);
    }

    private static CompletableFuture<byte[]> subscribe(AsyncRequestBody body, int cancelAfter) {
        CompletableFuture<byte[]> result = new CompletableFuture<>();
        body.subscribe(new Subscriber<ByteBuffer>() {
            private final ByteArrayOutputStream received = new ByteArrayOutputStream();
            private Subscription subscription;

            @Override
            public void onSubscribe(Subscription s) {
                subscription = s;
                s.request(1);
            }

            @Override
            public void onNext(ByteBuffer buffer) {
                if (result.isDone()) {
                    return;
                }
                byte[] chunk = new byte[buffer.remaining()];
                buffer.get(chunk);
                received.writeBytes(chunk);
                if (cancelAfter >= 0 && received.size() >= cancelAfter) {
                    subscription.cancel();
                    result.complete(received.toByteArray());
                } else {
                    subscription.request(1);
                }
            }

            @Override
            public void onError(Throwable t) {
                result.completeExceptionally(t);
            }

            @Override
            public void onComplete() {
                result.complete(received.toByteArray());
            }
        });
        return result;
    }

    private UploadRequest buildUploadRequest(boolean integrityCheck, long checksum) {
        return new UploadRequest(
            "bucket",
            "key",
            ByteSizeUnit.MB.toBytes(5),
            WritePriority.HIGH,
            uploadSuccess -> {},
            integrityCheck,
            checksum,
            true,
            new HashMap<>(),
            ServerSideEncryption.AWS_KMS.toString(),
            randomAlphaOfLength(10),
            true,
            null,
            null
        );
    }
}
