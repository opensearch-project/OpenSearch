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

package org.opensearch.repositories.gcs;

import com.google.api.client.googleapis.media.MediaHttpUploader;
import com.google.api.client.http.AbstractInputStreamContent;
import com.google.api.client.http.EmptyContent;
import com.google.api.client.http.HttpBackOffIOExceptionHandler;
import com.google.api.client.http.HttpBackOffUnsuccessfulResponseHandler;
import com.google.api.client.http.HttpContent;
import com.google.api.client.http.HttpExecuteInterceptor;
import com.google.api.client.http.HttpRequest;
import com.google.api.client.http.HttpRequestFactory;
import com.google.api.client.http.HttpRequestInitializer;
import com.google.api.client.http.HttpResponse;
import com.google.api.client.http.HttpUnsuccessfulResponseHandler;
import com.google.api.client.http.InputStreamContent;
import com.google.api.client.util.BackOff;
import com.google.api.client.util.ExponentialBackOff;
import com.google.api.gax.paging.Page;
import com.google.api.gax.retrying.RetrySettings;
import com.google.api.services.storage.model.StorageObject;
import com.google.cloud.BatchResult;
import com.google.cloud.WriteChannel;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobListOption;
import com.google.cloud.storage.StorageBatch;
import com.google.cloud.storage.StorageException;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.opensearch.ExceptionsHelper;
import org.opensearch.common.Booleans;
import org.opensearch.common.SuppressForbidden;
import org.opensearch.common.blobstore.BlobContainer;
import org.opensearch.common.blobstore.BlobMetadata;
import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.BlobStore;
import org.opensearch.common.blobstore.DeleteResult;
import org.opensearch.common.blobstore.support.PlainBlobMetadata;
import org.opensearch.common.collect.MapBuilder;
import org.opensearch.common.io.Streams;
import org.opensearch.common.settings.Setting;
import org.opensearch.core.common.unit.ByteSizeUnit;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.secure_sm.AccessController;

import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.WritableByteChannel;
import java.nio.file.FileAlreadyExistsException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static java.net.HttpURLConnection.HTTP_CLIENT_TIMEOUT;
import static java.net.HttpURLConnection.HTTP_GONE;
import static java.net.HttpURLConnection.HTTP_INTERNAL_ERROR;
import static java.net.HttpURLConnection.HTTP_NOT_FOUND;
import static java.net.HttpURLConnection.HTTP_PRECON_FAILED;

class GoogleCloudStorageBlobStore implements BlobStore {

    private static final Logger logger = LogManager.getLogger(GoogleCloudStorageBlobStore.class);

    private static final int HTTP_TOO_MANY_REQUESTS = 429;

    // The recommended maximum size of a blob that should be uploaded in a single
    // request. Larger files should be uploaded over multiple requests (this is
    // called "resumable upload")
    // https://cloud.google.com/storage/docs/json_api/v1/how-tos/resumable-upload
    public static final int LARGE_BLOB_THRESHOLD_BYTE_SIZE;

    private static final String RESUMABLE_UPLOAD_CHUNK_SIZE_KEY = "opensearch.repository_gcs.resumable_upload_chunk_size";

    /**
     * Use resumable uploads stream each chunk from the input stream through MediaHttpUploader
     * instead of copying it into the SDK's write channel buffer.
     */
    static final boolean STREAMING_RESUMABLE_UPLOAD = Booleans.parseBooleanStrict(
        System.getProperty("opensearch.repository_gcs.streaming_resumable_upload"),
        false
    );

    /** Bytes sent per request by streaming resumable uploads. GCS requires a multiple of 256 KiB. */
    static final int RESUMABLE_UPLOAD_CHUNK_SIZE;

    static {
        final String key = "opensearch.repository_gcs.large_blob_threshold_byte_size";
        final String largeBlobThresholdByteSizeProperty = System.getProperty(key);
        if (largeBlobThresholdByteSizeProperty == null) {
            LARGE_BLOB_THRESHOLD_BYTE_SIZE = Math.toIntExact(new ByteSizeValue(5, ByteSizeUnit.MB).getBytes());
        } else {
            final int largeBlobThresholdByteSize;
            try {
                largeBlobThresholdByteSize = Integer.parseInt(largeBlobThresholdByteSizeProperty);
            } catch (final NumberFormatException e) {
                throw new IllegalArgumentException("failed to parse " + key + " having value [" + largeBlobThresholdByteSizeProperty + "]");
            }
            if (largeBlobThresholdByteSize <= 0) {
                throw new IllegalArgumentException(key + " must be positive but was [" + largeBlobThresholdByteSizeProperty + "]");
            }
            LARGE_BLOB_THRESHOLD_BYTE_SIZE = largeBlobThresholdByteSize;
        }

        final int chunkSize = Setting.parseInt(
            System.getProperty(RESUMABLE_UPLOAD_CHUNK_SIZE_KEY, String.valueOf(ByteSizeUnit.MB.toBytes(16))),
            MediaHttpUploader.MINIMUM_CHUNK_SIZE,
            RESUMABLE_UPLOAD_CHUNK_SIZE_KEY
        );
        if (chunkSize % MediaHttpUploader.MINIMUM_CHUNK_SIZE != 0) {
            throw new IllegalArgumentException(
                RESUMABLE_UPLOAD_CHUNK_SIZE_KEY + " must be a multiple of 256kb but was [" + chunkSize + "]"
            );
        }
        RESUMABLE_UPLOAD_CHUNK_SIZE = chunkSize;
    }

    private final String bucketName;
    private final String clientName;
    private final String repositoryName;
    private final GoogleCloudStorageService storageService;
    private final GoogleCloudStorageOperationsStats stats;
    private final int bufferSize;

    GoogleCloudStorageBlobStore(
        String bucketName,
        String clientName,
        String repositoryName,
        GoogleCloudStorageService storageService,
        int bufferSize
    ) {
        this.bucketName = bucketName;
        this.clientName = clientName;
        this.repositoryName = repositoryName;
        this.storageService = storageService;
        this.stats = new GoogleCloudStorageOperationsStats(bucketName);
        this.bufferSize = bufferSize;
    }

    private Storage client() throws IOException {
        return storageService.client(clientName, repositoryName, stats);
    }

    @Override
    public BlobContainer blobContainer(BlobPath path) {
        return new GoogleCloudStorageBlobContainer(path, this);
    }

    @Override
    public void close() {
        storageService.closeRepositoryClient(repositoryName);
    }

    /**
     * List blobs in the specific bucket under the specified path. The path root is removed.
     *
     * @param path base path of the blobs to list
     * @return a map of blob names and their metadata
     */
    Map<String, BlobMetadata> listBlobs(String path) throws IOException {
        return listBlobsByPrefix(path, "");
    }

    /**
     * List all blobs in the specific bucket with names prefixed
     *
     * @param path
     *            base path of the blobs to list. This path is removed from the
     *            names of the blobs returned.
     * @param prefix prefix of the blobs to list.
     * @return a map of blob names and their metadata.
     */
    Map<String, BlobMetadata> listBlobsByPrefix(String path, String prefix) throws IOException {
        final String pathPrefix = buildKey(path, prefix);
        final MapBuilder<String, BlobMetadata> mapBuilder = MapBuilder.newMapBuilder();
        AccessController.doPrivilegedChecked(
            () -> client().list(bucketName, BlobListOption.currentDirectory(), BlobListOption.prefix(pathPrefix))
                .iterateAll()
                .forEach(blob -> {
                    assert blob.getName().startsWith(path);
                    if (blob.isDirectory() == false) {
                        final String suffixName = blob.getName().substring(path.length());
                        mapBuilder.put(suffixName, new PlainBlobMetadata(suffixName, blob.getSize()));
                    }
                })
        );
        return mapBuilder.immutableMap();
    }

    Map<String, BlobContainer> listChildren(BlobPath path) throws IOException {
        final String pathStr = path.buildAsString();
        final MapBuilder<String, BlobContainer> mapBuilder = MapBuilder.newMapBuilder();
        AccessController.doPrivilegedChecked(
            () -> client().list(bucketName, BlobListOption.currentDirectory(), BlobListOption.prefix(pathStr))
                .iterateAll()
                .forEach(blob -> {
                    if (blob.isDirectory()) {
                        assert blob.getName().startsWith(pathStr);
                        assert blob.getName().endsWith("/");
                        // Strip path prefix and trailing slash
                        final String suffixName = blob.getName().substring(pathStr.length(), blob.getName().length() - 1);
                        if (suffixName.isEmpty() == false) {
                            mapBuilder.put(suffixName, new GoogleCloudStorageBlobContainer(path.add(suffixName), this));
                        }
                    }
                })
        );
        return mapBuilder.immutableMap();
    }

    /**
     * Returns true if the blob exists in the specific bucket
     *
     * @param blobName name of the blob
     * @return true iff the blob exists
     */
    boolean blobExists(String blobName) throws IOException {
        final BlobId blobId = BlobId.of(bucketName, blobName);
        final Blob blob = AccessController.doPrivilegedChecked(() -> client().get(blobId));
        return blob != null;
    }

    /**
     * Returns an {@link java.io.InputStream} for the given blob name
     *
     * @param blobName name of the blob
     * @return the InputStream used to read the blob's content
     */
    InputStream readBlob(String blobName) throws IOException {
        return new GoogleCloudStorageRetryingInputStream(client(), BlobId.of(bucketName, blobName));
    }

    /**
     * Returns an {@link java.io.InputStream} for the given blob's position and length
     *
     * @param blobName name of the blob
     * @param position starting position to read from
     * @param length length of bytes to read
     * @return the InputStream used to read the blob's content
     */
    InputStream readBlob(String blobName, long position, long length) throws IOException {
        if (position < 0L) {
            throw new IllegalArgumentException("position must be non-negative");
        }
        if (length < 0) {
            throw new IllegalArgumentException("length must be non-negative");
        }
        if (length == 0) {
            return new ByteArrayInputStream(new byte[0]);
        } else {
            return new GoogleCloudStorageRetryingInputStream(
                client(),
                BlobId.of(bucketName, blobName),
                position,
                Math.addExact(position, length - 1)
            );
        }
    }

    /**
     * Writes a blob in the specific bucket
     * @param inputStream content of the blob to be written
     * @param blobSize    expected size of the blob to be written
     * @param failIfAlreadyExists whether to throw a FileAlreadyExistsException if the given blob already exists
     */
    void writeBlob(String blobName, InputStream inputStream, long blobSize, boolean failIfAlreadyExists) throws IOException {
        final BlobInfo blobInfo = BlobInfo.newBuilder(bucketName, blobName).build();
        if (blobSize > getLargeBlobThresholdInBytes()) {
            writeBlobResumable(blobInfo, inputStream, blobSize, failIfAlreadyExists);
        } else {
            writeBlobMultipart(blobInfo, inputStream, blobSize, failIfAlreadyExists);
        }
    }

    // non-static, package private for testing
    long getLargeBlobThresholdInBytes() {
        return LARGE_BLOB_THRESHOLD_BYTE_SIZE;
    }

    boolean isStreamingResumableUploadEnabled() {
        return STREAMING_RESUMABLE_UPLOAD;
    }

    int getResumableUploadChunkSize() {
        return RESUMABLE_UPLOAD_CHUNK_SIZE;
    }

    /**
     * Uploads a blob using the "resumable upload" method (multiple requests, which
     * can be independently retried in case of failure, see
     * https://cloud.google.com/storage/docs/json_api/v1/how-tos/resumable-upload
     * @param blobInfo the info for the blob to be uploaded
     * @param inputStream the stream containing the blob data
     * @param size expected size of the blob to be written
     * @param failIfAlreadyExists whether to throw a FileAlreadyExistsException if the given blob already exists
     */
    private void writeBlobResumable(BlobInfo blobInfo, InputStream inputStream, long size, boolean failIfAlreadyExists) throws IOException {
        // We retry 410 GONE errors to cover the unlikely but possible scenario where a resumable upload session becomes broken and
        // needs to be restarted from scratch. Given how unlikely a 410 error should be according to SLAs we retry only twice.
        assert inputStream.markSupported();
        inputStream.mark(Integer.MAX_VALUE);
        final byte[] buffer = new byte[size < bufferSize ? Math.toIntExact(size) : bufferSize];
        StorageException storageException = null;
        final Storage.BlobWriteOption[] writeOptions = failIfAlreadyExists
            ? new Storage.BlobWriteOption[] { Storage.BlobWriteOption.doesNotExist() }
            : new Storage.BlobWriteOption[0];
        for (int retry = 0; retry < 3; ++retry) {
            try {
                if (isStreamingResumableUploadEnabled()) {
                    // Retrying one chunk within a session happens inside stream client,
                    // but if the session itself is broken we retry in this loop.
                    writeBlobResumableStream(blobInfo, inputStream, size, failIfAlreadyExists, buffer);
                    stats.trackPutOperation();
                    return;
                }
                final WriteChannel writeChannel = AccessController.doPrivilegedChecked(() -> client().writer(blobInfo, writeOptions));
                /*
                 * It is not enough to wrap the call to Streams#copy, we have to wrap the privileged calls too; this is because Streams#copy
                 * is in the stacktrace and is not granted the permissions needed to close and write the channel.
                 */
                org.opensearch.common.util.io.Streams.copy(inputStream, Channels.newOutputStream(new WritableByteChannel() {

                    @SuppressForbidden(reason = "channel is based on a socket")
                    @Override
                    public int write(final ByteBuffer src) throws IOException {
                        try {
                            return AccessController.doPrivilegedChecked(() -> writeChannel.write(src));
                        } catch (final IOException ioe) {
                            final StorageException storageException = (StorageException) ExceptionsHelper.unwrap(
                                ioe,
                                StorageException.class
                            );
                            if (storageException != null) {
                                throw storageException;
                            }
                            throw ioe;
                        }
                    }

                    @Override
                    public boolean isOpen() {
                        return writeChannel.isOpen();
                    }

                    @Override
                    public void close() throws IOException {
                        AccessController.doPrivilegedChecked(writeChannel::close);
                    }
                }), buffer);
                // We don't track this operation on the http layer as
                // we do with the GET/LIST operations since this operations
                // can trigger multiple underlying http requests but only one
                // operation is billed.
                stats.trackPutOperation();
                return;
            } catch (final StorageException se) {
                final int errorCode = se.getCode();
                if (errorCode == HTTP_GONE) {
                    logger.warn(() -> new ParameterizedMessage("Retrying broken resumable upload session for blob {}", blobInfo), se);
                    storageException = ExceptionsHelper.useOrSuppress(storageException, se);
                    inputStream.reset();
                    continue;
                } else if (failIfAlreadyExists && errorCode == HTTP_PRECON_FAILED) {
                    throw new FileAlreadyExistsException(blobInfo.getBlobId().getName(), null, se.getMessage());
                }
                if (storageException != null) {
                    se.addSuppressed(storageException);
                }
                throw se;
            }
        }
        assert storageException != null;
        throw storageException;
    }

    /**
     * Upload chunks through {@link MediaHttpUploader}, so no chunk is buffered on the heap.
     * @param blobInfo the info for the blob to be uploaded
     * @param inputStream the stream containing the blob data, marked at the start of the blob
     * @param size expected size of the blob to be written
     * @param failIfAlreadyExists whether to fail with a 412 if the given blob already exists
     * @param buffer the common upload buffer to copy chunks to the connection through
     */
    private void writeBlobResumableStream(BlobInfo blobInfo, InputStream inputStream, long size, boolean failIfAlreadyExists, byte[] buffer)
        throws IOException {
        final com.google.api.services.storage.Storage storage = getResumableUploadStorage(client(), buffer);
        final InputStreamContent content = new InputStreamContent("application/octet-stream", new RewindToMarkInputStream(inputStream))
            .setLength(size)
            .setCloseInputStream(false);
        try {
            AccessController.doPrivilegedChecked(() -> {
                final com.google.api.services.storage.Storage.Objects.Insert insert = storage.objects()
                    .insert(blobInfo.getBucket(), new StorageObject().setName(blobInfo.getName()), content);
                insert.setName(blobInfo.getName());
                insert.setDisableGZipContent(true);
                if (failIfAlreadyExists) {
                    insert.setIfGenerationMatch(0L);
                }
                insert.getMediaHttpUploader().setDirectUploadEnabled(false).setChunkSize(getResumableUploadChunkSize());
                insert.executeUnparsed().disconnect();
            });
        } catch (final IOException e) {
            throw StorageException.translate(e);
        }
    }

    /**
     * Returns a JSON API client for one {@link MediaHttpUploader} upload.
     * It shares the transport, endpoint and request initializer of the SDK client and adds retry handlers.
     * @param client the SDK client to share transport
     * @param copyBuffer the buffer to copy chunks to the connection through
     * @return a JSON API client for one {@link MediaHttpUploader} upload
     */
    private static com.google.api.services.storage.Storage getResumableUploadStorage(Storage client, byte[] copyBuffer) {
        final com.google.api.services.storage.Storage storage = GoogleCloudStorageRetryingInputStream.getStorage(client);
        final HttpRequestFactory requestFactory = storage.getRequestFactory();
        final HttpRequestInitializer initializer = requestFactory.getInitializer();
        final HttpRequestInitializer uploadInitializer = getUploadInitializer(client, copyBuffer, initializer);
        return new com.google.api.services.storage.Storage.Builder(
            requestFactory.getTransport(),
            storage.getJsonFactory(),
            uploadInitializer
        ).setRootUrl(storage.getRootUrl())
            .setServicePath(storage.getServicePath())
            .setApplicationName(storage.getApplicationName())
            .build();
    }

    private static HttpRequestInitializer getUploadInitializer(Storage client, byte[] copyBuffer, HttpRequestInitializer initializer) {
        final RetrySettings retrySettings = client.getOptions().getRetrySettings();
        final int numberOfRetries = retrySettings.getMaxAttempts() > 0 ? retrySettings.getMaxAttempts() - 1 : Integer.MAX_VALUE;

        return request -> {
            if (initializer != null) {
                initializer.initialize(request);
            }
            request.setUnsuccessfulResponseHandler(retryingResponseHandler(request.getUnsuccessfulResponseHandler(), retrySettings));
            request.setIOExceptionHandler(new HttpBackOffIOExceptionHandler(newBackOff(retrySettings)));
            request.setInterceptor(copyingContentThroughBuffer(request.getInterceptor(), copyBuffer));
            request.setNumberOfRetries(numberOfRetries);
            request.setFollowRedirects(false);
        };
    }

    private static HttpUnsuccessfulResponseHandler retryingResponseHandler(
        HttpUnsuccessfulResponseHandler credentialsHandler,
        RetrySettings retrySettings
    ) {
        final HttpBackOffUnsuccessfulResponseHandler backOffHandler = new HttpBackOffUnsuccessfulResponseHandler(newBackOff(retrySettings))
            .setBackOffRequired(response -> isRetryable(response.getStatusCode()));
        return (request, response, supportsRetry) -> {
            final boolean handled = refreshCredentials(credentialsHandler, request, response, supportsRetry)
                || backOffHandler.handleResponse(request, response, supportsRetry);
            if (handled) {
                queryUploadStatusInsteadOfChunk(request);
            }
            return handled;
        };
    }

    private static boolean refreshCredentials(
        HttpUnsuccessfulResponseHandler credentialsHandler,
        HttpRequest request,
        HttpResponse response,
        boolean supportsRetry
    ) throws IOException {
        if (credentialsHandler == null) {
            return false;
        }
        final HttpUnsuccessfulResponseHandler handler = request.getUnsuccessfulResponseHandler();
        final boolean refreshed = credentialsHandler.handleResponse(request, response, supportsRetry);
        request.setUnsuccessfulResponseHandler(handler);
        return refreshed;
    }

    private static HttpExecuteInterceptor copyingContentThroughBuffer(HttpExecuteInterceptor interceptor, byte[] copyBuffer) {
        return request -> {
            if (interceptor != null) {
                interceptor.intercept(request);
            }
            if (request.getContent() instanceof AbstractInputStreamContent content) {
                request.setContent(new BufferedHttpContent(content, copyBuffer));
            }
        };
    }

    private static boolean isRetryable(int statusCode) {
        return statusCode == HTTP_CLIENT_TIMEOUT || statusCode == HTTP_TOO_MANY_REQUESTS || statusCode >= HTTP_INTERNAL_ERROR;
    }

    private static void queryUploadStatusInsteadOfChunk(HttpRequest request) {
        final String contentRange = request.getHeaders().getContentRange();
        if (contentRange != null && contentRange.startsWith("bytes */") == false) {
            request.setContent(new EmptyContent());
            request.getHeaders().setContentRange("bytes */" + contentRange.substring(contentRange.lastIndexOf('/') + 1));
        }
    }

    private static BackOff newBackOff(RetrySettings retrySettings) {
        final int initialIntervalMillis = toMillis(retrySettings.getInitialRetryDelayDuration());
        final Duration totalTimeout = retrySettings.getTotalTimeoutDuration();
        return new ExponentialBackOff.Builder().setInitialIntervalMillis(initialIntervalMillis)
            .setMultiplier(Math.max(1.0d, retrySettings.getRetryDelayMultiplier()))
            .setMaxIntervalMillis(Math.max(initialIntervalMillis, toMillis(retrySettings.getMaxRetryDelayDuration())))
            .setMaxElapsedTimeMillis(totalTimeout.isZero() || totalTimeout.isNegative() ? Integer.MAX_VALUE : toMillis(totalTimeout))
            .build();
    }

    private static int toMillis(Duration duration) {
        return (int) Math.clamp(duration.toMillis(), 1L, Integer.MAX_VALUE);
    }

    /** Writes input stream content through the given buffer. */
    private record BufferedHttpContent(AbstractInputStreamContent content, byte[] buffer) implements HttpContent {

        @Override
        public long getLength() throws IOException {
            return content.getLength();
        }

        @Override
        public String getType() {
            return content.getType();
        }

        @Override
        public boolean retrySupported() {
            return content.retrySupported();
        }

        @Override
        public void writeTo(OutputStream out) throws IOException {
            final InputStream in = content.getInputStream();
            try {
                org.opensearch.common.util.io.Streams.copy(in, out, buffer, false);
            } finally {
                if (content.getCloseInputStream()) {
                    in.close();
                }
            }
        }
    }

    /** Gives a caller its own mark on a stream. */
    static final class RewindToMarkInputStream extends FilterInputStream {

        private long position;
        private long markedPosition;

        RewindToMarkInputStream(InputStream in) {
            super(in);
        }

        @Override
        public int read() throws IOException {
            final int b = in.read();
            if (b != -1) {
                position++;
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (len == 0) {
                return 0;
            }
            final int n = in.read(b, off, len);
            if (n > 0) {
                position += n;
            }
            return n;
        }

        @Override
        public long skip(long n) throws IOException {
            final long skipped = in.skip(n);
            if (skipped > 0) {
                position += skipped;
            }
            return skipped;
        }

        @Override
        public boolean markSupported() {
            return true;
        }

        @Override
        public void mark(int ignore) {
            markedPosition = position;
        }

        @Override
        public void reset() throws IOException {
            in.reset();
            position = 0;
            in.skipNBytes(markedPosition);
            position = markedPosition;
        }

        @Override
        public void close() {}
    }

    /**
     * Uploads a blob using the "multipart upload" method (a single
     * 'multipart/related' request containing both data and metadata. The request is
     * gziped), see:
     * https://cloud.google.com/storage/docs/json_api/v1/how-tos/multipart-upload
     *  @param blobInfo the info for the blob to be uploaded
     * @param inputStream the stream containing the blob data
     * @param blobSize the size
     * @param failIfAlreadyExists whether to throw a FileAlreadyExistsException if the given blob already exists
     */
    private void writeBlobMultipart(BlobInfo blobInfo, InputStream inputStream, long blobSize, boolean failIfAlreadyExists)
        throws IOException {
        assert blobSize <= getLargeBlobThresholdInBytes() : "large blob uploads should use the resumable upload method";
        final byte[] buffer = new byte[Math.toIntExact(blobSize)];
        Streams.readFully(inputStream, buffer);
        try {
            final Storage.BlobTargetOption[] targetOptions = failIfAlreadyExists
                ? new Storage.BlobTargetOption[] { Storage.BlobTargetOption.doesNotExist() }
                : new Storage.BlobTargetOption[0];
            AccessController.doPrivilegedChecked(() -> client().create(blobInfo, buffer, targetOptions));
            // We don't track this operation on the http layer as
            // we do with the GET/LIST operations since this operations
            // can trigger multiple underlying http requests but only one
            // operation is billed.
            stats.trackPostOperation();
        } catch (final StorageException se) {
            if (failIfAlreadyExists && se.getCode() == HTTP_PRECON_FAILED) {
                throw new FileAlreadyExistsException(blobInfo.getBlobId().getName(), null, se.getMessage());
            }
            throw se;
        }
    }

    /**
     * Deletes the given path and all its children.
     *
     * @param pathStr Name of path to delete
     */
    DeleteResult deleteDirectory(String pathStr) throws IOException {
        return AccessController.doPrivilegedChecked(() -> {
            DeleteResult deleteResult = DeleteResult.ZERO;
            Page<Blob> page = client().list(bucketName, BlobListOption.prefix(pathStr));
            do {
                final Collection<String> blobsToDelete = new ArrayList<>();
                final AtomicLong blobsDeleted = new AtomicLong(0L);
                final AtomicLong bytesDeleted = new AtomicLong(0L);
                page.getValues().forEach(b -> {
                    blobsToDelete.add(b.getName());
                    blobsDeleted.incrementAndGet();
                    bytesDeleted.addAndGet(b.getSize());
                });
                deleteBlobsIgnoringIfNotExists(blobsToDelete);
                deleteResult = deleteResult.add(blobsDeleted.get(), bytesDeleted.get());
                page = page.getNextPage();
            } while (page != null);
            return deleteResult;
        });
    }

    /**
     * Deletes multiple blobs from the specific bucket using a batch request
     *
     * @param blobNames names of the blobs to delete
     */
    void deleteBlobsIgnoringIfNotExists(Collection<String> blobNames) throws IOException {
        if (blobNames.isEmpty()) {
            return;
        }
        final List<BlobId> blobIdsToDelete = blobNames.stream().map(blob -> BlobId.of(bucketName, blob)).collect(Collectors.toList());
        final List<BlobId> failedBlobs = Collections.synchronizedList(new ArrayList<>());
        try {
            AccessController.doPrivilegedChecked(() -> {
                final AtomicReference<StorageException> ioe = new AtomicReference<>();
                final StorageBatch batch = client().batch();
                for (BlobId blob : blobIdsToDelete) {
                    batch.delete(blob).notify(new BatchResult.Callback<Boolean, StorageException>() {
                        @Override
                        public void success(Boolean result) {}

                        @Override
                        public void error(StorageException exception) {
                            if (exception.getCode() != HTTP_NOT_FOUND) {
                                failedBlobs.add(blob);
                                if (ioe.compareAndSet(null, exception) == false) {
                                    ioe.get().addSuppressed(exception);
                                }
                            }
                        }
                    });
                }
                batch.submit();

                final StorageException exception = ioe.get();
                if (exception != null) {
                    throw exception;
                }
            });
        } catch (final Exception e) {
            throw new IOException("Exception when deleting blobs [" + failedBlobs + "]", e);
        }
        assert failedBlobs.isEmpty();
    }

    private static String buildKey(String keyPath, String s) {
        assert s != null;
        return keyPath + s;
    }

    @Override
    public Map<String, Long> stats() {
        return stats.toMap();
    }
}
