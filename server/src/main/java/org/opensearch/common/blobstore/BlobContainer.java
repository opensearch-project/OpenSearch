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

package org.opensearch.common.blobstore;

import org.apache.logging.log4j.LogManager;
import org.opensearch.cluster.metadata.CryptoMetadata;
import org.opensearch.common.CheckedFunction;
import org.opensearch.common.Nullable;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.common.blobstore.ConditionalWrite.ConditionalWriteOptions;
import org.opensearch.common.blobstore.ConditionalWrite.ConditionalWriteResponse;
import org.opensearch.core.action.ActionListener;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * An interface for managing a repository of blob entries, where each blob entry is just a named group of bytes.
 *
 * @opensearch.internal
 */
public interface BlobContainer {

    /**
     * Gets the {@link BlobPath} that defines the implementation specific paths to where the blobs are contained.
     *
     * @return  the BlobPath where the blobs are contained
     */
    BlobPath path();

    /**
     * Tests whether a blob with the given blob name exists in the container.
     *
     * @param   blobName
     *          The name of the blob whose existence is to be determined.
     * @return  {@code true} if a blob exists in the {@link BlobContainer} with the given name, and {@code false} otherwise.
     */
    boolean blobExists(String blobName) throws IOException;

    /**
     * Returns metadata for one exact blob name.
     *
     * <p>This method guarantees exact-name resolution, not a native object-properties request or listing-free lookup.
     * For compatibility, the default implementation uses prefix listing and verifies the returned name matches exactly.
     * Providers should override this method when they expose a native object-properties operation to avoid prefix listing.
     *
     * @param blobName The exact blob name.
     * @return Metadata for the requested blob.
     * @throws NoSuchFileException if the blob does not exist.
     * @throws IOException if the metadata cannot be read.
     */
    default BlobMetadata getBlobMetadata(String blobName) throws IOException {
        final List<BlobMetadata> metadata = listBlobsByPrefixInSortedOrder(blobName, 1, BlobNameSortOrder.LEXICOGRAPHIC);
        if (metadata.size() == 1 && metadata.get(0).name().equals(blobName)) {
            return metadata.get(0);
        }
        throw new NoSuchFileException(blobName);
    }

    /**
     * Creates a new {@link InputStream} for the given blob name.
     *
     * @param   blobName
     *          The name of the blob to get an {@link InputStream} for.
     * @return  The {@code InputStream} to read the blob.
     * @throws  NoSuchFileException if the blob does not exist
     * @throws  IOException if the blob can not be read.
     */
    InputStream readBlob(String blobName) throws IOException;

    /**
     * Creates a new {@link InputStreamWithMetadata} for the given blob name.
     *
     * @param   blobName
     *          The name of the blob to get an {@link InputStream} for.
     * @return  The {@link InputStreamWithMetadata} of the blob.
     * @throws  NoSuchFileException if the blob does not exist
     * @throws  IOException if the blob can not be read.
     */
    @ExperimentalApi
    default InputStreamWithMetadata readBlobWithMetadata(String blobName) throws IOException {
        throw new UnsupportedOperationException("readBlobWithMetadata is not implemented yet");
    };

    /**
     * Creates a new {@link InputStream} that can be used to read the given blob starting from
     * a specific {@code position} in the blob. The {@code length} is an indication of the
     * number of bytes that are expected to be read from the {@link InputStream}.
     *
     * @param blobName The name of the blob to get an {@link InputStream} for.
     * @param position The position in the blob where the next byte will be read.
     * @param length   An indication of the number of bytes to be read.
     * @return The {@code InputStream} to read the blob.
     * @throws NoSuchFileException if the blob does not exist
     * @throws IOException         if the blob can not be read.
     */
    InputStream readBlob(String blobName, long position, long length) throws IOException;

    /**
     * Provides a hint to clients for a suitable length to use with {@link BlobContainer#readBlob(String, long, long)}.
     * <p>
     * Some blob containers have nontrivial costs attached to each readBlob call, so it is a good idea for consumers to speculatively
     * request more data than they need right now and to re-use this stream for future needs if possible.
     * <p>
     * Also, some blob containers return streams that are expensive to close before the stream has been fully consumed, and the cost may
     * depend on the length of the data that was left unconsumed. For these containers it's best to bound the cost of a partial read by
     * bounding the length of the data requested.
     *
     * @return a hint to consumers regarding the length of data to request if there is a good chance that future reads can be satisfied from
     * the same stream.
     *
     */
    default long readBlobPreferredLength() {
        throw new UnsupportedOperationException(); // NORELEASE
    }

    /**
     * Reads blob content from the input stream and writes it to the container in a new blob with the given name,
     applying any conditional checks specified in {@code options}. This operation is atomic: if any precondition fails or the write
     * encounters an error, no data will be persisted and the failure will be signaled via {@link ActionListener}
     * The {@code ActionListener<ConditionalWriteResponse>} is invoked with the new identifier if the operation succeeds.
     *
     * @param   blobName
     *          The name of the blob to write the contents of the input stream to.
     * @param   inputStream
     *          The input stream from which to retrieve the bytes to write to the blob.
     * @param   blobSize
     *          The size of the blob to be written, in bytes.  It is implementation dependent whether
     *          this value is used in writing the blob to the repository.
     * @param   failIfAlreadyExists
     *          whether to throw a FileAlreadyExistsException if the given blob already exists
     * @param   options
     *          The {@link ConditionalWriteOptions} specifying the preconditions that must be met for the upload to proceed.
     * @param   listener
     *          The {@link ActionListener} to which upload events and the result will be published.
     * @throws  FileAlreadyExistsException if failIfAlreadyExists is true and a blob by the same name already exists
     * @throws  IOException if the input stream could not be read, the upload fails (including identifier mismatches), or the target blob
     *                     could not be written to
     */
    default void writeBlobConditionally(
        String blobName,
        InputStream inputStream,
        long blobSize,
        boolean failIfAlreadyExists,
        ConditionalWriteOptions options,
        ActionListener<ConditionalWriteResponse> listener
    ) throws IOException {
        throw new UnsupportedOperationException("writeBlobConditionally is not implemented yet");
    }

    /**
     * Reads blob content from the input stream and writes it to the container in a new blob with the given name.
     * This method assumes the container does not already contain a blob of the same blobName.  If a blob by the
     * same name already exists, the operation will fail and an {@link IOException} will be thrown.
     *
     * @param   blobName
     *          The name of the blob to write the contents of the input stream to.
     * @param   inputStream
     *          The input stream from which to retrieve the bytes to write to the blob.
     * @param   blobSize
     *          The size of the blob to be written, in bytes.  It is implementation dependent whether
     *          this value is used in writing the blob to the repository.
     * @param   failIfAlreadyExists
     *          whether to throw a FileAlreadyExistsException if the given blob already exists
     * @throws  FileAlreadyExistsException if failIfAlreadyExists is true and a blob by the same name already exists
     * @throws  IOException if the input stream could not be read, or the target blob could not be written to.
     */
    void writeBlob(String blobName, InputStream inputStream, long blobSize, boolean failIfAlreadyExists) throws IOException;

    /**
     * Reads blob content from the input stream and writes it to the container in a new blob with the given name,
     * attaching the provided metadata and applying any conditional checks specified in {@code options}. this operation is atomic:
     * if any precondition fails or the write encounters an error, no data will be persisted and the failure will be signaled via {@link ActionListener}
     * The {@code ActionListener<ConditionalWriteResponse>} is invoked with the new identifier if the operation succeeds.
     *
     * @param   blobName
     *          The name of the blob to write the contents of the input stream to.
     * @param   inputStream
     *          The input stream from which to retrieve the bytes to write to the blob.
     * @param   metadata
     *          The metadata to be associate with the blob upload.
     * @param   blobSize
     *          The size of the blob to be written, in bytes.  It is implementation dependent whether
     *          this value is used in writing the blob to the repository.
     * @param   failIfAlreadyExists
     *          whether to throw a FileAlreadyExistsException if the given blob already exists
     * @param   options
     *          The {@link ConditionalWriteOptions} specifying the preconditions that must be met for the upload to proceed.
     * @param   listener
     *          The {@link ActionListener} to which upload events and the result will be published.
     * @throws  FileAlreadyExistsException
     *          if failIfAlreadyExists is true and a blob by the same name already exists
     * @throws  IOException if the input stream could not be read, the upload fails (including identifier mismatches), or the target blob
     *                     could not be written to
     */
    @ExperimentalApi
    default void writeBlobWithMetadataConditionally(
        String blobName,
        InputStream inputStream,
        long blobSize,
        boolean failIfAlreadyExists,
        @Nullable Map<String, String> metadata,
        ConditionalWriteOptions options,
        ActionListener<ConditionalWriteResponse> listener
    ) throws IOException {
        throw new UnsupportedOperationException("writeBlobWithMetadataConditionally is not implemented yet");
    }

    /**
     * Reads blob content from the input stream and writes it to the container in a new blob with the given name, and metadata.
     * This method assumes the container does not already contain a blob of the same blobName. If a blob by the
     * same name already exists, the operation will fail and an {@link IOException} will be thrown.
     *
     * @param   blobName
     *          The name of the blob to write the contents of the input stream to.
     * @param   inputStream
     *          The input stream from which to retrieve the bytes to write to the blob.
     * @param   metadata
     *          The metadata to be associate with the blob upload.
     * @param   blobSize
     *          The size of the blob to be written, in bytes.  It is implementation dependent whether
     *          this value is used in writing the blob to the repository.
     * @param   failIfAlreadyExists
     *          whether to throw a FileAlreadyExistsException if the given blob already exists
     * @throws  FileAlreadyExistsException if failIfAlreadyExists is true and a blob by the same name already exists
     * @throws  IOException if the input stream could not be read, or the target blob could not be written to.
     */
    @ExperimentalApi
    default void writeBlobWithMetadata(
        String blobName,
        InputStream inputStream,
        long blobSize,
        boolean failIfAlreadyExists,
        @Nullable Map<String, String> metadata
    ) throws IOException {
        throw new UnsupportedOperationException("writeBlobWithMetadata is not implemented yet");
    };

    /**
     * Reads blob content from the input stream and writes it to the container in a new blob with the given name, metadata,
     * and optional encryption settings for index-level encryption override.
     * This method assumes the container does not already contain a blob of the same blobName. If a blob by the
     * same name already exists, the operation will fail and an {@link IOException} will be thrown.
     *
     * @param   blobName
     *          The name of the blob to write the contents of the input stream to.
     * @param   inputStream
     *          The input stream from which to retrieve the bytes to write to the blob.
     * @param   blobSize
     *          The size of the blob to be written, in bytes.  It is implementation dependent whether
     *          this value is used in writing the blob to the repository.
     * @param   failIfAlreadyExists
     *          whether to throw a FileAlreadyExistsException if the given blob already exists
     * @param   metadata
     *          The metadata to be associate with the blob upload.
     * @param   cryptoMetadata
     *          Optional CryptoMetadata for index-level encryption override (null = use repository defaults)
     * @throws  FileAlreadyExistsException if failIfAlreadyExists is true and a blob by the same name already exists
     * @throws  IOException if the input stream could not be read, or the target blob could not be written to.
     */
    @ExperimentalApi
    default void writeBlobWithMetadata(
        String blobName,
        InputStream inputStream,
        long blobSize,
        boolean failIfAlreadyExists,
        @Nullable Map<String, String> metadata,
        @Nullable CryptoMetadata cryptoMetadata
    ) throws IOException {
        // Default implementation: delegate to non-crypto version
        writeBlobWithMetadata(blobName, inputStream, blobSize, failIfAlreadyExists, metadata);
    };

    /**
     * Reads blob content from the input stream and writes it to the container in a new blob with the given name,
     * using an atomic write operation if the implementation supports it.
     * <p>
     * This method assumes the container does not already contain a blob of the same blobName.  If a blob by the
     * same name already exists, the operation will fail and an {@link IOException} will be thrown.
     *
     * @param   blobName
     *          The name of the blob to write the contents of the input stream to.
     * @param   inputStream
     *          The input stream from which to retrieve the bytes to write to the blob.
     * @param   blobSize
     *          The size of the blob to be written, in bytes.  It is implementation dependent whether
     *          this value is used in writing the blob to the repository.
     * @param   failIfAlreadyExists
     *          whether to throw a FileAlreadyExistsException if the given blob already exists
     * @throws  FileAlreadyExistsException if failIfAlreadyExists is true and a blob by the same name already exists
     * @throws  IOException if the input stream could not be read, or the target blob could not be written to.
     */
    void writeBlobAtomic(String blobName, InputStream inputStream, long blobSize, boolean failIfAlreadyExists) throws IOException;

    /**
     * Reads blob content from the input stream and writes it to the container in a new blob with the given name, and metadata
     * using an atomic write operation if the implementation supports it.
     * <p>
     * This method assumes the container does not already contain a blob of the same blobName. If a blob by the
     * same name already exists, the operation will fail and an {@link IOException} will be thrown.
     *
     * @param   blobName
     *          The name of the blob to write the contents of the input stream to.
     * @param   inputStream
     *          The input stream from which to retrieve the bytes to write to the blob.
     * @param   metadata
     *          The metadata to be associate with the blob upload.
     * @param   blobSize
     *          The size of the blob to be written, in bytes.  It is implementation dependent whether
     *          this value is used in writing the blob to the repository.
     * @param   failIfAlreadyExists
     *          whether to throw a FileAlreadyExistsException if the given blob already exists
     * @throws  FileAlreadyExistsException if failIfAlreadyExists is true and a blob by the same name already exists
     * @throws  IOException if the input stream could not be read, or the target blob could not be written to.
     */
    @ExperimentalApi
    default void writeBlobAtomicWithMetadata(
        String blobName,
        InputStream inputStream,
        @Nullable Map<String, String> metadata,
        long blobSize,
        boolean failIfAlreadyExists
    ) throws IOException {
        throw new UnsupportedOperationException("writeBlobAtomicWithMetadata is not implemented yet");
    };

    /**
     * Returns {@code true} if conditional (compare-and-swap) writes via {@link #writeBlobConditionally} and versioned
     * reads via {@link #readBlobWithVersion} are <b>enforced by the store</b>.
     * <p>
     * Store-enforced is the whole point of the flag, so it is stricter than "the methods do not throw". The precondition
     * must be evaluated by the backing store, as S3 conditional writes, GCS generation preconditions and Azure ETag
     * preconditions are - which is what makes the result hold against concurrent writers in other processes and on other
     * hosts. A container may perfectly well implement the two methods using in-process locking and still return
     * {@code false} here: the calls work, but the guarantee callers actually want does not hold. Emulation is not
     * support.
     * <p>
     * The distinction matters because the one caller of this flag, remote store primary fencing, uses a conditional
     * write to exclude a writer it cannot see. An emulated precondition would let two nodes both believe they hold the
     * fence, which is worse than running unfenced, since the shard would report itself protected.
     */
    @ExperimentalApi
    default boolean isConditionalWriteSupported() {
        return false;
    }

    /**
     * Reads the full content of a blob along with the opaque version token (e.g. ETag) it had when read. The token
     * can be passed to {@link #writeBlobConditionally} to perform a compare-and-swap update.
     * <p>
     * Intended for small control blobs only; the full content is materialized in memory.
     *
     * @param   blobName The name of the blob to read.
     * @return  the blob content and its version token
     * @throws  NoSuchFileException if the blob does not exist
     * @throws  IOException if the blob can not be read
     */
    @ExperimentalApi
    default VersionedBlob readBlobWithVersion(String blobName) throws IOException {
        throw new UnsupportedOperationException("readBlobWithVersion is not implemented yet");
    }

    /**
     * Writes a blob only if it has not been modified since the supplied version token was read (compare-and-swap).
     * A {@code null} expected version token means the blob is expected to not exist, i.e. create-if-absent.
     * <p>
     * Intended for small control blobs only (e.g. fencing tokens); implementations may reject large blobs.
     *
     * @param   blobName             The name of the blob to write.
     * @param   inputStream          The input stream from which to retrieve the bytes to write.
     * @param   blobSize             The size of the blob to be written, in bytes.
     * @param   expectedVersionToken The version token the blob is expected to currently have, or {@code null} if the
     *                               blob is expected to not exist.
     * @return  the version token of the newly written blob
     * @throws  BlobVersionConflictException if the precondition failed, i.e. another writer modified or created the blob
     * @throws  IOException if the input stream could not be read, or the target blob could not be written to
     */
    @ExperimentalApi
    default String writeBlobConditionally(String blobName, InputStream inputStream, long blobSize, @Nullable String expectedVersionToken)
        throws IOException {
        throw new UnsupportedOperationException("writeBlobConditionally is not implemented yet");
    }

    /**
     * Deletes this container and all its contents from the repository.
     *
     * @return delete result
     * @throws IOException on failure
     */
    DeleteResult delete() throws IOException;

    /**
     * Deletes the blobs with given names. This method will not throw an exception
     * when one or multiple of the given blobs don't exist and simply ignore this case.
     *
     * @param   blobNames  The names of the blob to delete.
     * @throws  IOException if a subset of blob exists but could not be deleted.
     */
    void deleteBlobsIgnoringIfNotExists(List<String> blobNames) throws IOException;

    /**
     * Lists all blobs in the container.
     *
     * @return  A map of all the blobs in the container.  The keys in the map are the names of the blobs and
     *          the values are {@link BlobMetadata}, containing basic information about each blob.
     * @throws  IOException if there were any failures in reading from the blob container.
     */
    Map<String, BlobMetadata> listBlobs() throws IOException;

    /**
     * Lists all child containers under this container. A child container is defined as a container whose {@link #path()} method returns
     * a path that has this containers {@link #path()} return as its prefix and has one more path element than the current
     * container's path.
     *
     * @return Map of name of the child container to child container
     * @throws IOException on failure to list child containers
     */
    Map<String, BlobContainer> children() throws IOException;

    /**
     * Lists all blobs in the container that match the specified prefix.
     *
     * @param   blobNamePrefix
     *          The prefix to match against blob names in the container.
     * @return  A map of the matching blobs in the container.  The keys in the map are the names of the blobs
     *          and the values are {@link BlobMetadata}, containing basic information about each blob.
     * @throws  IOException if there were any failures in reading from the blob container.
     */
    Map<String, BlobMetadata> listBlobsByPrefix(String blobNamePrefix) throws IOException;

    /**
     * The type representing sort order of blob names
     */
    enum BlobNameSortOrder {

        LEXICOGRAPHIC(Comparator.comparing(BlobMetadata::name));

        final Comparator<BlobMetadata> comparator;

        public Comparator<BlobMetadata> comparator() {
            return comparator;
        }

        BlobNameSortOrder(final Comparator<BlobMetadata> comparator) {
            this.comparator = comparator;
        }
    }

    /**
     * Lists all blobs in the container that match the specified prefix in lexicographic order
     * @param blobNamePrefix The prefix to match against blob names in the container.
     * @param limit Limits the result size to min(limit, number of keys)
     * @param blobNameSortOrder Comparator to sort keys with
     * @param listener the listener to be notified upon request completion
     */
    default void listBlobsByPrefixInSortedOrder(
        String blobNamePrefix,
        int limit,
        BlobNameSortOrder blobNameSortOrder,
        ActionListener<List<BlobMetadata>> listener
    ) {
        if (limit < 0) {
            throw new IllegalArgumentException("limit should not be a negative value");
        }
        try {
            listener.onResponse(listBlobsByPrefixInSortedOrder(blobNamePrefix, limit, blobNameSortOrder));
        } catch (Exception e) {
            listener.onFailure(e);
        }
    }

    default List<BlobMetadata> listBlobsByPrefixInSortedOrder(String blobNamePrefix, int limit, BlobNameSortOrder blobNameSortOrder)
        throws IOException {
        if (limit < 0) {
            throw new IllegalArgumentException("limit should not be a negative value");
        }
        LogManager.getLogger(this.getClass()).warn("loading all blobs with prefix into memory for sorting");
        List<BlobMetadata> blobNames = new ArrayList<>(listBlobsByPrefix(blobNamePrefix).values());
        blobNames.sort(blobNameSortOrder.comparator());
        return blobNames.subList(0, Math.min(blobNames.size(), limit));
    }

    /**
     * Lists the blobs that match the prefix in sorted order, one page at a time, without holding the whole listing. Pages come
     * in order and are never empty. The listing stops when the consumer returns false or after the last page. Consumer
     * exceptions propagate unchanged, and a failed listing may already have delivered pages. The default lists nothing.
     *
     * @param blobNamePrefix    the prefix to match against blob names in the container
     * @param startAfter        list only blobs whose names sort after this name, or null to start from the first blob
     * @param blobNameSortOrder the order to list blobs in
     * @param pageConsumer      receives each page; returns false to stop the listing
     * @return false, without calling {@code pageConsumer}, if this container cannot list page by page in this order
     * @throws IOException if the listing fails
     */
    default boolean listBlobsByPrefixInSortedOrderByPage(
        String blobNamePrefix,
        @Nullable String startAfter,
        BlobNameSortOrder blobNameSortOrder,
        CheckedFunction<List<BlobMetadata>, Boolean, IOException> pageConsumer
    ) throws IOException {
        return false;
    }
}
