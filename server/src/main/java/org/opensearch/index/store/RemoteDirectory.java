/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.store;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.Lock;
import org.opensearch.ExceptionsHelper;
import org.opensearch.action.LatchedActionListener;
import org.opensearch.cluster.metadata.CryptoMetadata;
import org.opensearch.common.CheckedFunction;
import org.opensearch.common.Nullable;
import org.opensearch.common.blobstore.AsyncMultiStreamBlobContainer;
import org.opensearch.common.blobstore.BlobContainer;
import org.opensearch.common.blobstore.BlobMetadata;
import org.opensearch.common.blobstore.exception.CorruptFileException;
import org.opensearch.common.blobstore.stream.write.WriteContext;
import org.opensearch.common.blobstore.stream.write.WritePriority;
import org.opensearch.common.blobstore.transfer.RemoteTransferContainer;
import org.opensearch.common.blobstore.transfer.stream.OffsetRangeIndexInputStream;
import org.opensearch.common.blobstore.transfer.stream.OffsetRangeInputStream;
import org.opensearch.common.lucene.store.ByteArrayIndexInput;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.unit.ByteSizeUnit;
import org.opensearch.index.store.exception.ChecksumCombinationException;
import org.opensearch.index.store.remote.FormatBlobRouter;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import static org.opensearch.common.blobstore.transfer.RemoteTransferContainer.checksumOfChecksum;

/**
 * A {@code RemoteDirectory} provides an abstraction layer for storing a list of files to a remote store.
 * A remoteDirectory contains only files (no sub-folder hierarchy). This class does not support all the methods in
 * the Directory interface. Currently, it contains implementation of methods which are used to copy files to/from
 * the remote store. Implementation of remaining methods will be added as remote store is integrated with
 * replication, peer recovery etc.
 *
 * @opensearch.internal
 */
public class RemoteDirectory extends Directory {

    protected final BlobContainer blobContainer;
    private static final Logger logger = LogManager.getLogger(RemoteDirectory.class);

    private final UnaryOperator<OffsetRangeInputStream> uploadRateLimiter;

    private final UnaryOperator<OffsetRangeInputStream> lowPriorityUploadRateLimiter;

    private final DownloadRateLimiterProvider downloadRateLimiterProvider;

    /**
     * Map containing the mapping of segment files that are pending download as part of the pre-copy (warm) phase of
     * {@link org.opensearch.index.engine.MergedSegmentWarmer}. The key is the local filename and value is the remote filename.
     */
    protected final Map<String, String> pendingDownloadMergedSegments;

    /**
     * Number of bytes in the segment file to store checksum
     */
    private static final int SEGMENT_CHECKSUM_BYTES = 8;

    public BlobContainer getBlobContainer() {
        return blobContainer;
    }

    public RemoteDirectory(BlobContainer blobContainer) {
        this(blobContainer, UnaryOperator.identity(), UnaryOperator.identity(), UnaryOperator.identity(), UnaryOperator.identity(), null);
    }

    public RemoteDirectory(
        BlobContainer blobContainer,
        UnaryOperator<OffsetRangeInputStream> uploadRateLimiter,
        UnaryOperator<OffsetRangeInputStream> lowPriorityUploadRateLimiter,
        UnaryOperator<InputStream> downloadRateLimiter,
        UnaryOperator<InputStream> lowPriorityDownloadRateLimiter,
        Map<String, String> pendingDownloadMergedSegments
    ) {
        this.blobContainer = blobContainer;
        this.lowPriorityUploadRateLimiter = lowPriorityUploadRateLimiter;
        this.uploadRateLimiter = uploadRateLimiter;
        this.downloadRateLimiterProvider = new DownloadRateLimiterProvider(downloadRateLimiter, lowPriorityDownloadRateLimiter);
        this.pendingDownloadMergedSegments = pendingDownloadMergedSegments;
    }

    /**
     * Returns names of all files stored in this directory. The output must be in sorted (UTF-16,
     * java's {@link String#compareTo}) order.
     */
    @Override
    public String[] listAll() throws IOException {
        return blobContainer.listBlobs().keySet().stream().sorted().toArray(String[]::new);
    }

    /**
     * Returns names of files with given prefix in this directory.
     * @param filenamePrefix The prefix to match against file names in the directory
     * @return A list of the matching filenames in the directory
     * @throws IOException if there were any failures in reading from the blob container
     */
    public Collection<String> listFilesByPrefix(String filenamePrefix) throws IOException {
        return blobContainer.listBlobsByPrefix(filenamePrefix).keySet();
    }

    public List<String> listFilesByPrefixInLexicographicOrder(String filenamePrefix, int limit) throws IOException {
        List<String> sortedBlobList = new ArrayList<>();
        AtomicReference<Exception> exception = new AtomicReference<>();
        final CountDownLatch latch = new CountDownLatch(1);
        LatchedActionListener<List<BlobMetadata>> actionListener = new LatchedActionListener<>(new ActionListener<>() {
            @Override
            public void onResponse(List<BlobMetadata> blobMetadata) {
                sortedBlobList.addAll(blobMetadata.stream().map(BlobMetadata::name).collect(Collectors.toList()));
            }

            @Override
            public void onFailure(Exception e) {
                exception.set(e);
            }
        }, latch);

        try {
            blobContainer.listBlobsByPrefixInSortedOrder(
                filenamePrefix,
                limit,
                BlobContainer.BlobNameSortOrder.LEXICOGRAPHIC,
                actionListener
            );
            latch.await();
        } catch (InterruptedException e) {
            throw new IOException("Exception in listFilesByPrefixInLexicographicOrder with prefix: " + filenamePrefix, e);
        }
        if (exception.get() != null) {
            throw new IOException(exception.get());
        } else {
            return sortedBlobList;
        }
    }

    /**
     * Lists the names of files with the given prefix in lexicographic order, one page at a time.
     * See {@link BlobContainer#listBlobsByPrefixInSortedOrderByPage}.
     *
     * @param filenamePrefix the prefix to match against file names
     * @param startAfter     list only files whose names sort after this name, or null to start from the first file
     * @param pageConsumer   receives each page of names; returns false to stop the listing
     * @return false if the blob container cannot list page by page, in which case {@code pageConsumer} is not called
     * @throws IOException if the listing fails
     */
    public boolean listFilesByPrefixInLexicographicOrderByPage(
        String filenamePrefix,
        @Nullable String startAfter,
        CheckedFunction<List<String>, Boolean, IOException> pageConsumer
    ) throws IOException {
        return blobContainer.listBlobsByPrefixInSortedOrderByPage(
            filenamePrefix,
            startAfter,
            BlobContainer.BlobNameSortOrder.LEXICOGRAPHIC,
            page -> pageConsumer.apply(page.stream().map(BlobMetadata::name).collect(Collectors.toList()))
        );
    }

    /**
     * Returns stream emitted from by blob object. Should be used with a closeable block.
     *
     * @param fileName Name of file
     * @return Stream from the blob object
     * @throws IOException if fetch of stream fails with IO error
     */
    public InputStream getBlobStream(String fileName) throws IOException {
        return blobContainer.readBlob(fileName);
    }

    /**
     * Removes an existing file in the directory.
     *
     * <p>This method will not throw an exception when the file doesn't exist and simply ignores this case.
     * This is a deviation from the {@code Directory} interface where it is expected to throw either
     * {@link NoSuchFileException} or {@link FileNotFoundException} if {@code name} points to a non-existing file.
     *
     * @param name the name of an existing file.
     * @throws IOException if the file exists but could not be deleted.
     */
    @Override
    public void deleteFile(String name) throws IOException {
        // ToDo: Add a check for file existence
        blobContainer.deleteBlobsIgnoringIfNotExists(Collections.singletonList(name));
    }

    /**
     * Removes multiple existing files in the directory in a batch operation.
     *
     * <p>This method will not throw an exception when a file doesn't exist and simply ignores missing files.
     * This is consistent with the behavior of {@link #deleteFile(String)}.
     *
     * @param names the collection of filenames to delete.
     * @throws IOException if the files exist but could not be deleted.
     */
    public void deleteFiles(List<String> names) throws IOException {
        if (names == null || names.isEmpty()) {
            return;
        }
        blobContainer.deleteBlobsIgnoringIfNotExists(names);
    }

    /**
     * Creates and returns a new instance of {@link RemoteIndexOutput} which will be used to copy files to the remote
     * store.
     *
     * <p> In the {@link Directory} interface, it is expected to throw {@link java.nio.file.FileAlreadyExistsException}
     * if the file already exists in the remote store. As this method does not open a file, it does not throw the
     * exception.
     *
     * @param name the name of the file to copy to remote store.
     */
    @Override
    public IndexOutput createOutput(String name, IOContext context) {
        return new RemoteIndexOutput(name, blobContainer);
    }

    /**
     * Opens a stream for reading an existing file and returns {@link RemoteIndexInput} enclosing the stream.
     *
     * @param name the name of an existing file.
     * @throws IOException in case of I/O error
     * @throws NoSuchFileException if the file does not exist
     */
    @Override
    public IndexInput openInput(String name, IOContext context) throws IOException {
        return openInput(name, fileLength(name), context);
    }

    /**
     * Opens a stream for reading one block from the existing file and returns {@link RemoteIndexInput} enclosing
     * the block stream.
     * @param name the name of an existing file.
     * @param position block start position
     * @param length block length
     * @param fileLength file length
     * @param context desired {@link IOContext} context
     * @return the {@link RemoteIndexInput} enclosing the block stream
     * @throws IOException in case of I/O error
     * @throws NoSuchFileException if the file does not exist
     */
    public IndexInput openBlockInput(String name, long position, long length, long fileLength, IOContext context) throws IOException {
        try {
            return getBlockInput(name, position, length, fileLength);
        } catch (Exception e) {
            logger.error("Exception while reading blob for file: " + name + " for path " + blobContainer.path());
            throw e;
        }
    }

    /**
     * Opens a stream for reading the existing file and returns {@link RemoteIndexInput} enclosing
     * the stream.
     * @param name the name of an existing file.
     * @param fileLength file length
     * @param context desired {@link IOContext} context
     * @return the {@link RemoteIndexInput} enclosing the block stream
     * @throws IOException in case of I/O error
     * @throws NoSuchFileException if the file does not exist
     */
    public IndexInput openInput(String name, long fileLength, IOContext context) throws IOException {
        InputStream inputStream = null;
        try {
            inputStream = blobContainer.readBlob(name);
            UnaryOperator<InputStream> rateLimiter = downloadRateLimiterProvider.get(name);
            return new RemoteIndexInput(name, rateLimiter.apply(inputStream), fileLength);
        } catch (Exception e) {
            // In case the RemoteIndexInput creation fails, close the input stream to avoid file handler leak.
            if (inputStream != null) {
                try {
                    inputStream.close();
                } catch (Exception closeEx) {
                    e.addSuppressed(closeEx);
                }
            }
            logger.error("Exception while reading blob for file: " + name + " for path " + blobContainer.path());
            throw e;
        }
    }

    /**
     * Opens a stream that reads the existing file as multiple byte-range parts in parallel while presenting the
     * bytes sequentially, and returns a {@link RemoteIndexInput} enclosing it. Parts ahead of the reader are
     * prefetched on {@code executor} subject to the node-wide {@code permits} budget; see
     * {@link ParallelPartInputStream} for the exact semantics.
     *
     * @param name       the name of an existing file
     * @param fileLength file length
     * @param context    desired {@link IOContext} context
     * @param partSize   size of each byte-range part
     * @param executor   executor on which prefetch tasks run
     * @param permits    node-wide budget bounding the number of prefetched parts in flight
     * @return the {@link RemoteIndexInput} enclosing the multi-part stream
     */
    public IndexInput openParallelInput(
        String name,
        long fileLength,
        IOContext context,
        long partSize,
        Executor executor,
        ParallelDownloadPermits permits
    ) {
        final InputStream inputStream = new ParallelPartInputStream(
            getBlobContainerForBlob(name),
            name,
            fileLength,
            partSize,
            executor,
            permits,
            downloadRateLimiterProvider.get(name)
        );
        return new RemoteIndexInput(name, inputStream, fileLength);
    }

    /**
     * Resolves the {@link BlobContainer} that holds the given blob. Subclasses that spread blobs across several
     * containers override this.
     */
    protected BlobContainer getBlobContainerForBlob(String name) {
        return blobContainer;
    }

    /**
     * Closes the remote directory. Currently, it is a no-op.
     * If remote directory maintains a state in future, we need to clean it before closing the directory
     */
    @Override
    public void close() throws IOException {
        // Do nothing
    }

    /**
     * Returns the byte length of a file in the directory.
     *
     * @param name the name of an existing file.
     * @throws IOException in case of I/O error
     * @throws NoSuchFileException if the file does not exist
     */
    @Override
    public long fileLength(String name) throws IOException {
        return blobContainer.getBlobMetadata(name).length();
    }

    /**
     * Guaranteed to throw an exception and leave the directory unmodified.
     * Once soft deleting is supported segment files in the remote store, this method will provide details of
     * number of files marked as deleted but not actually deleted from the remote store.
     *
     * @throws UnsupportedOperationException always
     */
    @Override
    public Set<String> getPendingDeletions() throws IOException {
        throw new UnsupportedOperationException();
    }

    /**
     * Guaranteed to throw an exception and leave the directory unmodified.
     * Temporary IndexOutput is not required while working with Remote store.
     *
     * @throws UnsupportedOperationException always
     */
    @Override
    public IndexOutput createTempOutput(String prefix, String suffix, IOContext context) {
        throw new UnsupportedOperationException();
    }

    /**
     * Guaranteed to throw an exception and leave the directory unmodified.
     * Segment upload to the remote store will be permanent and does not require a separate sync API.
     * This may change in the future if segment upload to remote store happens via cache and we need sync API to write
     * the cache contents to the store permanently.
     *
     * @throws UnsupportedOperationException always
     */
    @Override
    public void sync(Collection<String> names) throws IOException {
        throw new UnsupportedOperationException();
    }

    /**
     * Guaranteed to throw an exception and leave the directory unmodified.
     * Once metadata to be stored with each shard is finalized, syncMetaData method will be used to sync the directory
     * metadata to the remote store.
     *
     * @throws UnsupportedOperationException always
     */
    @Override
    public void syncMetaData() {
        throw new UnsupportedOperationException();
    }

    /**
     * Guaranteed to throw an exception and leave the directory unmodified.
     * As this method is used by IndexWriter to publish commits, the implementation of this method is required when
     * IndexWriter is backed by RemoteDirectory.
     *
     * @throws UnsupportedOperationException always
     */
    @Override
    public void rename(String source, String dest) throws IOException {
        throw new UnsupportedOperationException();

    }

    /**
     * Guaranteed to throw an exception and leave the directory unmodified.
     * Once locking segment files in remote store is supported, implementation of this method is required with
     * remote store specific LockFactory.
     *
     * @throws UnsupportedOperationException always
     */
    @Override
    public Lock obtainLock(String name) throws IOException {
        throw new UnsupportedOperationException();
    }

    public void delete() throws IOException {
        blobContainer.delete();
    }

    public Optional<FormatBlobRouter> getFormatBlobRouter() {
        return Optional.empty();
    }

    public boolean copyFrom(
        Directory from,
        String src,
        String remoteFileName,
        IOContext context,
        Runnable postUploadRunner,
        ActionListener<Void> listener,
        boolean lowPriorityUpload,
        CryptoMetadata cryptoMetadata
    ) {
        if (blobContainer instanceof AsyncMultiStreamBlobContainer) {
            try {
                uploadBlob(from, src, remoteFileName, context, postUploadRunner, listener, lowPriorityUpload, cryptoMetadata);
            } catch (Exception e) {
                listener.onFailure(e);
            }
            return true;
        }
        return false;
    }

    protected void uploadBlob(
        Directory from,
        String src,
        String remoteFileName,
        IOContext ioContext,
        Runnable postUploadRunner,
        ActionListener<Void> listener,
        boolean lowPriorityUpload,
        CryptoMetadata cryptoMetadata
    ) throws Exception {
        uploadBlob(from, src, remoteFileName, ioContext, postUploadRunner, listener, lowPriorityUpload, cryptoMetadata, blobContainer);
    }

    protected void uploadBlob(
        Directory from,
        String src,
        String remoteFileName,
        IOContext ioContext,
        Runnable postUploadRunner,
        ActionListener<Void> listener,
        boolean lowPriorityUpload,
        CryptoMetadata cryptoMetadata,
        BlobContainer targetBlobContainer
    ) throws Exception {
        assert ioContext != IOContext.READONCE : "Remote upload will fail with IoContext.READONCE";
        long expectedChecksum = calculateChecksumOfChecksum(from, src);
        long contentLength;
        IndexInput indexInput = wrapWithLifecycleTracking(from.openInput(src, ioContext), src);
        try {
            contentLength = indexInput.length();
            boolean remoteIntegrityEnabled = false;
            if (targetBlobContainer instanceof AsyncMultiStreamBlobContainer asyncContainer) {
                remoteIntegrityEnabled = asyncContainer.remoteIntegrityCheckSupported();
            }
            lowPriorityUpload = lowPriorityUpload || contentLength > ByteSizeUnit.GB.toBytes(15);
            RemoteTransferContainer.OffsetRangeInputStreamSupplier offsetRangeInputStreamSupplier;

            offsetRangeInputStreamSupplier = createOffsetRangeInputStreamSupplier(indexInput, lowPriorityUpload);
            RemoteTransferContainer remoteTransferContainer = new RemoteTransferContainer(
                src,
                remoteFileName,
                contentLength,
                true,
                lowPriorityUpload ? WritePriority.LOW : WritePriority.NORMAL,
                offsetRangeInputStreamSupplier,
                expectedChecksum,
                remoteIntegrityEnabled,
                null,
                cryptoMetadata
            );
            ActionListener<Void> completionListener = ActionListener.wrap(resp -> {
                try {
                    postUploadRunner.run();
                    listener.onResponse(null);
                } catch (Exception e) {
                    logger.error(() -> new ParameterizedMessage("Exception in segment postUpload for file [{}]", src), e);
                    listener.onFailure(e);
                }
            }, ex -> {
                logger.error(() -> new ParameterizedMessage("Failed to upload blob {}", src), ex);
                IOException corruptIndexException = ExceptionsHelper.unwrapCorruption(ex);
                if (corruptIndexException != null) {
                    listener.onFailure(corruptIndexException);
                    return;
                }
                Throwable throwable = ExceptionsHelper.unwrap(ex, CorruptFileException.class);
                if (throwable != null) {
                    CorruptFileException corruptFileException = (CorruptFileException) throwable;
                    listener.onFailure(new CorruptIndexException(corruptFileException.getMessage(), corruptFileException.getFileName()));
                    return;
                }
                listener.onFailure(ex);
            });

            completionListener = ActionListener.runBefore(completionListener, () -> {
                try {
                    remoteTransferContainer.close();
                } catch (Exception e) {
                    logger.warn("Error occurred while closing streams", e);
                }
            });

            completionListener = ActionListener.runAfter(completionListener, () -> {
                try {
                    indexInput.close();
                } catch (IOException e) {
                    logger.warn("Error occurred while closing index input", e);
                }
            });

            WriteContext writeContext = remoteTransferContainer.createWriteContext();
            ((AsyncMultiStreamBlobContainer) targetBlobContainer).asyncBlobUpload(writeContext, completionListener);
        } catch (Exception e) {
            logger.warn("Exception while calling asyncBlobUpload, closing IndexInput to avoid leak");
            indexInput.close();
            throw e;
        }
    }

    /**
     * Builds the per-part {@link RemoteTransferContainer.OffsetRangeInputStreamSupplier} used to feed the multipart
     * upload, applying the appropriate rate limiter for the upload priority.
     *
     * <p>Each part is backed by an independent {@link IndexInput#slice(String, long, long)} of the master input rather
     * than a {@link IndexInput#clone()}. This is intentional and must not be changed back to {@code clone()}:
     * {@code MemorySegmentIndexInput.clone()} shares the master's {@code MemorySegment[]} array by reference, so when
     * any one part's stream closes, {@code Arrays.fill(segments, null)} corrupts the shared array and every subsequent
     * {@code provideStream()} for the other parts fails with {@code AlreadyClosedException}. {@code slice()} allocates
     * an independent array copy (via {@code ArrayUtil.copyOfSubArray} in {@code buildSlice}) for each non-full-range
     * slice, so closing one part only nullifies its own private copy. No extra mmap is created — each slice is just a
     * new Java object pointing into the already-mapped region. See PR #22309.
     *
     * <p>Because the slice already starts at {@code position}, the returned stream reads from offset {@code 0}.
     *
     * @param indexInput        the master {@link IndexInput} for the file being uploaded
     * @param lowPriorityUpload whether to apply the low-priority rate limiter
     * @return a supplier that produces an independent, rate-limited stream for each requested part
     */
    protected RemoteTransferContainer.OffsetRangeInputStreamSupplier createOffsetRangeInputStreamSupplier(
        IndexInput indexInput,
        boolean lowPriorityUpload
    ) {
        UnaryOperator<OffsetRangeInputStream> rateLimiter = lowPriorityUpload ? lowPriorityUploadRateLimiter : uploadRateLimiter;
        return (size, position) -> rateLimiter.apply(
            new OffsetRangeIndexInputStream(indexInput.slice("part@" + position, position, size), size, 0)
        );
    }

    /**
     * Wraps the master {@link IndexInput} used for a multipart upload with lifecycle tracking that surfaces two
     * classes of upload-path lifecycle bug:
     *
     * <ul>
     *   <li><b>Double-close</b> — {@link #close()} being invoked more than once means two code paths are releasing
     *       the same master input. The multipart upload defers the master close to the completion listener (fired
     *       after publication completes); a second close indicates a leak or an errant close elsewhere.</li>
     *   <li><b>Use-after-close</b> — a {@link #clone()} (which the part supplier reaches via {@code slice()}) attempted
     *       after the master has been closed means the master was released before all parts finished, which must not
     *       happen while parts are still being served.</li>
     * </ul>
     *
     * <p>Both conditions are logged (not thrown) so a latent lifecycle bug is visible in logs without changing upload
     * behavior. {@code clone()} delegates to the underlying input's {@code clone()} — <b>not</b> {@code super.clone()},
     * which would inherit {@code Object.clone()} and produce a shallow {@link org.apache.lucene.store.FilterIndexInput}
     * wrapper sharing the same delegate, causing a spurious double-close when that shallow copy is released. See PR
     * #22309.
     *
     * @param rawIndexInput the freshly opened master {@link IndexInput}
     * @param src           the source file name, for log context
     * @return a tracking {@link IndexInput} that delegates to {@code rawIndexInput}
     */
    protected IndexInput wrapWithLifecycleTracking(IndexInput rawIndexInput, String src) {
        final AtomicReference<Boolean> indexInputClosed = new AtomicReference<>(false);
        return new org.apache.lucene.store.FilterIndexInput("tracked:" + src, rawIndexInput) {
            @Override
            public void close() throws IOException {
                if (indexInputClosed.getAndSet(true)) {
                    logger.warn(
                        () -> new ParameterizedMessage(
                            "IndexInput for [{}] closed a second time (double-close) on thread [{}]; "
                                + "possible lifecycle bug in the upload path",
                            src,
                            Thread.currentThread().getName()
                        )
                    );
                } else {
                    logger.debug(() -> new ParameterizedMessage("IndexInput.close() for [{}]", src));
                }
                super.close();
            }

            @Override
            public IndexInput clone() {
                if (indexInputClosed.get()) {
                    logger.warn(
                        () -> new ParameterizedMessage(
                            "IndexInput.slice()/clone() attempted on already-closed IndexInput for [{}] on thread [{}]; "
                                + "the master was closed before all parts completed",
                            src,
                            Thread.currentThread().getName()
                        )
                    );
                }
                // Delegate to the underlying IndexInput's clone() — NOT super.clone(). FilterIndexInput inherits
                // Object.clone(), which yields a shallow wrapper sharing the same 'in' field and double-closes it
                // when released. slice() lands here via FilterIndexInput#slice -> clone of the sliced delegate.
                return in.clone();
            }
        };
    }

    protected long calculateChecksumOfChecksum(Directory directory, String file) throws IOException {
        try (IndexInput indexInput = directory.openInput(file, IOContext.READONCE)) {
            try {
                return checksumOfChecksum(indexInput, SEGMENT_CHECKSUM_BYTES);
            } catch (Exception e) {
                throw new ChecksumCombinationException(
                    "Potentially corrupted file: Checksum combination failed while combining stored checksum "
                        + "and calculated checksum of stored checksum in segment file: "
                        + file
                        + ", directory: "
                        + directory,
                    file,
                    e
                );
            }
        }
    }

    private IndexInput getBlockInput(String name, long position, long length, long fileLength) throws IOException {
        if (position < 0 || length <= 0 || (position + length > fileLength)) {
            throw new IllegalArgumentException("Invalid values of block start and size");
        }
        byte[] bytes;
        try (InputStream inputStream = blobContainer.readBlob(name, position, length)) {
            // TODO - Explore how we can buffer small chunks of data instead of having the whole 8MB block in memory
            bytes = downloadRateLimiterProvider.get(name).apply(inputStream).readAllBytes();
        }
        return new ByteArrayIndexInput(name, bytes);
    }

    private boolean isMergedSegment(String remoteFilename) {
        return pendingDownloadMergedSegments != null && pendingDownloadMergedSegments.containsValue(remoteFilename);
    }

    /**
     * DownloadRateLimiterProvider returns a low-priority rate limited stream if the segment
     * being downloaded is a merged segment as part of the pre-copy (warm) phase of
     * {@link org.opensearch.index.engine.MergedSegmentWarmer}.
     */
    private class DownloadRateLimiterProvider {
        private final UnaryOperator<InputStream> downloadRateLimiter;
        private final UnaryOperator<InputStream> lowPriorityDownloadRateLimiter;

        DownloadRateLimiterProvider(
            UnaryOperator<InputStream> downloadRateLimiter,
            UnaryOperator<InputStream> lowPriorityDownloadRateLimiter
        ) {
            this.downloadRateLimiter = downloadRateLimiter;
            this.lowPriorityDownloadRateLimiter = lowPriorityDownloadRateLimiter;
        }

        public UnaryOperator<InputStream> get(final String filename) {
            if (isMergedSegment(filename)) {
                return lowPriorityDownloadRateLimiter;
            }
            return downloadRateLimiter;
        }
    }
}
