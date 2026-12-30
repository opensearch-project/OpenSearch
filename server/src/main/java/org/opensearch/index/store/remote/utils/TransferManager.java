/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.store.remote.utils;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.common.util.CancellableThreads;
import org.opensearch.common.util.io.IOUtils;
import org.opensearch.index.store.remote.file.AbstractBlockIndexInput;
import org.opensearch.index.store.remote.filecache.CachedIndexInput;
import org.opensearch.index.store.remote.filecache.FileCache;
import org.opensearch.index.store.remote.filecache.FileCachedIndexInput;
import org.opensearch.secure_sm.AccessController;
import org.opensearch.threadpool.ThreadPool;

import java.io.BufferedOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * This acts as entry point to fetch {@link BlobFetchRequest} and return actual {@link IndexInput}. Utilizes the BlobContainer interface to
 * read snapshot files located within a repository. This basically adapts BlobContainer snapshots files into IndexInput
 *
 * @opensearch.internal
 */
public class TransferManager {
    private static final Logger logger = LogManager.getLogger(TransferManager.class);

    /**
     * Functional interface to get an InputStream for a file at a certain offset and size
     */
    @FunctionalInterface
    public interface StreamReader {
        InputStream read(String name, long position, long length) throws IOException;
    }

    private final StreamReader streamReader;
    private final FileCache fileCache;
    private final ThreadPool threadPool;

    public TransferManager(final StreamReader streamReader, final FileCache fileCache, ThreadPool threadPool) {
        this.streamReader = streamReader;
        this.fileCache = fileCache;
        this.threadPool = threadPool;
    }

    /**
     * Given a blobFetchRequestList, return it's corresponding IndexInput.
     *
     * Note: Scripted queries/aggs may trigger a blob fetch within a new security context.
     * As such the following operations require elevated permissions.
     *
     * cacheEntry.getIndexInput() downloads new blobs from the remote store to local fileCache.
     * fileCache.compute() as inserting into the local fileCache may trigger an eviction.
     *
     * @param blobFetchRequest to fetch
     * @return future of IndexInput augmented with internal caching maintenance tasks
     */
    @SuppressWarnings("removal")
    public IndexInput fetchBlob(BlobFetchRequest blobFetchRequest) throws IOException {
        final Path key = blobFetchRequest.getFilePath();
        logger.trace("fetchBlob called for {}", key.toString());

        try {
            return AccessController.doPrivilegedChecked(() -> {
                CachedIndexInput cacheEntry = fileCache.compute(key, (path, cachedIndexInput) -> {
                    if (cachedIndexInput == null || cachedIndexInput.isClosed()) {
                        logger.trace("Transfer Manager - IndexInput closed or not in cache");
                        // Doesn't exist or is closed, either way create a new one
                        return new DelayedCreationCachedIndexInput(fileCache, streamReader, blobFetchRequest, null);
                    } else {
                        logger.trace("Transfer Manager - Already in cache");
                        // already in the cache and ready to be used (open)
                        return cachedIndexInput;
                    }
                });

                // Cache entry was either retrieved from the cache or newly added, either
                // way the reference count has been incremented by one. We can only
                // decrement this reference _after_ creating the clone to be returned.
                try {
                    return cacheEntry.getIndexInput().clone();
                } finally {
                    fileCache.decRef(key);
                }
            });
        } catch (Exception e) {
            if (e instanceof IOException) {
                throw (IOException) e;
            } else if (e instanceof RuntimeException) {
                throw (RuntimeException) e;
            } else {
                throw new IOException(e);
            }
        }
    }

    @ExperimentalApi
    public CompletableFuture<IndexInput> fetchBlobAsync(BlobFetchRequest blobFetchRequest) throws IOException {
        return fetchBlobAsync(blobFetchRequest, null);
    }

    /**
     * As {@link #fetchBlobAsync(BlobFetchRequest)}, with the download running under {@code cancellableThreads} when it
     * is not null: {@link CancellableThreads#cancel(String)} interrupts the part being written and the loop stops before
     * the next part, the future fails with {@link CancellableThreads.ExecutionCancelledException}, and the cache entry
     * and partial file are removed as for any other failure. A download that another caller is already running for the
     * same key is joined as is; only the caller that starts the download attaches its cancellation.
     *
     * @param blobFetchRequest   to fetch
     * @param cancellableThreads the cancellation handle for a download this call starts, or null for none
     * @return future of IndexInput augmented with internal caching maintenance tasks
     */
    @ExperimentalApi
    public CompletableFuture<IndexInput> fetchBlobAsync(BlobFetchRequest blobFetchRequest, CancellableThreads cancellableThreads)
        throws IOException {
        final Path key = blobFetchRequest.getFilePath();
        logger.trace("Asynchronous fetchBlob called for {}", key.toString());
        try {
            CachedIndexInput cacheEntry = fileCache.compute(key, (path, cachedIndexInput) -> {
                if (cachedIndexInput == null || cachedIndexInput.isClosed()) {
                    logger.trace("Transfer Manager - IndexInput closed or not in cache");
                    // Doesn't exist or is closed, either way create a new one
                    return new DelayedCreationCachedIndexInput(fileCache, streamReader, blobFetchRequest, cancellableThreads);
                } else {
                    logger.trace("Transfer Manager - Required blob Already in cache: {}", blobFetchRequest.toString());
                    // already in the cache and ready to be used (open)
                    return cachedIndexInput;
                }
            });
            // Cache entry was either retrieved from the cache or newly added, either
            // way the reference count has been incremented by one. We can only
            // decrement this reference _after_ creating the clone to be returned.
            // Making sure remote recovery thread-pool take care of background download
            try {
                return cacheEntry.asyncLoadIndexInput(threadPool.executor(ThreadPool.Names.REMOTE_RECOVERY));
            } catch (Exception exception) {
                fileCache.decRef(key);
                throw exception;
            }
        } catch (Exception cause) {
            logger.error("Exception while asynchronous fetching blob key:{}, Exception {}", key, cause.getMessage());
            throw (RuntimeException) cause;
        }
    }

    private static FileCachedIndexInput createIndexInput(
        FileCache fileCache,
        StreamReader streamReader,
        BlobFetchRequest request,
        CancellableThreads cancellableThreads,
        CachedIndexInput owner
    ) {
        try {
            // This local file cache is ref counted and may not strictly enforce configured capacity.
            // If we find available capacity is exceeded, deny further BlobFetchRequests.
            if (fileCache.capacity() < fileCache.usage()) {
                fileCache.prune();
                throw new IOException(
                    "Local file cache capacity ("
                        + fileCache.capacity()
                        + ") exceeded ("
                        + fileCache.usage()
                        + ") - BlobFetchRequest failed: "
                        + request.getFilePath()
                );
            }
            if (Files.exists(request.getFilePath()) == false) {
                logger.trace("Fetching from Remote in createIndexInput of Transfer Manager");
                if (request.isAtomicWrite()) {
                    downloadAtomically(fileCache, streamReader, request, cancellableThreads, owner);
                } else {
                    download(fileCache, streamReader, request, request.getFilePath(), cancellableThreads);
                }
            }
            final IndexInput luceneIndexInput = request.getDirectory().openInput(request.getFileName(), IOContext.DEFAULT);
            return new FileCachedIndexInput(fileCache, request.getFilePath(), luceneIndexInput);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Downloads to a temp path of its own, fsyncs it, renames it to the final path and fsyncs the directory, so a
     * file at the final path is complete even after a crash or a power loss mid-download. The rename happens only
     * while {@code owner}, the cache entry that runs this download, is the one the cache holds for the file. On any
     * failure the temp file is deleted; the final path is never touched. A temp file a crash leaves behind is deleted
     * when the file cache is restored at node start.
     */
    private static void downloadAtomically(
        FileCache fileCache,
        StreamReader streamReader,
        BlobFetchRequest request,
        CancellableThreads cancellableThreads,
        CachedIndexInput owner
    ) throws IOException {
        final Path temp = request.newTempFilePath();
        try {
            download(fileCache, streamReader, request, temp, cancellableThreads);
            IOUtils.fsync(temp, false);
            if (renameIfOwner(fileCache, temp, request.getFilePath(), owner) == false) {
                throw new IOException("download of [" + request.getFilePath() + "] was superseded: its cache entry was removed");
            }
            IOUtils.fsync(request.getFilePath().getParent(), true);
        } catch (IOException | RuntimeException e) {
            try {
                Files.deleteIfExists(temp);
            } catch (IOException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    /**
     * Renames {@code temp} to {@code key} if the cache holds {@code owner} for {@code key}, and says whether it did.
     * The check and the rename run inside {@link FileCache#compute}, which excludes a removal of the key, so the file
     * is never published for an entry that is gone: a download whose entry was removed is stale, and another download
     * may own the file by now.
     */
    private static boolean renameIfOwner(FileCache fileCache, Path temp, Path key, CachedIndexInput owner) throws IOException {
        final AtomicBoolean renamed = new AtomicBoolean();
        final CachedIndexInput current;
        try {
            current = fileCache.compute(key, (path, existing) -> {
                if (existing == owner) {
                    try {
                        Files.move(temp, key, StandardCopyOption.ATOMIC_MOVE);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                    renamed.set(true);
                }
                return existing;
            });
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
        if (current != null) {
            fileCache.decRef(key); // compute took a reference on the entry it found
        }
        return renamed.get();
    }

    private static void download(
        FileCache fileCache,
        StreamReader streamReader,
        BlobFetchRequest request,
        Path target,
        CancellableThreads cancellableThreads
    ) throws IOException {
        if (cancellableThreads == null) {
            downloadParts(fileCache, streamReader, request, target, null);
        } else {
            cancellableThreads.executeIO(() -> downloadParts(fileCache, streamReader, request, target, cancellableThreads));
        }
    }

    /**
     * Writes the request's parts to {@code target} in order, each copied from the block the file cache already holds
     * for its range when the request allows that, else read from the remote store. With a cancellation handle, stops
     * before the next part once the handle is cancelled; the interrupt the cancel sends fails the write in progress on
     * its own.
     */
    private static void downloadParts(
        FileCache fileCache,
        StreamReader streamReader,
        BlobFetchRequest request,
        Path target,
        CancellableThreads cancellableThreads
    ) throws IOException {
        try (
            FileChannel fileChannel = FileChannel.open(
                target,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE
            );
            OutputStream localFileOutputStream = new BufferedOutputStream(Channels.newOutputStream(fileChannel))
        ) {
            for (BlobFetchRequest.BlobPart blobPart : request.blobParts()) {
                if (cancellableThreads != null) {
                    cancellableThreads.checkForCancel();
                }
                if (request.getLocalBlockSize() > 0
                    && copyFromLocalBlock(fileCache, request, blobPart, localFileOutputStream, fileChannel)) {
                    continue;
                }
                try (
                    InputStream snapshotFileInputStream = streamReader.read(
                        blobPart.getBlobName(),
                        blobPart.getPosition(),
                        blobPart.getLength()
                    )
                ) {
                    snapshotFileInputStream.transferTo(localFileOutputStream);
                }
                request.onPartWritten(blobPart.getLength(), false);
            }
        }
    }

    /**
     * Copies the part from the block the file cache holds for the same range, if there is one. The block file is
     * transferred from its channel to the target's, with no copy of it on the heap, under a reference on its entry, so
     * the entry cannot be evicted meanwhile, and only when its length is the part's. A part that is not exactly one
     * block, a missing block, a block still downloading, or a block that cannot be read leaves the part to the remote
     * read; what a failed transfer wrote of it is cut off the target again.
     *
     * @return true if the part was written from the local block
     */
    private static boolean copyFromLocalBlock(
        FileCache fileCache,
        BlobFetchRequest request,
        BlobFetchRequest.BlobPart part,
        OutputStream out,
        FileChannel outChannel
    ) throws IOException {
        final long blockSize = request.getLocalBlockSize();
        if (part.getPosition() % blockSize != 0 || part.getLength() > blockSize) {
            return false;
        }
        final int blockId = Math.toIntExact(part.getPosition() / blockSize);
        final Path blockPath = request.getFilePath()
            .resolveSibling(AbstractBlockIndexInput.getBlockFileName(request.getFileName(), blockId));
        final CachedIndexInput entry = fileCache.get(blockPath);
        if (entry == null) {
            return false;
        }
        try {
            if (entry.isClosed() || entry.length() != part.getLength()) {
                return false;
            }
            if (entry instanceof DelayedCreationCachedIndexInput delayed && delayed.result.isDone() == false) {
                return false; // still downloading: its file is not complete yet
            }
            // The stream buffers: what earlier parts left in it reaches the file before the channel is written to.
            out.flush();
            final long start = outChannel.position();
            final long length = part.getLength();
            try (FileChannel block = FileChannel.open(blockPath, StandardOpenOption.READ)) {
                if (block.size() != length) {
                    return false;
                }
                long copied = 0;
                while (copied < length) {
                    final long transferred = block.transferTo(copied, length - copied, outChannel);
                    if (transferred <= 0) {
                        throw new EOFException("local block ended after " + copied + " of " + length + " bytes");
                    }
                    copied += transferred;
                }
            } catch (IOException e) {
                if (outChannel.isOpen() == false) {
                    throw e; // the target was closed under the transfer, as an interrupt does: the download has failed
                }
                logger.debug("local block {} could not be read; its part is read from the remote store", blockPath, e);
                outChannel.truncate(start); // also moves the position back to the start of the part
                return false;
            }
            request.onPartWritten(length, true);
            return true;
        } finally {
            fileCache.decRef(blockPath);
        }
    }

    /**
     * Whether {@code entry} is a download of this class that has not finished: its file is not in place yet.
     *
     * @param entry a file cache entry, or null
     * @return true if the entry is a download still in flight
     */
    public static boolean isDownloading(CachedIndexInput entry) {
        return entry instanceof DelayedCreationCachedIndexInput delayed && delayed.result.isDone() == false;
    }

    /**
     * Implementation of CachedIndexInput the defers creation of the underlying
     * IndexInput until the first invocation of {@link #getIndexInput()}. This
     * class is thread safe, and concurrent calls to {@link #getIndexInput()} will
     * result in blocking until the initial thread completes the creation of the
     * IndexInput.
     */
    private static class DelayedCreationCachedIndexInput implements CachedIndexInput {
        private final FileCache fileCache;
        private final StreamReader streamReader;
        private final BlobFetchRequest request;
        // Cancels the download this entry runs; null when the caller did not ask for cancellation.
        private final CancellableThreads cancellableThreads;
        private final CompletableFuture<IndexInput> result = new CompletableFuture<>();
        private final AtomicBoolean isStarted = new AtomicBoolean(false);
        private final AtomicBoolean isClosed = new AtomicBoolean(false);

        private DelayedCreationCachedIndexInput(
            FileCache fileCache,
            StreamReader streamReader,
            BlobFetchRequest request,
            CancellableThreads cancellableThreads
        ) {
            this.fileCache = fileCache;
            this.streamReader = streamReader;
            this.request = request;
            this.cancellableThreads = cancellableThreads;
        }

        @Override
        public IndexInput getIndexInput() throws IOException {
            if (isClosed.get()) {
                throw new AlreadyClosedException("Already closed");
            }
            if (isStarted.getAndSet(true) == false) {
                // We're the first one here, need to download the block
                try {
                    result.complete(createIndexInput(fileCache, streamReader, request, cancellableThreads, this));
                } catch (Exception e) {
                    result.completeExceptionally(e);
                    removeOwnEntry();
                }
            }
            try {
                return result.join();
            } catch (CompletionException e) {
                if (e.getCause() instanceof UncheckedIOException) {
                    throw ((UncheckedIOException) e.getCause()).getCause();
                } else if (e.getCause() instanceof RuntimeException) {
                    throw (RuntimeException) e.getCause();
                }
                throw e;
            }
        }

        @ExperimentalApi
        public CompletableFuture<IndexInput> asyncLoadIndexInput(Executor executor) {
            if (isClosed.get()) {
                fileCache.decRef(request.getFilePath());
                return CompletableFuture.failedFuture(new AlreadyClosedException("Already closed"));
            }
            if (isStarted.getAndSet(true) == false) {
                // Create new future and set it as the result
                CompletableFuture.supplyAsync(() -> {
                    try {
                        return createIndexInput(fileCache, streamReader, request, cancellableThreads, this);
                    } catch (Exception e) {
                        removeOwnEntry();
                        throw (e instanceof RuntimeException) ? (RuntimeException) e : new CompletionException(e);
                    }
                }, executor).handle((indexInput, throwable) -> {
                    if (throwable != null) {
                        // On failure, the entry was already removed from the cache in the
                        // catch block above, so we must not decRef here.
                        Throwable cause = (throwable instanceof CompletionException && throwable.getCause() != null)
                            ? throwable.getCause()
                            : throwable;
                        result.completeExceptionally(cause);
                    } else {
                        fileCache.decRef(request.getFilePath());
                        result.complete(indexInput);
                    }
                    return null;
                });
            } else {
                // Decreasing the extra ref count introduced by compute
                fileCache.decRef(request.getFilePath());
            }
            return result;
        }

        /**
         * Removes this entry after its download failed. An atomic-write download removes the key only while the cache
         * holds this entry for it: the key may belong to a later download by now, whose entry and file a removal would
         * take away.
         */
        private void removeOwnEntry() {
            final Path key = request.getFilePath();
            if (request.isAtomicWrite() == false) {
                fileCache.remove(key);
                return;
            }
            final CachedIndexInput other = fileCache.compute(key, (path, existing) -> existing == this ? null : existing);
            if (other != null) {
                fileCache.decRef(key); // compute took a reference on the entry it kept
            }
        }

        @Override
        public long length() {
            return request.getBlobLength();
        }

        @Override
        public boolean isClosed() {
            return isClosed.get();
        }

        @Override
        public void close() throws Exception {
            if (isClosed.getAndSet(true) == false) {
                result.whenComplete((indexInput, error) -> {
                    if (indexInput != null) {
                        try {
                            indexInput.close();
                        } catch (IOException e) {
                            logger.warn("Error closing IndexInput", e);
                        }
                    }
                });
            }
        }
    }
}
