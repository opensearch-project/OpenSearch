/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.gateway.remote;

import org.opensearch.cluster.metadata.CryptoMetadata;
import org.opensearch.cluster.metadata.RepositoryMetadata;
import org.opensearch.common.CheckedRunnable;
import org.opensearch.common.Nullable;
import org.opensearch.common.blobstore.AsyncMultiStreamBlobContainer;
import org.opensearch.common.blobstore.BlobContainer;
import org.opensearch.common.blobstore.BlobMetadata;
import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.BlobStore;
import org.opensearch.common.blobstore.DeleteResult;
import org.opensearch.common.blobstore.InputStreamWithMetadata;
import org.opensearch.common.blobstore.VersionedBlob;
import org.opensearch.common.blobstore.stream.read.ReadContext;
import org.opensearch.common.blobstore.stream.write.WriteContext;
import org.opensearch.common.blobstore.support.FilterBlobContainer;
import org.opensearch.core.action.ActionListener;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.function.BooleanSupplier;

import static org.opensearch.gateway.remote.RemoteStateRequestRateLimiter.Operation.DELETE;
import static org.opensearch.gateway.remote.RemoteStateRequestRateLimiter.Operation.GET;
import static org.opensearch.gateway.remote.RemoteStateRequestRateLimiter.Operation.HEAD;
import static org.opensearch.gateway.remote.RemoteStateRequestRateLimiter.Operation.LIST;
import static org.opensearch.gateway.remote.RemoteStateRequestRateLimiter.Operation.PUT;

/** Non-owning view used only by RCS. Ordinary repository users retain the original, unthrottled blob store. */
public final class RateLimitedRemoteStateBlobStore implements BlobStore {
    private final BlobStore delegate;
    private final RemoteStateRequestRateLimiter limiter;
    private final Executor executor;

    public RateLimitedRemoteStateBlobStore(BlobStore delegate, RemoteStateRequestRateLimiter limiter, Executor executor) {
        this.delegate = delegate;
        this.limiter = limiter;
        this.executor = executor;
    }

    @Override
    public BlobContainer blobContainer(BlobPath path) {
        return wrap(delegate.blobContainer(path));
    }

    private Container wrap(BlobContainer container) {
        return container instanceof AsyncMultiStreamBlobContainer async ? new AsyncContainer(async) : new Container(container);
    }

    /** Submits an RCS cleanup batch with a cancellation signal independent of the completion listener. */
    public static void deleteBlobsAsync(
        AsyncMultiStreamBlobContainer container,
        List<String> names,
        BooleanSupplier cancelled,
        ActionListener<Void> listener
    ) {
        if (cancelled.getAsBoolean()) {
            listener.onFailure(new IOException("RCS delete was cancelled"));
        } else if (container instanceof AsyncContainer paced) {
            paced.deleteAsync(names, cancelled, listener);
        } else {
            container.deleteBlobsAsyncIgnoringIfNotExists(names, listener);
        }
    }

    @Override
    public Map<String, Long> stats() {
        return delegate.stats();
    }

    @Override
    public Map<Metric, Map<String, Long>> extendedStats() {
        return delegate.extendedStats();
    }

    @Override
    public boolean isBlobMetadataEnabled() {
        return delegate.isBlobMetadataEnabled();
    }

    @Override
    public void reload(RepositoryMetadata metadata) {
        delegate.reload(metadata);
    }

    @Override
    public void close() {
        // RepositoriesService owns both the repository and the shared limiter.
    }

    private class Container extends FilterBlobContainer {
        protected final BlobContainer container;

        Container(BlobContainer container) {
            super(container);
            this.container = container;
        }

        @Override
        protected BlobContainer wrapChild(BlobContainer child) {
            return wrap(child);
        }

        @Override
        public boolean blobExists(String name) throws IOException {
            limiter.acquire(HEAD);
            return container.blobExists(name);
        }

        @Override
        public InputStream readBlob(String name) throws IOException {
            limiter.acquire(GET);
            return container.readBlob(name);
        }

        @Override
        public InputStream readBlob(String name, long position, long length) throws IOException {
            limiter.acquire(GET);
            return container.readBlob(name, position, length);
        }

        @Override
        public void writeBlob(String name, InputStream stream, long size, boolean failIfExists) throws IOException {
            limiter.acquire(PUT);
            container.writeBlob(name, stream, size, failIfExists);
        }

        @Override
        public void writeBlobAtomic(String name, InputStream stream, long size, boolean failIfExists) throws IOException {
            limiter.acquire(PUT);
            container.writeBlobAtomic(name, stream, size, failIfExists);
        }

        @Override
        public BlobMetadata getBlobMetadata(String blobName) throws IOException {
            limiter.acquire(HEAD);
            return container.getBlobMetadata(blobName);
        }

        @Override
        public InputStreamWithMetadata readBlobWithMetadata(String blobName) throws IOException {
            limiter.acquire(GET);
            return container.readBlobWithMetadata(blobName);
        }

        @Override
        public void writeBlobWithMetadata(
            String blobName,
            InputStream inputStream,
            long blobSize,
            boolean failIfAlreadyExists,
            @Nullable Map<String, String> metadata
        ) throws IOException {
            limiter.acquire(PUT);
            container.writeBlobWithMetadata(blobName, inputStream, blobSize, failIfAlreadyExists, metadata);
        }

        @Override
        public void writeBlobWithMetadata(
            String blobName,
            InputStream inputStream,
            long blobSize,
            boolean failIfAlreadyExists,
            @Nullable Map<String, String> metadata,
            @Nullable CryptoMetadata cryptoMetadata
        ) throws IOException {
            limiter.acquire(PUT);
            container.writeBlobWithMetadata(blobName, inputStream, blobSize, failIfAlreadyExists, metadata, cryptoMetadata);
        }

        @Override
        public void writeBlobAtomicWithMetadata(
            String blobName,
            InputStream inputStream,
            @Nullable Map<String, String> metadata,
            long blobSize,
            boolean failIfAlreadyExists
        ) throws IOException {
            limiter.acquire(PUT);
            container.writeBlobAtomicWithMetadata(blobName, inputStream, metadata, blobSize, failIfAlreadyExists);
        }

        @Override
        public boolean isConditionalWriteSupported() {
            return container.isConditionalWriteSupported();
        }

        @Override
        public VersionedBlob readBlobWithVersion(String blobName) throws IOException {
            limiter.acquire(GET);
            return container.readBlobWithVersion(blobName);
        }

        @Override
        public String writeBlobConditionally(String blobName, InputStream inputStream, long blobSize, @Nullable String expectedVersionToken)
            throws IOException {
            limiter.acquire(PUT);
            return container.writeBlobConditionally(blobName, inputStream, blobSize, expectedVersionToken);
        }

        @Override
        public Map<String, BlobMetadata> listBlobs() throws IOException {
            limiter.acquire(LIST);
            return container.listBlobs();
        }

        @Override
        public Map<String, BlobMetadata> listBlobsByPrefix(String prefix) throws IOException {
            limiter.acquire(LIST);
            return container.listBlobsByPrefix(prefix);
        }

        @Override
        public Map<String, BlobContainer> children() throws IOException {
            limiter.acquire(LIST);
            return super.children();
        }

        @Override
        public List<BlobMetadata> listBlobsByPrefixInSortedOrder(String prefix, int limit, BlobNameSortOrder order) throws IOException {
            limiter.acquire(LIST);
            // Preserve repository-side ordering/limits instead of falling back to an unbounded list.
            return container.listBlobsByPrefixInSortedOrder(prefix, limit, order);
        }

        @Override
        public void listBlobsByPrefixInSortedOrder(
            String prefix,
            int limit,
            BlobNameSortOrder order,
            ActionListener<List<BlobMetadata>> listener
        ) {
            if (limiter.isEnabled() == false) {
                container.listBlobsByPrefixInSortedOrder(prefix, limit, order, listener);
                return;
            }
            final long deadline = limiter.newDeadline();
            execute(listener, () -> {
                limiter.acquire(LIST, deadline);
                container.listBlobsByPrefixInSortedOrder(prefix, limit, order, listener);
            });
        }

        @Override
        public void deleteBlobsIgnoringIfNotExists(List<String> names) throws IOException {
            deleteNames(names, limiter.newDeadline(), () -> false);
        }

        private void deleteNames(List<String> names, long deadline, BooleanSupplier cancelled) throws IOException {
            if (cancelled.getAsBoolean()) {
                throw new IOException("RCS delete was cancelled");
            }
            if (limiter.isEnabled() == false) {
                container.deleteBlobsIgnoringIfNotExists(names);
                return;
            }
            // Backends can implement a batch as N DELETE requests. Pace individual blobs while limiting is enabled.
            for (String name : names) {
                limiter.acquire(DELETE, deadline, cancelled);
                container.deleteBlobsIgnoringIfNotExists(List.of(name));
                deadline = limiter.newDeadline();
            }
        }

        @Override
        public DeleteResult delete() throws IOException {
            if (limiter.isEnabled()) {
                return deleteWithAdmission(() -> {}, () -> {});
            }
            limiter.acquire(DELETE);
            return container.delete();
        }

        @Override
        public DeleteResult deleteWithAdmission(CheckedRunnable<IOException> beforeList, CheckedRunnable<IOException> beforeDelete)
            throws IOException {
            return container.deleteWithAdmission(() -> {
                beforeList.run();
                limiter.acquire(LIST);
            }, () -> {
                beforeDelete.run();
                limiter.acquire(DELETE);
            });
        }

        protected void deleteAsync(List<String> names, BooleanSupplier cancelled, ActionListener<Void> listener) {
            if (limiter.isEnabled() == false) {
                ((AsyncMultiStreamBlobContainer) container).deleteBlobsAsyncIgnoringIfNotExists(names, listener);
                return;
            }
            final List<String> copy = List.copyOf(names);
            final long deadline = limiter.newDeadline();
            execute(listener, () -> {
                deleteNames(copy, deadline, cancelled);
                listener.onResponse(null);
            });
        }

        protected void uploadAsync(WriteContext context, ActionListener<Void> listener) throws IOException {
            limiter.acquire(PUT);
            ((AsyncMultiStreamBlobContainer) container).asyncBlobUpload(context, listener);
        }
    }

    private class AsyncContainer extends Container implements AsyncMultiStreamBlobContainer {
        private final AsyncMultiStreamBlobContainer async;

        AsyncContainer(AsyncMultiStreamBlobContainer async) {
            super(async);
            this.async = async;
        }

        @Override
        public void asyncBlobUpload(WriteContext context, ActionListener<Void> listener) throws IOException {
            uploadAsync(context, listener);
        }

        @Override
        public void readBlobAsync(String name, ActionListener<ReadContext> listener) {
            if (limiter.isEnabled() == false) {
                async.readBlobAsync(name, listener);
                return;
            }
            final long deadline = limiter.newDeadline();
            execute(listener, () -> {
                limiter.acquire(GET, deadline);
                async.readBlobAsync(name, listener);
            });
        }

        @Override
        public boolean remoteIntegrityCheckSupported() {
            return async.remoteIntegrityCheckSupported();
        }

        @Override
        public void deleteAsync(ActionListener<DeleteResult> listener) {
            if (limiter.isEnabled() == false) {
                async.deleteAsync(listener);
                return;
            }
            execute(listener, () -> listener.onResponse(delete()));
        }

        @Override
        public void deleteBlobsAsyncIgnoringIfNotExists(List<String> names, ActionListener<Void> listener) {
            deleteBlobsAsync(this, names, () -> listener instanceof Future<?> future && future.isCancelled(), listener);
        }
    }

    @FunctionalInterface
    private interface IOAction {
        void run() throws IOException;
    }

    private void execute(ActionListener<?> listener, IOAction action) {
        try {
            executor.execute(() -> {
                try {
                    action.run();
                } catch (Exception e) {
                    listener.onFailure(e);
                }
            });
        } catch (Exception e) {
            listener.onFailure(e);
        }
    }
}
