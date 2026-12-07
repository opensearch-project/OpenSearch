/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.gateway.remote;

import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.common.blobstore.AsyncMultiStreamBlobContainer;
import org.opensearch.common.blobstore.BlobContainer;
import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.BlobStore;
import org.opensearch.common.blobstore.DeleteResult;
import org.opensearch.common.blobstore.fs.FsBlobStore;
import org.opensearch.common.blobstore.stream.write.WriteContext;
import org.opensearch.common.blobstore.support.PlainBlobMetadata;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.action.ActionListener;
import org.opensearch.test.OpenSearchTestCase;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.opensearch.gateway.remote.RemoteStateRequestRateLimiter.Operation.DELETE;
import static org.opensearch.gateway.remote.RemoteStateRequestRateLimiter.Operation.GET;
import static org.opensearch.gateway.remote.RemoteStateRequestRateLimiter.Operation.HEAD;
import static org.opensearch.gateway.remote.RemoteStateRequestRateLimiter.Operation.LIST;
import static org.opensearch.gateway.remote.RemoteStateRequestRateLimiter.Operation.PUT;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class RateLimitedRemoteStateBlobStoreTests extends OpenSearchTestCase {
    private BlobContainer wrap(BlobContainer container, RemoteStateRequestRateLimiter limiter) {
        BlobStore store = mock(BlobStore.class);
        when(store.blobContainer(any())).thenReturn(container);
        return new RateLimitedRemoteStateBlobStore(store, limiter, Runnable::run).blobContainer(BlobPath.cleanPath());
    }

    public void testEachOperationUsesItsOwnPermit() throws Exception {
        BlobContainer backend = mock(BlobContainer.class);
        RemoteStateRequestRateLimiter limiter = mock(RemoteStateRequestRateLimiter.class);
        BlobContainer container = wrap(backend, limiter);
        ByteArrayInputStream input = new ByteArrayInputStream(new byte[0]);
        container.writeBlob("a", input, 0, true);
        container.writeBlobAtomic("b", input, 0, false);
        container.writeBlobConditionally("c", input, 0, "previous");
        container.readBlobWithVersion("c");
        container.getBlobMetadata("c");
        container.readBlob("a");
        container.readBlob("a", 0, 1);
        container.blobExists("a");
        container.listBlobs();
        container.listBlobsByPrefix("a");
        container.listBlobsByPrefixInSortedOrder("a", 1, BlobContainer.BlobNameSortOrder.LEXICOGRAPHIC);
        container.delete();
        verify(limiter, times(3)).acquire(PUT);
        verify(limiter, times(3)).acquire(GET);
        verify(limiter, times(2)).acquire(HEAD);
        verify(limiter, times(3)).acquire(LIST);
        verify(limiter).acquire(DELETE);
        verify(backend).delete();
        verify(backend).writeBlobConditionally("c", input, 0, "previous");
        verify(backend).readBlobWithVersion("c");
        verify(backend).getBlobMetadata("c");
        verify(backend, never()).writeBlobAtomic("c", input, 0, true);
        verify(backend).listBlobsByPrefixInSortedOrder("a", 1, BlobContainer.BlobNameSortOrder.LEXICOGRAPHIC);
    }

    public void testFailureBeforeAdmissionDoesNotCallBackend() throws Exception {
        BlobContainer backend = mock(BlobContainer.class);
        RemoteStateRequestRateLimiter limiter = mock(RemoteStateRequestRateLimiter.class);
        doThrow(new IOException("timeout")).when(limiter).acquire(PUT);
        expectThrows(IOException.class, () -> wrap(backend, limiter).writeBlobAtomic("a", new ByteArrayInputStream(new byte[0]), 0, true));
        verifyNoInteractions(backend);
    }

    public void testChildrenShareLimiterAndWrapperDoesNotOwnBackend() throws Exception {
        BlobContainer backend = mock(BlobContainer.class);
        BlobContainer child = mock(BlobContainer.class);
        when(backend.children()).thenReturn(Map.of("child", child));
        BlobStore store = mock(BlobStore.class);
        when(store.blobContainer(any())).thenReturn(backend);
        RemoteStateRequestRateLimiter limiter = mock(RemoteStateRequestRateLimiter.class);
        try (RateLimitedRemoteStateBlobStore view = new RateLimitedRemoteStateBlobStore(store, limiter, Runnable::run)) {
            view.blobContainer(BlobPath.cleanPath()).children().get("child").readBlob("a");
        }
        verify(limiter).acquire(LIST);
        verify(limiter).acquire(GET);
        verify(child).readBlob("a");
        verify(store, never()).close();
        verify(limiter, never()).close();
    }

    public void testPreservesSynchronousAndAsyncCapabilities() throws Exception {
        RemoteStateRequestRateLimiter limiter = mock(RemoteStateRequestRateLimiter.class);
        assertFalse(wrap(mock(BlobContainer.class), limiter) instanceof AsyncMultiStreamBlobContainer);
        AsyncMultiStreamBlobContainer backend = mock(AsyncMultiStreamBlobContainer.class);
        AsyncMultiStreamBlobContainer container = (AsyncMultiStreamBlobContainer) wrap(backend, limiter);
        WriteContext context = mock(WriteContext.class);
        ActionListener<Void> listener = new PlainActionFuture<>();
        container.asyncBlobUpload(context, listener);
        verify(limiter).acquire(PUT);
        verify(backend).asyncBlobUpload(context, listener);
        container.deleteBlobsAsyncIgnoringIfNotExists(List.of("a", "b"), listener);
        verify(backend).deleteBlobsAsyncIgnoringIfNotExists(List.of("a", "b"), listener);
    }

    public void testDeletesPacedPerBlobAndDefaultBatchPreserved() throws Exception {
        BlobContainer backend = mock(BlobContainer.class);
        RemoteStateRequestRateLimiter limiter = mock(RemoteStateRequestRateLimiter.class);
        BlobContainer container = wrap(backend, limiter);
        container.deleteBlobsIgnoringIfNotExists(List.of("a", "b"));
        verify(backend).deleteBlobsIgnoringIfNotExists(List.of("a", "b"));
        when(limiter.isEnabled()).thenReturn(true);
        container.deleteBlobsIgnoringIfNotExists(List.of("a", "b"));
        verify(limiter, times(2)).acquire(org.mockito.ArgumentMatchers.eq(DELETE), anyLong(), any());
        verify(backend).deleteBlobsIgnoringIfNotExists(List.of("a"));
        verify(backend).deleteBlobsIgnoringIfNotExists(List.of("b"));
    }

    public void testPurgeEnumeratesPrefixAndAdmitsEveryObjectAcrossChildren() throws IOException {
        BlobContainer root = mock(BlobContainer.class);
        BlobContainer child = mock(BlobContainer.class);
        RemoteStateRequestRateLimiter limiter = mock(RemoteStateRequestRateLimiter.class);
        when(limiter.isEnabled()).thenReturn(true);
        doCallRealMethod().when(root).deleteWithAdmission(any(), any());
        doCallRealMethod().when(child).deleteWithAdmission(any(), any());
        when(root.listBlobs()).thenReturn(Map.of("manifest", new PlainBlobMetadata("manifest", 6)));
        when(root.children()).thenReturn(Map.of("index", child));
        when(child.listBlobs()).thenReturn(Map.of("a", new PlainBlobMetadata("a", 2), "b", new PlainBlobMetadata("b", 3)));
        DeleteResult result = wrap(root, limiter).delete();
        assertEquals(3, result.blobsDeleted());
        assertEquals(11, result.bytesDeleted());
        verify(limiter, times(4)).acquire(LIST);
        verify(limiter, times(3)).acquire(DELETE);
        verify(root).deleteBlobsIgnoringIfNotExists(List.of("manifest"));
        verify(child).deleteBlobsIgnoringIfNotExists(List.of("a"));
        verify(child).deleteBlobsIgnoringIfNotExists(List.of("b"));
        verify(root, never()).delete();
        verify(child, never()).delete();
    }

    public void testPurgeRetriesFromRemainingObjectsAndPreservesSiblingDirectory() throws IOException {
        Path repo = createTempDir();
        Path index = Files.createDirectories(repo.resolve("stale/index"));
        Files.write(index.resolve("a"), new byte[2]);
        Files.write(index.resolve("b"), new byte[3]);
        Path segment = Files.write(repo.resolve("segment"), new byte[1]);
        RemoteStateRequestRateLimiter limiter = mock(RemoteStateRequestRateLimiter.class);
        when(limiter.isEnabled()).thenReturn(true);
        doNothing().doThrow(new IOException("permit unavailable")).doNothing().when(limiter).acquire(DELETE);
        try (BlobStore store = new FsBlobStore(1024, repo, false)) {
            BlobContainer stale = new RateLimitedRemoteStateBlobStore(store, limiter, Runnable::run).blobContainer(
                BlobPath.cleanPath().add("stale")
            );
            Path stalePath = repo.resolve("stale");
            // The randomized filesystem may create additional files alongside the test blobs.
            long originalCount = countRegularFiles(stalePath);
            assertTrue(originalCount >= 2);
            expectThrows(IOException.class, stale::delete);
            long remainingCount = countRegularFiles(stalePath);
            assertEquals(originalCount - 1, remainingCount);
            assertEquals(remainingCount, stale.delete().blobsDeleted());
            assertFalse(Files.exists(repo.resolve("stale")));
            assertTrue(Files.exists(segment));
        }
    }

    private static long countRegularFiles(Path path) throws IOException {
        try (Stream<Path> entries = Files.walk(path)) {
            return entries.filter(Files::isRegularFile).count();
        }
    }

    public void testAsyncDeletionDeadlineIncludesExecutorQueue() throws Exception {
        AtomicLong clock = new AtomicLong();
        ClusterSettings settings = new ClusterSettings(
            Settings.builder()
                .put(RemoteStateRequestRateLimiter.ENABLED.getKey(), true)
                .put(RemoteStateRequestRateLimiter.DELETE_RATE.getKey(), 1000)
                .build(),
            ClusterSettings.BUILT_IN_CLUSTER_SETTINGS
        );
        try (RemoteStateRequestRateLimiter limiter = new RemoteStateRequestRateLimiter(settings, clock::get)) {
            AsyncMultiStreamBlobContainer backend = mock(AsyncMultiStreamBlobContainer.class);
            BlobStore store = mock(BlobStore.class);
            when(store.blobContainer(any())).thenReturn(backend);
            AtomicReference<Runnable> task = new AtomicReference<>();
            BlobContainer container = new RateLimitedRemoteStateBlobStore(store, limiter, task::set).blobContainer(BlobPath.cleanPath());
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            ((AsyncMultiStreamBlobContainer) container).deleteBlobsAsyncIgnoringIfNotExists(List.of("a"), future);
            assertFalse(future.isDone());
            clock.set(limiter.newDeadline());
            task.get().run();
            expectThrows(Exception.class, future::actionGet);
            verifyNoInteractions(backend);
        }
    }

    public void testLargeDeleteBatchDoesNotShareOnePermitWaitDeadline() throws Exception {
        AtomicLong clock = new AtomicLong();
        ClusterSettings settings = new ClusterSettings(
            Settings.builder()
                .put(RemoteStateRequestRateLimiter.DELETE_RATE.getKey(), 1000)
                .put(RemoteStateRequestRateLimiter.MAX_WAIT.getKey(), "10ms")
                .build(),
            ClusterSettings.BUILT_IN_CLUSTER_SETTINGS
        );
        try (RemoteStateRequestRateLimiter limiter = new RemoteStateRequestRateLimiter(settings, clock::get)) {
            BlobContainer backend = mock(BlobContainer.class);
            doAnswer(invocation -> {
                clock.addAndGet(java.util.concurrent.TimeUnit.SECONDS.toNanos(2));
                return null;
            }).when(backend).deleteBlobsIgnoringIfNotExists(any());
            BlobContainer container = wrap(backend, limiter);
            List<String> names = List.of("a", "b", "c");
            container.deleteBlobsIgnoringIfNotExists(names);
            settings.applySettings(Settings.builder().put(RemoteStateRequestRateLimiter.ENABLED.getKey(), true).build());
            container.deleteBlobsIgnoringIfNotExists(names);
            verify(backend).deleteBlobsIgnoringIfNotExists(List.of("a"));
            verify(backend).deleteBlobsIgnoringIfNotExists(List.of("b"));
            verify(backend).deleteBlobsIgnoringIfNotExists(List.of("c"));
            settings.applySettings(Settings.EMPTY);
            container.deleteBlobsIgnoringIfNotExists(names);
            verify(backend, times(2)).deleteBlobsIgnoringIfNotExists(names);
        }
    }

    public void testCancelledCleanupDoesNotDispatchQueuedDeletes() throws Exception {
        ClusterSettings settings = new ClusterSettings(
            Settings.builder()
                .put(RemoteStateRequestRateLimiter.ENABLED.getKey(), true)
                .put(RemoteStateRequestRateLimiter.DELETE_RATE.getKey(), 1000)
                .build(),
            ClusterSettings.BUILT_IN_CLUSTER_SETTINGS
        );
        try (RemoteStateRequestRateLimiter limiter = new RemoteStateRequestRateLimiter(settings)) {
            AsyncMultiStreamBlobContainer backend = mock(AsyncMultiStreamBlobContainer.class);
            BlobStore store = mock(BlobStore.class);
            when(store.blobContainer(any())).thenReturn(backend);
            AtomicReference<Runnable> task = new AtomicReference<>();
            BlobContainer container = new RateLimitedRemoteStateBlobStore(store, limiter, task::set).blobContainer(BlobPath.cleanPath());
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            ((AsyncMultiStreamBlobContainer) container).deleteBlobsAsyncIgnoringIfNotExists(List.of("a", "b"), future);
            future.cancel(false);
            task.get().run();
            verifyNoInteractions(backend);
        }
    }

    public void testCancellationThroughWrappedListenerStopsAfterFirstDelete() throws Exception {
        ClusterSettings settings = new ClusterSettings(
            Settings.builder().put(RemoteStateRequestRateLimiter.ENABLED.getKey(), true).build(),
            ClusterSettings.BUILT_IN_CLUSTER_SETTINGS
        );
        try (RemoteStateRequestRateLimiter limiter = new RemoteStateRequestRateLimiter(settings)) {
            AsyncMultiStreamBlobContainer backend = mock(AsyncMultiStreamBlobContainer.class);
            BlobStore store = mock(BlobStore.class);
            when(store.blobContainer(any())).thenReturn(backend);
            var container = (AsyncMultiStreamBlobContainer) new RateLimitedRemoteStateBlobStore(store, limiter, Runnable::run)
                .blobContainer(BlobPath.cleanPath());
            PlainActionFuture<Void> owner = new PlainActionFuture<>();
            PlainActionFuture<Void> result = new PlainActionFuture<>();
            doAnswer(invocation -> {
                owner.cancel(false);
                return null;
            }).when(backend).deleteBlobsIgnoringIfNotExists(List.of("first"));
            RateLimitedRemoteStateBlobStore.deleteBlobsAsync(
                container,
                List.of("first", "second"),
                owner::isCancelled,
                ActionListener.wrap(result::onResponse, result::onFailure)
            );
            assertThat(
                expectThrows(java.util.concurrent.ExecutionException.class, result::get).getCause().getMessage(),
                org.hamcrest.Matchers.containsString("cancelled")
            );
            verify(backend).deleteBlobsIgnoringIfNotExists(List.of("first"));
            verify(backend, never()).deleteBlobsIgnoringIfNotExists(List.of("second"));
        }
    }

    public void testLongAsyncDeleteCompletesAllAdmittedObjects() throws Exception {
        ClusterSettings settings = new ClusterSettings(
            Settings.builder()
                .put(RemoteStateRequestRateLimiter.ENABLED.getKey(), true)
                .put(RemoteStateRequestRateLimiter.DELETE_RATE.getKey(), 1000)
                .build(),
            ClusterSettings.BUILT_IN_CLUSTER_SETTINGS
        );
        ExecutorService worker = Executors.newSingleThreadExecutor();
        try (RemoteStateRequestRateLimiter limiter = new RemoteStateRequestRateLimiter(settings)) {
            AsyncMultiStreamBlobContainer backend = mock(AsyncMultiStreamBlobContainer.class);
            BlobStore store = mock(BlobStore.class);
            when(store.blobContainer(any())).thenReturn(backend);
            AsyncMultiStreamBlobContainer container = (AsyncMultiStreamBlobContainer) new RateLimitedRemoteStateBlobStore(
                store,
                limiter,
                worker
            ).blobContainer(BlobPath.cleanPath());
            // A paced batch may span many admission intervals.
            List<String> names = IntStream.range(0, 1200).mapToObj(Integer::toString).collect(Collectors.toList());
            PlainActionFuture<Void> completed = new PlainActionFuture<>();
            container.deleteBlobsAsyncIgnoringIfNotExists(names, completed);
            completed.actionGet(TimeValue.timeValueSeconds(30));
            verify(backend, times(names.size())).deleteBlobsIgnoringIfNotExists(any());
        } finally {
            terminate(worker);
        }
    }

    public void testAsyncRejectionNotifiesListener() {
        BlobStore store = mock(BlobStore.class);
        when(store.blobContainer(any())).thenReturn(mock(AsyncMultiStreamBlobContainer.class));
        RemoteStateRequestRateLimiter limiter = mock(RemoteStateRequestRateLimiter.class);
        when(limiter.isEnabled()).thenReturn(true);
        BlobContainer container = new RateLimitedRemoteStateBlobStore(store, limiter, task -> { throw new RejectedExecutionException(); })
            .blobContainer(BlobPath.cleanPath());
        PlainActionFuture<Void> listener = new PlainActionFuture<>();
        ((AsyncMultiStreamBlobContainer) container).deleteBlobsAsyncIgnoringIfNotExists(List.of("a"), listener);
        assertTrue(listener.isDone());
        expectThrows(Exception.class, listener::actionGet);
    }

    public void testStateAndRoutingShareQuotaButOrdinaryRepositoryDoesNot() throws Exception {
        ClusterSettings settings = new ClusterSettings(
            Settings.builder()
                .put(RemoteStateRequestRateLimiter.ENABLED.getKey(), true)
                .put(RemoteStateRequestRateLimiter.PUT_RATE.getKey(), 1000)
                .build(),
            ClusterSettings.BUILT_IN_CLUSTER_SETTINGS
        );
        try (RemoteStateRequestRateLimiter limiter = new RemoteStateRequestRateLimiter(settings, () -> 0L)) {
            BlobContainer stateBackend = mock(BlobContainer.class);
            BlobContainer routingBackend = mock(BlobContainer.class);
            BlobContainer state = wrap(stateBackend, limiter);
            BlobContainer routing = wrap(routingBackend, limiter);
            ByteArrayInputStream input = new ByteArrayInputStream(new byte[0]);
            state.writeBlobAtomic("state", input, 0, true);
            PlainActionFuture<Void> completed = new PlainActionFuture<>();
            Thread waiter = new Thread(() -> {
                try {
                    routing.writeBlobAtomic("routing", input, 0, true);
                    completed.onResponse(null);
                } catch (IOException e) {
                    completed.onFailure(e);
                }
            });
            waiter.start();
            try {
                assertBusy(() -> assertEquals(Thread.State.TIMED_WAITING, waiter.getState()));
                verifyNoInteractions(routingBackend);
                routingBackend.writeBlobAtomic("ordinary-data", input, 0, true);
                verify(routingBackend).writeBlobAtomic("ordinary-data", input, 0, true);
                settings.applySettings(Settings.builder().put(RemoteStateRequestRateLimiter.ENABLED.getKey(), false).build());
                completed.actionGet(TimeValue.timeValueSeconds(5));
            } finally {
                waiter.interrupt();
                waiter.join();
            }
            verify(routingBackend).writeBlobAtomic("routing", input, 0, true);
        }
    }
}
