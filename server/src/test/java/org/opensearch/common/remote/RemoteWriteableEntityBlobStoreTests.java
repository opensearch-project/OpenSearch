/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.common.remote;

import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.stream.write.WritePriority;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.action.ActionListener;
import org.opensearch.index.translog.transfer.BlobStoreTransferService;
import org.opensearch.repositories.blobstore.BlobStoreRepository;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.containsString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class RemoteWriteableEntityBlobStoreTests extends OpenSearchTestCase {

    private ThreadPool threadPool;

    @Override
    public void tearDown() throws Exception {
        terminate(threadPool);
        super.tearDown();
    }

    public void testWriteAsyncOffloadsBlockingTransferFromCaller() throws Exception {
        threadPool = new TestThreadPool(
            getTestName(),
            Settings.builder().put("thread_pool.remote_state_write.size", 1).put("thread_pool.remote_state_write.queue_size", 1).build()
        );
        final BlobStoreTransferService transferService = mock(BlobStoreTransferService.class);
        final CountDownLatch transferStarted = new CountDownLatch(1);
        final CountDownLatch releaseTransfer = new CountDownLatch(1);
        final CountDownLatch callerReturned = new CountDownLatch(1);
        final CountDownLatch completed = new CountDownLatch(1);
        final AtomicReference<String> transferThread = new AtomicReference<>();
        doAnswer(invocation -> {
            transferThread.set(Thread.currentThread().getName());
            transferStarted.countDown();
            assertTrue(releaseTransfer.await(10, TimeUnit.SECONDS));
            invocation.<ActionListener<Void>>getArgument(4).onResponse(null);
            return null;
        }).when(transferService)
            .uploadBlob(
                any(InputStream.class),
                any(Iterable.class),
                anyString(),
                any(WritePriority.class),
                org.mockito.ArgumentMatchers.<ActionListener<Void>>any()
            );

        final RemoteWriteableEntityBlobStore<String, TestRemoteEntity> store = newStore(transferService);
        final Thread caller = new Thread(() -> {
            store.writeAsync(new TestRemoteEntity("one"), ActionListener.wrap(ignored -> completed.countDown(), e -> fail(e.getMessage())));
            callerReturned.countDown();
        }, "remote-state-write-caller");
        caller.start();

        assertTrue(callerReturned.await(5, TimeUnit.SECONDS));
        assertTrue(transferStarted.await(5, TimeUnit.SECONDS));
        assertThat(transferThread.get(), containsString(ThreadPool.Names.REMOTE_STATE_WRITE));
        assertEquals(1L, completed.getCount());

        releaseTransfer.countDown();
        assertTrue(completed.await(5, TimeUnit.SECONDS));
        caller.join(TimeUnit.SECONDS.toMillis(5));
        assertFalse(caller.isAlive());
    }

    public void testWriteAsyncRejectsWhenDedicatedQueueIsFull() throws Exception {
        threadPool = new TestThreadPool(
            getTestName(),
            Settings.builder().put("thread_pool.remote_state_write.size", 1).put("thread_pool.remote_state_write.queue_size", 1).build()
        );
        final BlobStoreTransferService transferService = mock(BlobStoreTransferService.class);
        final CountDownLatch firstTransferStarted = new CountDownLatch(1);
        final CountDownLatch releaseFirstTransfer = new CountDownLatch(1);
        final CountDownLatch successfulWrites = new CountDownLatch(2);
        final CountDownLatch rejectedWrite = new CountDownLatch(1);
        final AtomicInteger transfers = new AtomicInteger();
        final AtomicInteger rejectionCallbacks = new AtomicInteger();
        doAnswer(invocation -> {
            if (transfers.incrementAndGet() == 1) {
                firstTransferStarted.countDown();
                assertTrue(releaseFirstTransfer.await(10, TimeUnit.SECONDS));
            }
            invocation.<ActionListener<Void>>getArgument(4).onResponse(null);
            return null;
        }).when(transferService)
            .uploadBlob(
                any(InputStream.class),
                any(Iterable.class),
                anyString(),
                any(WritePriority.class),
                org.mockito.ArgumentMatchers.<ActionListener<Void>>any()
            );

        final RemoteWriteableEntityBlobStore<String, TestRemoteEntity> store = newStore(transferService);
        store.writeAsync(
            new TestRemoteEntity("one"),
            ActionListener.wrap(ignored -> successfulWrites.countDown(), e -> fail(e.getMessage()))
        );
        assertTrue(firstTransferStarted.await(5, TimeUnit.SECONDS));
        store.writeAsync(
            new TestRemoteEntity("two"),
            ActionListener.wrap(ignored -> successfulWrites.countDown(), e -> fail(e.getMessage()))
        );
        store.writeAsync(new TestRemoteEntity("three"), ActionListener.wrap(ignored -> fail("third write should have been rejected"), e -> {
            rejectionCallbacks.incrementAndGet();
            rejectedWrite.countDown();
        }));

        assertTrue(rejectedWrite.await(5, TimeUnit.SECONDS));
        assertEquals(1, rejectionCallbacks.get());
        releaseFirstTransfer.countDown();
        assertTrue(successfulWrites.await(5, TimeUnit.SECONDS));
        assertEquals(2, transfers.get());
    }

    private RemoteWriteableEntityBlobStore<String, TestRemoteEntity> newStore(BlobStoreTransferService transferService) {
        final BlobStoreRepository repository = mock(BlobStoreRepository.class);
        when(repository.basePath()).thenReturn(BlobPath.cleanPath().add("base"));
        return new RemoteWriteableEntityBlobStore<>(
            transferService,
            repository,
            "test-cluster",
            threadPool,
            ThreadPool.Names.REMOTE_STATE_READ,
            "cluster-state"
        );
    }

    private static final class TestRemoteEntity extends RemoteWriteableBlobEntity<String> {
        private final String value;

        private TestRemoteEntity(String value) {
            super("cluster-uuid", null);
            this.value = value;
        }

        @Override
        public BlobPathParameters getBlobPathParameters() {
            return new BlobPathParameters(List.of("component"), "test");
        }

        @Override
        public String getType() {
            return "test";
        }

        @Override
        public String generateBlobFileName() {
            blobFileName = value;
            return blobFileName;
        }

        @Override
        public InputStream serialize() {
            generateBlobFileName();
            return new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public String deserialize(InputStream inputStream) throws IOException {
            return new String(inputStream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
