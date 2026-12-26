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

package org.opensearch.transport.netty4;

import org.apache.lucene.util.BytesRef;
import org.opensearch.common.bytes.AbstractBytesReferenceTestCase;
import org.opensearch.common.io.stream.ReleasableBytesStreamOutput;
import org.opensearch.common.util.BigArrays;
import org.opensearch.common.util.PageCacheRecycler;
import org.opensearch.common.util.concurrent.OpenSearchExecutors;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.indices.breaker.NoneCircuitBreakerService;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.util.concurrent.EventExecutor;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class Netty4UtilsTests extends OpenSearchTestCase {

    private static final int PAGE_SIZE = PageCacheRecycler.BYTE_PAGE_SIZE;
    private final BigArrays bigarrays = new BigArrays(null, new NoneCircuitBreakerService(), CircuitBreaker.REQUEST);

    public void testToChannelBufferWithEmptyRef() throws IOException {
        ByteBuf buffer = Netty4Utils.toByteBuf(getRandomizedBytesReference(0));
        assertSame(Unpooled.EMPTY_BUFFER, buffer);
    }

    public void testToChannelBufferWithSlice() throws IOException {
        BytesReference ref = getRandomizedBytesReference(randomIntBetween(1, 3 * PAGE_SIZE));
        int sliceOffset = randomIntBetween(0, ref.length());
        int sliceLength = randomIntBetween(ref.length() - sliceOffset, ref.length() - sliceOffset);
        BytesReference slice = ref.slice(sliceOffset, sliceLength);
        ByteBuf buffer = Netty4Utils.toByteBuf(slice);
        BytesReference bytesReference = Netty4Utils.toBytesReference(buffer);
        assertArrayEquals(BytesReference.toBytes(slice), BytesReference.toBytes(bytesReference));
    }

    public void testToChannelBufferWithSliceAfter() throws IOException {
        BytesReference ref = getRandomizedBytesReference(randomIntBetween(1, 3 * PAGE_SIZE));
        int sliceOffset = randomIntBetween(0, ref.length());
        int sliceLength = randomIntBetween(ref.length() - sliceOffset, ref.length() - sliceOffset);
        ByteBuf buffer = Netty4Utils.toByteBuf(ref);
        BytesReference bytesReference = Netty4Utils.toBytesReference(buffer);
        assertArrayEquals(
            BytesReference.toBytes(ref.slice(sliceOffset, sliceLength)),
            BytesReference.toBytes(bytesReference.slice(sliceOffset, sliceLength))
        );
    }

    public void testToChannelBuffer() throws IOException {
        BytesReference ref = getRandomizedBytesReference(randomIntBetween(1, 3 * PAGE_SIZE));
        ByteBuf buffer = Netty4Utils.toByteBuf(ref);
        BytesReference bytesReference = Netty4Utils.toBytesReference(buffer);
        if (AbstractBytesReferenceTestCase.getNumPages(ref) > 1) { // we gather the buffers into a channel buffer
            assertTrue(buffer instanceof CompositeByteBuf);
        }
        assertArrayEquals(BytesReference.toBytes(ref), BytesReference.toBytes(bytesReference));
    }

    public void testCollectPendingTasksReportsBusiestWorkerFirst() throws Exception {
        withBlockedWorkers(2, (group, executors) -> {
            queueTasks(executors.get(0), 1);
            queueTasks(executors.get(1), 4);

            assertArrayEquals(new int[] { 4, 1 }, Netty4Utils.collectPendingTasks(group));
        });
    }

    public void testCollectPendingTasksReportsOnlyTheThreeBusiestWorkers() throws Exception {
        withBlockedWorkers(4, (group, executors) -> {
            // worker i has i + 1 queued tasks, so the least busy worker (1 task) is dropped
            for (int i = 0; i < executors.size(); i++) {
                queueTasks(executors.get(i), i + 1);
            }

            assertArrayEquals(new int[] { 4, 3, 2 }, Netty4Utils.collectPendingTasks(group));
        });
    }

    public void testCollectPendingTasksOmitsIdleWorkers() throws Exception {
        withBlockedWorkers(3, (group, executors) -> {
            queueTasks(executors.get(1), 2);

            assertArrayEquals(new int[] { 2 }, Netty4Utils.collectPendingTasks(group));
        });
    }

    public void testCollectPendingTasksDoesNotCountTheRunningTask() throws Exception {
        // every worker is busy running a task, but nothing is waiting behind it
        withBlockedWorkers(2, (group, executors) -> assertArrayEquals(new int[0], Netty4Utils.collectPendingTasks(group)));
    }

    public void testCollectPendingTasksOnIdleGroup() {
        EventLoopGroup group = newEventLoopGroup(3);
        try {
            assertArrayEquals(new int[0], Netty4Utils.collectPendingTasks(group));
        } finally {
            shutdown(group);
        }
    }

    public void testCollectPendingTasksReturnsNullWithoutGroup() {
        assertNull(Netty4Utils.collectPendingTasks(null));
    }

    public void testCollectPendingTasksReturnsNullForShutDownGroup() {
        EventLoopGroup group = newEventLoopGroup(1);
        shutdown(group);

        assertNull(Netty4Utils.collectPendingTasks(group));
    }

    public void testCollectPendingTasksReturnsNullWhenIterationFails() {
        // the group can shut down between the isShuttingDown() check and the iteration
        EventLoopGroup group = mock(EventLoopGroup.class);
        when(group.isShuttingDown()).thenReturn(false);
        when(group.iterator()).thenThrow(new IllegalStateException("group is shut down"));

        assertNull(Netty4Utils.collectPendingTasks(group));
    }

    @FunctionalInterface
    private interface BlockedWorkersTest {
        void run(EventLoopGroup group, List<EventExecutor> executors) throws Exception;
    }

    /**
     * Runs the test against a group in which every worker is busy running a task until the test finishes, so the tasks the test queues
     * stay pending.
     */
    private static void withBlockedWorkers(int workers, BlockedWorkersTest test) throws Exception {
        EventLoopGroup group = newEventLoopGroup(workers);
        CountDownLatch started = new CountDownLatch(workers);
        CountDownLatch release = new CountDownLatch(1);
        try {
            List<EventExecutor> executors = new ArrayList<>();
            group.iterator().forEachRemaining(executors::add);
            assertEquals(workers, executors.size());
            for (EventExecutor executor : executors) {
                executor.execute(() -> {
                    started.countDown();
                    awaitUninterruptibly(release);
                });
            }
            assertTrue(started.await(10, TimeUnit.SECONDS));

            test.run(group, executors);
        } finally {
            release.countDown();
            shutdown(group);
        }
    }

    private static void queueTasks(EventExecutor executor, int tasks) {
        for (int i = 0; i < tasks; i++) {
            executor.execute(() -> {});
        }
    }

    private static EventLoopGroup newEventLoopGroup(int workers) {
        return new MultiThreadIoEventLoopGroup(
            workers,
            OpenSearchExecutors.daemonThreadFactory("netty4_utils_test"),
            NioIoHandler.newFactory()
        );
    }

    private static void shutdown(EventLoopGroup group) {
        group.shutdownGracefully(0, 5, TimeUnit.SECONDS).awaitUninterruptibly();
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private BytesReference getRandomizedBytesReference(int length) throws IOException {
        // we know bytes stream output always creates a paged bytes reference, we use it to create randomized content
        ReleasableBytesStreamOutput out = new ReleasableBytesStreamOutput(length, bigarrays);
        for (int i = 0; i < length; i++) {
            out.writeByte((byte) random().nextInt(1 << 8));
        }
        assertEquals(out.size(), length);
        BytesReference ref = out.bytes();
        assertEquals(ref.length(), length);
        if (randomBoolean()) {
            return new BytesArray(ref.toBytesRef());
        } else if (randomBoolean()) {
            BytesRef bytesRef = ref.toBytesRef();
            return Netty4Utils.toBytesReference(Unpooled.wrappedBuffer(bytesRef.bytes, bytesRef.offset, bytesRef.length));
        } else {
            return ref;
        }
    }

}
