/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.transport;

import org.opensearch.common.settings.Settings;
import org.opensearch.http.netty4.Netty4HttpServerTransport;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.transport.netty4.Netty4Transport;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import io.netty.util.concurrent.EventExecutor;

import static org.hamcrest.Matchers.hasSize;

public class NettyEventLoopStatsTests extends OpenSearchTestCase {

    public void testPerWorkerPendingTasks() throws Exception {
        Settings settings = Settings.builder().put(Netty4Transport.WORKER_COUNT.getKey(), 2).build();
        SharedGroupFactory factory = new SharedGroupFactory(settings);
        SharedGroupFactory.SharedGroup group = factory.getTransportGroup();
        CountDownLatch started = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        try {
            List<EventExecutor> executors = executors(group);
            assertThat(executors, hasSize(2));
            for (EventExecutor executor : executors) {
                executor.execute(() -> {
                    started.countDown();
                    awaitUninterruptibly(release);
                });
            }
            assertTrue(started.await(10, TimeUnit.SECONDS));
            executors.get(0).execute(() -> {});
            for (int i = 0; i < 4; i++) {
                executors.get(1).execute(() -> {});
            }

            int[] pendingTasks = NettyEventLoopStats.collect(group.getLowLevelGroup());

            // the busiest worker comes first
            assertArrayEquals(new int[] { 4, 1 }, pendingTasks);
        } finally {
            release.countDown();
            group.shutdown();
        }
    }

    public void testOnlyTheBusiestWorkersAreReported() throws Exception {
        int workers = NettyEventLoopStats.MAX_REPORTED_WORKERS + 1;
        SharedGroupFactory factory = new SharedGroupFactory(Settings.builder().put(Netty4Transport.WORKER_COUNT.getKey(), workers).build());
        SharedGroupFactory.SharedGroup group = factory.getTransportGroup();
        CountDownLatch started = new CountDownLatch(workers);
        CountDownLatch release = new CountDownLatch(1);
        try {
            List<EventExecutor> executors = executors(group);
            assertThat(executors, hasSize(workers));
            for (EventExecutor executor : executors) {
                executor.execute(() -> {
                    started.countDown();
                    awaitUninterruptibly(release);
                });
            }
            assertTrue(started.await(10, TimeUnit.SECONDS));
            // worker i has i + 1 queued tasks, so the least busy worker (1 task) is dropped
            for (int i = 0; i < workers; i++) {
                for (int task = 0; task <= i; task++) {
                    executors.get(i).execute(() -> {});
                }
            }

            assertArrayEquals(new int[] { 4, 3, 2 }, NettyEventLoopStats.collect(group.getLowLevelGroup()));
        } finally {
            release.countDown();
            group.shutdown();
        }
    }

    public void testIdleWorkersAreNotReported() {
        SharedGroupFactory factory = new SharedGroupFactory(Settings.builder().put(Netty4Transport.WORKER_COUNT.getKey(), 3).build());
        SharedGroupFactory.SharedGroup group = factory.getTransportGroup();
        try {
            assertThat(executors(group), hasSize(3));
            assertArrayEquals(new int[0], NettyEventLoopStats.collect(group.getLowLevelGroup()));
        } finally {
            group.shutdown();
        }
    }

    public void testSharedHttpAndTransportReportTheSameQueue() throws Exception {
        Settings settings = Settings.builder().put(Netty4Transport.WORKER_COUNT.getKey(), 1).build();
        SharedGroupFactory factory = new SharedGroupFactory(settings);
        SharedGroupFactory.SharedGroup transportGroup = factory.getTransportGroup();
        SharedGroupFactory.SharedGroup httpGroup = factory.getHttpGroup();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try {
            assertTrue(factory.isHttpGroupShared());
            assertSame(transportGroup.getLowLevelGroup(), httpGroup.getLowLevelGroup());
            EventExecutor executor = transportGroup.getLowLevelGroup().iterator().next();
            executor.execute(() -> {
                started.countDown();
                awaitUninterruptibly(release);
            });
            assertTrue(started.await(10, TimeUnit.SECONDS));
            executor.execute(() -> {});
            executor.execute(() -> {});

            int[] transportPendingTasks = NettyEventLoopStats.collect(transportGroup.getLowLevelGroup());
            int[] httpPendingTasks = NettyEventLoopStats.collect(httpGroup.getLowLevelGroup());

            assertArrayEquals(new int[] { 2 }, transportPendingTasks);
            assertArrayEquals(transportPendingTasks, httpPendingTasks);
        } finally {
            release.countDown();
            httpGroup.shutdown();
            transportGroup.shutdown();
        }
    }

    public void testDedicatedHttpGroupDoesNotSeeTransportQueue() throws Exception {
        Settings settings = Settings.builder()
            .put(Netty4Transport.WORKER_COUNT.getKey(), 1)
            .put(Netty4HttpServerTransport.SETTING_HTTP_WORKER_COUNT.getKey(), 1)
            .build();
        SharedGroupFactory factory = new SharedGroupFactory(settings);
        SharedGroupFactory.SharedGroup transportGroup = factory.getTransportGroup();
        SharedGroupFactory.SharedGroup httpGroup = factory.getHttpGroup();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try {
            assertFalse(factory.isHttpGroupShared());
            assertNotSame(transportGroup.getLowLevelGroup(), httpGroup.getLowLevelGroup());
            EventExecutor executor = transportGroup.getLowLevelGroup().iterator().next();
            executor.execute(() -> {
                started.countDown();
                awaitUninterruptibly(release);
            });
            assertTrue(started.await(10, TimeUnit.SECONDS));
            executor.execute(() -> {});
            executor.execute(() -> {});

            int[] transportPendingTasks = NettyEventLoopStats.collect(transportGroup.getLowLevelGroup());
            int[] httpPendingTasks = NettyEventLoopStats.collect(httpGroup.getLowLevelGroup());

            assertArrayEquals(new int[] { 2 }, transportPendingTasks);
            assertArrayEquals(new int[0], httpPendingTasks);
        } finally {
            release.countDown();
            httpGroup.shutdown();
            transportGroup.shutdown();
        }
    }

    public void testShuttingDownGroupReturnsNull() throws Exception {
        SharedGroupFactory factory = new SharedGroupFactory(Settings.builder().put(Netty4Transport.WORKER_COUNT.getKey(), 1).build());
        SharedGroupFactory.SharedGroup group = factory.getTransportGroup();
        try {
            assertNull(NettyEventLoopStats.collect(null));
        } finally {
            group.shutdown();
        }
        assertNull(NettyEventLoopStats.collect(group.getLowLevelGroup()));
    }

    private static List<EventExecutor> executors(SharedGroupFactory.SharedGroup group) {
        List<EventExecutor> executors = new ArrayList<>();
        group.getLowLevelGroup().iterator().forEachRemaining(executors::add);
        return executors;
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
