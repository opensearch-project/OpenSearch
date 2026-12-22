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
import org.opensearch.transport.netty4.Netty4Utils;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import io.netty.util.concurrent.EventExecutor;

/**
 * Tests that need {@link SharedGroupFactory} to build HTTP and transport groups. The rest of the
 * {@link Netty4Utils#collectPendingTasks} behavior is tested in {@code Netty4UtilsTests} in libs/netty4.
 */
public class Netty4UtilsPendingTasksTests extends OpenSearchTestCase {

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

            int[] transportPendingTasks = Netty4Utils.collectPendingTasks(transportGroup.getLowLevelGroup());
            int[] httpPendingTasks = Netty4Utils.collectPendingTasks(httpGroup.getLowLevelGroup());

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

            int[] transportPendingTasks = Netty4Utils.collectPendingTasks(transportGroup.getLowLevelGroup());
            int[] httpPendingTasks = Netty4Utils.collectPendingTasks(httpGroup.getLowLevelGroup());

            assertArrayEquals(new int[] { 2 }, transportPendingTasks);
            assertArrayEquals(new int[0], httpPendingTasks);
        } finally {
            release.countDown();
            httpGroup.shutdown();
            transportGroup.shutdown();
        }
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
