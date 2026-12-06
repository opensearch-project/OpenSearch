/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.gateway.remote;

import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.opensearch.gateway.remote.RemoteStateRequestRateLimiter.Operation.DELETE;
import static org.opensearch.gateway.remote.RemoteStateRequestRateLimiter.Operation.GET;
import static org.opensearch.gateway.remote.RemoteStateRequestRateLimiter.Operation.HEAD;
import static org.opensearch.gateway.remote.RemoteStateRequestRateLimiter.Operation.LIST;
import static org.opensearch.gateway.remote.RemoteStateRequestRateLimiter.Operation.PUT;

public class RemoteStateRequestRateLimiterTests extends OpenSearchTestCase {
    private ClusterSettings settings(Settings settings) {
        return new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
    }

    public void testSettingsDefaultsAndValidation() {
        ClusterSettings settings = settings(Settings.EMPTY);
        assertFalse(settings.get(RemoteStateRequestRateLimiter.ENABLED));
        try (RemoteStateRequestRateLimiter limiter = new RemoteStateRequestRateLimiter(settings)) {
            assertFalse(limiter.isEnabled());
            for (String invalid : List.of("0", "1", "1000", "on", "off")) {
                Settings invalidSwitch = Settings.builder().put(RemoteStateRequestRateLimiter.ENABLED.getKey(), invalid).build();
                expectThrows(IllegalArgumentException.class, () -> settings.validate(invalidSwitch, true));
                expectThrows(IllegalArgumentException.class, () -> settings.applySettings(invalidSwitch));
            }
            for (var setting : List.of(
                RemoteStateRequestRateLimiter.PUT_RATE,
                RemoteStateRequestRateLimiter.GET_RATE,
                RemoteStateRequestRateLimiter.LIST_RATE,
                RemoteStateRequestRateLimiter.DELETE_RATE,
                RemoteStateRequestRateLimiter.HEAD_RATE
            )) {
                assertEquals(1000, (int) settings.get(setting));
                for (int invalid : new int[] { -1, 0, 1, 999 }) {
                    Settings invalidRate = Settings.builder().put(setting.getKey(), invalid).build();
                    expectThrows(IllegalArgumentException.class, () -> settings.validate(invalidRate, true));
                    expectThrows(IllegalArgumentException.class, () -> settings.applySettings(invalidRate));
                }
                for (int valid : new int[] { 1000, 1001 }) {
                    Settings validRate = Settings.builder().put(setting.getKey(), valid).build();
                    settings.validate(validRate, true);
                    settings.applySettings(validRate);
                    assertEquals(valid, (int) settings.get(setting));
                }
            }
            expectThrows(
                IllegalArgumentException.class,
                () -> settings.applySettings(Settings.builder().put(RemoteStateRequestRateLimiter.MAX_WAIT.getKey(), "0ms").build())
            );
        }
    }

    public void testOneSwitchAndIndependentOperationRates() throws IOException {
        Settings enabled = Settings.builder().put(RemoteStateRequestRateLimiter.ENABLED.getKey(), true).build();
        Settings rates = Settings.builder()
            .put(RemoteStateRequestRateLimiter.PUT_RATE.getKey(), 1000)
            .put(RemoteStateRequestRateLimiter.GET_RATE.getKey(), 2000)
            .put(RemoteStateRequestRateLimiter.LIST_RATE.getKey(), 3000)
            .put(RemoteStateRequestRateLimiter.DELETE_RATE.getKey(), 4000)
            .put(RemoteStateRequestRateLimiter.HEAD_RATE.getKey(), 5000)
            .build();
        ClusterSettings settings = settings(Settings.EMPTY);
        AtomicLong clock = new AtomicLong();
        try (RemoteStateRequestRateLimiter limiter = new RemoteStateRequestRateLimiter(settings, clock::getAndIncrement)) {
            settings.applySettings(enabled);
            for (var operation : RemoteStateRequestRateLimiter.Operation.values()) {
                assertPacedAt(limiter, operation, clock, 1000);
            }
            settings.applySettings(rates);
            assertFalse(limiter.isEnabled());
            for (var operation : RemoteStateRequestRateLimiter.Operation.values()) {
                limiter.acquire(operation, 0L);
            }
            settings.applySettings(Settings.builder().put(rates).put(enabled).build());
            assertTrue(limiter.isEnabled());
            for (var entry : Map.of(PUT, 1000, GET, 2000, LIST, 3000, DELETE, 4000, HEAD, 5000).entrySet()) {
                assertPacedAt(limiter, entry.getKey(), clock, entry.getValue());
            }
            settings.applySettings(
                Settings.builder().put(rates).put(enabled).put(RemoteStateRequestRateLimiter.GET_RATE.getKey(), 8000).build()
            );
            assertPacedAt(limiter, GET, clock, 8000);
            assertPacedAt(limiter, PUT, clock, 1000);
        }
    }

    private void assertPacedAt(
        RemoteStateRequestRateLimiter limiter,
        RemoteStateRequestRateLimiter.Operation operation,
        AtomicLong clock,
        int rate
    ) throws IOException {
        long start = clock.addAndGet(TimeUnit.SECONDS.toNanos(1));
        limiter.acquire(operation, start + 1);
        long next = start + (TimeUnit.SECONDS.toNanos(1) + rate - 1) / rate;
        // The clock ticks one nanosecond per read. The deadline expires on the first retry.
        clock.set(next - 1);
        expectThrows(IOException.class, () -> limiter.acquire(operation, next));
        clock.set(next);
        limiter.acquire(operation, next + 1);
    }

    public void testPacingDoesNotAccumulateIdleBurst() {
        RemoteStateRequestRateLimiter.Gate gate = new RemoteStateRequestRateLimiter.Gate(1000);
        assertEquals(0, gate.delayOrAcquire(0));
        assertEquals(1_000_000, gate.delayOrAcquire(0));
        assertEquals(1, gate.delayOrAcquire(999_999));
        assertEquals(0, gate.delayOrAcquire(1_000_000));
        assertEquals(0, gate.delayOrAcquire(TimeUnit.HOURS.toNanos(1)));
        assertEquals(1_000_000, gate.delayOrAcquire(TimeUnit.HOURS.toNanos(1)));
        gate.setRate(2000);
        assertEquals(500_000, gate.delayOrAcquire(TimeUnit.HOURS.toNanos(1)));
        gate.reset();
        assertEquals(0, gate.delayOrAcquire(TimeUnit.HOURS.toNanos(1)));
    }

    public void testConcurrentAdmissionSharesOneBudget() throws Exception {
        RemoteStateRequestRateLimiter.Gate gate = new RemoteStateRequestRateLimiter.Gate(1000);
        AtomicInteger admitted = new AtomicInteger();
        CountDownLatch start = new CountDownLatch(1);
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            Thread t = new Thread(() -> {
                try {
                    start.await();
                    if (gate.delayOrAcquire(0) == 0) admitted.incrementAndGet();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            threads.add(t);
            t.start();
        }
        start.countDown();
        for (Thread t : threads)
            t.join();
        assertEquals(1, admitted.get());
    }

    public void testOperationsIndependentAndDisableWakesWaiter() throws Exception {
        ClusterSettings settings = settings(Settings.builder().put(RemoteStateRequestRateLimiter.ENABLED.getKey(), true).build());
        try (RemoteStateRequestRateLimiter limiter = new RemoteStateRequestRateLimiter(settings, () -> 0L)) {
            limiter.acquire(PUT);
            limiter.acquire(GET);
            AtomicReference<Exception> failure = new AtomicReference<>();
            AtomicBoolean completed = new AtomicBoolean();
            Thread waiter = new Thread(() -> {
                try {
                    limiter.acquire(PUT);
                    completed.set(true);
                } catch (Exception e) {
                    failure.set(e);
                }
            });
            waiter.start();
            try {
                assertBusy(() -> assertEquals(Thread.State.TIMED_WAITING, waiter.getState()));
                assertFalse(completed.get());
                settings.applySettings(Settings.builder().put(RemoteStateRequestRateLimiter.ENABLED.getKey(), false).build());
                waiter.join(5000);
                assertFalse(waiter.isAlive());
                assertNull(failure.get());
                assertTrue(completed.get());
                assertFalse(limiter.isEnabled());
            } finally {
                waiter.interrupt();
                waiter.join();
            }
        }
    }

    public void testWaitIsInterruptibleAndPreservesFlag() throws Exception {
        try (
            RemoteStateRequestRateLimiter limiter = new RemoteStateRequestRateLimiter(
                settings(
                    Settings.builder()
                        .put(RemoteStateRequestRateLimiter.ENABLED.getKey(), true)
                        .put(RemoteStateRequestRateLimiter.PUT_RATE.getKey(), 1000)
                        .build()
                ),
                () -> 0L
            )
        ) {
            limiter.acquire(PUT);
            AtomicReference<Exception> failure = new AtomicReference<>();
            AtomicBoolean interrupted = new AtomicBoolean();
            Thread waiter = new Thread(() -> {
                try {
                    limiter.acquire(PUT);
                } catch (Exception e) {
                    failure.set(e);
                    interrupted.set(Thread.currentThread().isInterrupted());
                }
            });
            waiter.start();
            try {
                assertBusy(() -> assertEquals(Thread.State.TIMED_WAITING, waiter.getState()));
                waiter.interrupt();
                waiter.join(5000);
                assertFalse(waiter.isAlive());
                assertTrue(failure.get() instanceof InterruptedIOException);
                assertTrue(interrupted.get());
            } finally {
                waiter.interrupt();
                waiter.join();
            }
        }
    }

    public void testCancellationWhileWaitingStopsAdmission() throws Exception {
        try (
            RemoteStateRequestRateLimiter limiter = new RemoteStateRequestRateLimiter(
                settings(
                    Settings.builder()
                        .put(RemoteStateRequestRateLimiter.ENABLED.getKey(), true)
                        .put(RemoteStateRequestRateLimiter.PUT_RATE.getKey(), 1000)
                        .build()
                ),
                () -> 0L
            )
        ) {
            limiter.acquire(PUT);
            AtomicBoolean cancelled = new AtomicBoolean();
            AtomicReference<Exception> failure = new AtomicReference<>();
            Thread waiter = new Thread(() -> {
                try {
                    limiter.acquire(PUT, limiter.newDeadline(), cancelled::get);
                } catch (Exception e) {
                    failure.set(e);
                }
            });
            waiter.start();
            try {
                assertBusy(() -> assertEquals(Thread.State.TIMED_WAITING, waiter.getState()));
                cancelled.set(true);
                waiter.join(5000);
                assertFalse(waiter.isAlive());
                assertTrue(failure.get() instanceof IOException);
                assertTrue(failure.get().getMessage().contains("cancelled"));
            } finally {
                waiter.interrupt();
                waiter.join();
            }
        }
    }

    public void testDisabledSwitchIgnoresExpiredPermitDeadline() throws Exception {
        AtomicLong clock = new AtomicLong();
        ClusterSettings settings = settings(
            Settings.builder()
                .put(RemoteStateRequestRateLimiter.ENABLED.getKey(), true)
                .put(RemoteStateRequestRateLimiter.GET_RATE.getKey(), 1000)
                .build()
        );
        try (RemoteStateRequestRateLimiter limiter = new RemoteStateRequestRateLimiter(settings, clock::get)) {
            long expired = limiter.newDeadline();
            clock.set(expired);
            assertTrue(expectThrows(IOException.class, () -> limiter.acquire(GET, expired)).getMessage().contains("Timed out"));
            settings.applySettings(Settings.builder().put(RemoteStateRequestRateLimiter.ENABLED.getKey(), false).build());
            limiter.acquire(PUT, expired);
            limiter.acquire(GET, expired);
            limiter.close();
            assertTrue(expectThrows(IOException.class, () -> limiter.acquire(GET, expired)).getMessage().contains("closed"));
        }
    }

}
