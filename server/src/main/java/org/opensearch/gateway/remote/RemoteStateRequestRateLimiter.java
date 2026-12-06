/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.gateway.remote;

import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.unit.TimeValue;

import java.io.Closeable;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.EnumMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

/**
 * Node-scoped admission control shared by all RCS repositories. Rates count logical repository operations,
 * not SDK attempts, multipart requests or internal existence checks. No permits accumulate while idle.
 */
public class RemoteStateRequestRateLimiter implements Closeable {
    private static final String PREFIX = "cluster.remote_store.state.request_rate_limit.";
    private static final int MIN_RATE = 1000;
    public static final Setting<Boolean> ENABLED = Setting.boolSetting(
        PREFIX + "enabled",
        false,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );
    public static final Setting<Integer> PUT_RATE = rateSetting("put_per_second");
    public static final Setting<Integer> GET_RATE = rateSetting("get_per_second");
    public static final Setting<Integer> LIST_RATE = rateSetting("list_per_second");
    public static final Setting<Integer> DELETE_RATE = rateSetting("delete_per_second");
    public static final Setting<Integer> HEAD_RATE = rateSetting("head_per_second");
    public static final Setting<TimeValue> MAX_WAIT = Setting.timeSetting(
        PREFIX + "max_wait",
        TimeValue.timeValueSeconds(30),
        TimeValue.timeValueMillis(1),
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /** Blob store operations with separate per-node rate limits for remote cluster state metadata. */
    public enum Operation {
        PUT(PUT_RATE),
        GET(GET_RATE),
        LIST(LIST_RATE),
        DELETE(DELETE_RATE),
        HEAD(HEAD_RATE);

        private final Setting<Integer> setting;

        Operation(Setting<Integer> setting) {
            this.setting = setting;
        }
    }

    private final EnumMap<Operation, Gate> gates = new EnumMap<>(Operation.class);
    private final LongSupplier nanoTime;
    private volatile long maxWaitNanos;
    private volatile boolean enabled;
    private volatile boolean closed;

    public RemoteStateRequestRateLimiter(ClusterSettings settings) {
        this(settings, System::nanoTime);
    }

    RemoteStateRequestRateLimiter(ClusterSettings settings, LongSupplier nanoTime) {
        this.nanoTime = nanoTime;
        // A lazily created RCS view must see updates applied before or during construction.
        synchronized (settings) {
            maxWaitNanos = settings.get(MAX_WAIT).nanos();
            settings.addSettingsUpdateConsumer(MAX_WAIT, value -> maxWaitNanos = value.nanos());
            for (Operation operation : Operation.values()) {
                Gate gate = new Gate(settings.get(operation.setting));
                gates.put(operation, gate);
                settings.addSettingsUpdateConsumer(operation.setting, gate::setRate);
            }
            enabled = settings.get(ENABLED);
            settings.addSettingsUpdateConsumer(ENABLED, this::setEnabled);
        }
    }

    private static Setting<Integer> rateSetting(String name) {
        return Setting.intSetting(PREFIX + name, MIN_RATE, MIN_RATE, Setting.Property.Dynamic, Setting.Property.NodeScope);
    }

    public boolean isEnabled() {
        return enabled;
    }

    private void setEnabled(boolean enabled) {
        this.enabled = enabled;
        if (enabled == false) {
            gates.values().forEach(Gate::reset);
        }
    }

    /** Waits interruptibly before dispatch; waiting never holds a repository/client lock. */
    public void acquire(Operation operation) throws IOException {
        if (enabled == false) {
            ensureActive(operation, () -> false);
            return;
        }
        acquire(operation, newDeadline());
    }

    long newDeadline() {
        return nanoTime.getAsLong() + maxWaitNanos;
    }

    void acquire(Operation operation, long deadline) throws IOException {
        acquire(operation, deadline, () -> false);
    }

    void acquire(Operation operation, long deadline, BooleanSupplier cancelled) throws IOException {
        Gate gate = gates.get(operation);
        gate.lock.lock();
        try {
            while (true) {
                ensureActive(operation, cancelled);
                if (enabled == false) {
                    return;
                }
                long now = nanoTime.getAsLong();
                long remaining = deadline - now;
                if (remaining <= 0) {
                    throw new IOException("Timed out waiting for RCS " + operation + " request permit");
                }
                long delay = gate.delayOrAcquire(now);
                if (delay == 0) {
                    return;
                }
                long wait = Math.min(Math.min(delay, remaining), TimeUnit.MILLISECONDS.toNanos(100));
                try {
                    gate.changed.awaitNanos(wait);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    InterruptedIOException interrupted = new InterruptedIOException(
                        "Interrupted waiting for RCS " + operation + " request permit"
                    );
                    interrupted.initCause(e);
                    throw interrupted;
                }
            }
        } finally {
            gate.lock.unlock();
        }
    }

    private void ensureActive(Operation operation, BooleanSupplier cancelled) throws IOException {
        if (cancelled.getAsBoolean()) {
            throw new IOException("RCS request was cancelled while waiting for " + operation + " permit");
        }
        if (closed) {
            throw new IOException("RCS request rate limiter is closed");
        }
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedIOException("Interrupted waiting for RCS " + operation + " request permit");
        }

    }

    @Override
    public void close() {
        closed = true;
        gates.values().forEach(Gate::reset);
    }

    // Separating admission arithmetic from waiting makes timing, idle bursts and rate changes deterministic to test.
    static final class Gate {
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition changed = lock.newCondition();
        private long intervalNanos;
        private long lastAdmission;
        private boolean hasAdmission;

        Gate(int rate) {
            setRate(rate);
        }

        void setRate(int rate) {
            lock.lock();
            try {
                intervalNanos = (TimeUnit.SECONDS.toNanos(1) + rate - 1) / rate;
                changed.signalAll();
            } finally {
                lock.unlock();
            }
        }

        void reset() {
            lock.lock();
            try {
                hasAdmission = false;
                changed.signalAll();
            } finally {
                lock.unlock();
            }
        }

        long delayOrAcquire(long now) {
            lock.lock();
            try {
                long delay = hasAdmission ? intervalNanos - (now - lastAdmission) : 0;
                if (delay > 0) {
                    return delay;
                }
                lastAdmission = now;
                hasAdmission = true;
                return 0;
            } finally {
                lock.unlock();
            }
        }
    }
}
