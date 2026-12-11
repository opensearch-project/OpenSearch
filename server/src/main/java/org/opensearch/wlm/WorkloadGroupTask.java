/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.common.annotation.PublicApi;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.tasks.CancellableTask;

import java.util.Map;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static org.opensearch.search.SearchService.NO_TIMEOUT;

/**
 * Base class to define WorkloadGroup tasks
 */
@PublicApi(since = "2.18.0")
public class WorkloadGroupTask extends CancellableTask {

    private static final Logger logger = LogManager.getLogger(WorkloadGroupTask.class);
    public static final String WORKLOAD_GROUP_ID_HEADER = "workloadGroupId";
    /** Separator between the {@code subfield|value} principal tokens carried by {@link #getThrottlePrincipal()}. */
    public static final String WORKLOAD_GROUP_PRINCIPAL_VALUE_DELIMITER = "\u001F";
    /**
     * Separator between the subfield name and its value inside a single principal token, as in {@code username|alice}.
     * Part of the contract with whichever plugin supplies the principal, so it is named rather than spelled inline.
     */
    public static final String WORKLOAD_GROUP_PRINCIPAL_SUBFIELD_DELIMITER = "|";
    public static final Supplier<String> DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER = () -> "DEFAULT_WORKLOAD_GROUP";
    private final LongSupplier nanoTimeSupplier;
    private volatile String workloadGroupId;
    private volatile String throttlePrincipal;
    private volatile boolean throttleCounted;
    private volatile boolean admissionRejected;
    private volatile boolean waitedInQueue;

    // Guarded by this. The parked request's eviction callback, see addOnCancelledCallback.
    private Runnable onCancelledCallback;

    public WorkloadGroupTask(long id, String type, String action, String description, TaskId parentTaskId, Map<String, String> headers) {
        this(id, type, action, description, parentTaskId, headers, NO_TIMEOUT, System::nanoTime);
    }

    public WorkloadGroupTask(
        long id,
        String type,
        String action,
        String description,
        TaskId parentTaskId,
        Map<String, String> headers,
        TimeValue cancelAfterTimeInterval
    ) {
        this(id, type, action, description, parentTaskId, headers, cancelAfterTimeInterval, System::nanoTime);
    }

    public WorkloadGroupTask(
        long id,
        String type,
        String action,
        String description,
        TaskId parentTaskId,
        Map<String, String> headers,
        TimeValue cancelAfterTimeInterval,
        LongSupplier nanoTimeSupplier
    ) {
        super(id, type, action, description, parentTaskId, headers, cancelAfterTimeInterval);
        this.nanoTimeSupplier = nanoTimeSupplier;
    }

    /**
     * This method should always be called after calling setWorkloadGroupId at least once on this object
     * @return task workloadGroupId
     */
    public final String getWorkloadGroupId() {
        final String id = workloadGroupId;
        if (id == null) {
            logger.warn("WorkloadGroup _id can't be null, It should be set before accessing it. This is abnormal behaviour ");
        }
        return id;
    }

    /**
     * sets the workloadGroupId from threadContext into the task itself,
     * This method was defined since the workloadGroupId can only be evaluated after task creation
     * @param threadContext current threadContext
     */
    public final void setWorkloadGroupId(final ThreadContext threadContext) {
        final String headerValue = threadContext == null ? null : threadContext.getHeader(WORKLOAD_GROUP_ID_HEADER);
        this.workloadGroupId = headerValue == null ? DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get() : headerValue;
    }

    /**
     * Records the caller's principal for {@code username}/{@code role} throttling: {@code subfield|value} tokens (e.g.
     * {@code username|alice}) joined by {@link #WORKLOAD_GROUP_PRINCIPAL_VALUE_DELIMITER}, set by the WLM auto-tagging
     * filter. Held on the task rather than the {@link ThreadContext} so it is not serialized to shards/remote clusters and
     * cannot collide across concurrent sub-requests sharing a thread context (an {@code _msearch}).
     *
     * @param throttlePrincipal the joined principal tokens, or {@code null} when no extractor is installed
     */
    public void setThrottlePrincipal(final String throttlePrincipal) {
        this.throttlePrincipal = throttlePrincipal;
    }

    /**
     * The caller's principal for throttle bucket resolution, or {@code null} when unknown, in which case
     * {@code username}/{@code role} throttling fails open.
     */
    public String getThrottlePrincipal() {
        return throttlePrincipal;
    }

    /**
     * Marks this task's work as accounted for against a throttle bucket, so a nested coordinator search on the
     * same node inherits the charge rather than taking a second permit (which would make the request compete with itself).
     * Set when this task took a permit, inherited its parent's charge, or was admitted over the limit in monitor mode;
     * never set when no throttle applies. Not cleared on release (the task is short-lived), and release is driven by the returned
     * {@link Releasable}, not this flag, so marking cannot double-release.
     *
     * @param throttleCounted whether this task's work is accounted for against a throttle bucket
     */
    public void setThrottleCounted(final boolean throttleCounted) {
        this.throttleCounted = throttleCounted;
    }

    /**
     * Whether this task's work has already been accounted for by throttle admission, including observe-only admission in
     * monitor mode. {@code false} if no throttle applied.
     */
    public boolean isThrottleCounted() {
        return throttleCounted;
    }

    /**
     * Marks this task as refused by search admission, so {@link WorkloadGroupService#onTaskCompleted} does not count it as a
     * completion.
     */
    void markAdmissionRejected() {
        this.admissionRejected = true;
    }

    /** Whether search admission refused this task. */
    boolean isAdmissionRejected() {
        return admissionRejected;
    }

    /** Marks this task's request as having waited in the WLM request queue before it was admitted. */
    void markWaitedInQueue() {
        this.waitedInQueue = true;
    }

    /** Whether this task's request waited in the WLM request queue before it was admitted. */
    boolean hasWaitedInQueue() {
        return waitedInQueue;
    }

    public long getElapsedTime() {
        return nanoTimeSupplier.getAsLong() - getStartTimeNanos();
    }

    public boolean isWorkloadGroupSet() {
        return workloadGroupId != null;
    }

    @Override
    public boolean shouldCancelChildrenOnCancellation() {
        return false;
    }

    /**
     * Registers the callback invoked once if this task is cancelled, and returns a {@link Releasable} that deregisters it.
     * A task parks at most once, so it holds at most one callback.
     * If the task is already cancelled the callback runs immediately (so there is no window where a cancellation between
     * the cancel check and registration is lost). Used by the WLM request queue to evict and fail a parked request whose
     * task is cancelled (see {@link WorkloadGroupQueueSettings}). Package-private, since only the queue needs it.
     *
     * @param callback run at most once on cancellation
     * @return a {@link Releasable} that removes the callback if the request is admitted or released before any cancellation
     */
    final Releasable addOnCancelledCallback(Runnable callback) {
        synchronized (this) {
            if (isCancelled() == false) {
                assert onCancelledCallback == null : "a task parks at most once";
                onCancelledCallback = callback;
                return () -> {
                    synchronized (this) {
                        if (onCancelledCallback == callback) {
                            onCancelledCallback = null;
                        }
                    }
                };
            }
        }
        // Already cancelled, so run now outside the monitor. Nothing to deregister.
        callback.run();
        return () -> {};
    }

    /**
     * Cancels this task, then runs the callback registered through {@link #addOnCancelledCallback}. It runs here rather
     * than from {@link #onCancelled()}, so a subclass that overrides that hook without calling {@code super} (the
     * asynchronous search plugin's task does), or whose hook throws, cannot leave a cancelled request parked in the queue.
     * The callback runs at most once, however many times the task is cancelled.
     */
    @Override
    public void cancel(String reason) {
        try {
            super.cancel(reason);
        } finally {
            if (isCancelled()) {
                runOnCancelledCallback();
            }
        }
    }

    private void runOnCancelledCallback() {
        final Runnable callback;
        synchronized (this) {
            callback = onCancelledCallback;
            onCancelledCallback = null;
        }
        if (callback == null) {
            return; // never registered, the common case
        }
        try {
            callback.run();
        } catch (Exception e) {
            logger.warn("WorkloadGroupTask cancellation callback failed", e);
        }
    }
}
