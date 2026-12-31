/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.tasks;

import org.opensearch.common.Nullable;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.core.tasks.resourcetracker.TaskResourceUsage;

import java.util.Map;

/**
 * An immutable view of a completed action's task, given to {@link ActionCompletionListener#onActionCompleted}.
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public final class ActionCompletionEvent {

    private final String action;
    private final long taskId;
    private final TaskId parentTaskId;
    private final String description;
    private final long startTime;
    private final long startTimeNanos;
    private final long runningTimeNanos;
    private final Map<String, String> headers;
    private final boolean cancelled;
    @Nullable
    private final String cancellationReason;
    private final TaskResourceUsage resourceUsage;
    private final TaskOutcome outcome;

    private ActionCompletionEvent(Task task, TaskOutcome outcome) {
        this.action = task.getAction();
        this.taskId = task.getId();
        this.parentTaskId = task.getParentTaskId();
        this.description = task.getDescription();
        this.startTime = task.getStartTime();
        this.startTimeNanos = task.getStartTimeNanos();
        this.runningTimeNanos = System.nanoTime() - task.getStartTimeNanos();
        this.headers = task.headers() == null ? Map.of() : Map.copyOf(task.headers());
        this.cancelled = task instanceof CancellableTask cancellableTask && cancellableTask.isCancelled();
        this.cancellationReason = cancelled ? ((CancellableTask) task).getReasonCancelled() : null;
        this.resourceUsage = task.getTotalResourceStats();
        this.outcome = outcome;
    }

    static ActionCompletionEvent of(Task task, @Nullable Exception failure) {
        return new ActionCompletionEvent(task, failure == null ? TaskOutcome.SUCCESS : TaskOutcome.failure(failure));
    }

    /** The action name. */
    public String getAction() {
        return action;
    }

    /** The id of the action's task on this node. */
    public long getTaskId() {
        return taskId;
    }

    /** The id of the task's parent, {@link TaskId#EMPTY_TASK_ID} when it has none. */
    public TaskId getParentTaskId() {
        return parentTaskId;
    }

    /** The task's description. */
    public String getDescription() {
        return description;
    }

    /** When the task started, in milliseconds since the epoch. */
    public long getStartTime() {
        return startTime;
    }

    /** When the task started, as a {@link System#nanoTime()} value. */
    public long getStartTimeNanos() {
        return startTimeNanos;
    }

    /** How long the task ran, in nanoseconds, measured when the event was built. */
    public long getRunningTimeNanos() {
        return runningTimeNanos;
    }

    /** The headers copied to the task from the request. */
    public Map<String, String> getHeaders() {
        return headers;
    }

    /** Whether the task was cancelled. */
    public boolean isCancelled() {
        return cancelled;
    }

    /** The reason the task was cancelled, or {@code null} when it was not. */
    @Nullable
    public String getCancellationReason() {
        return cancellationReason;
    }

    /**
     * The task's total resource usage across its threads, as a snapshot when the event was built; threads still tracked for
     * the task may add to it later.
     */
    public TaskResourceUsage getResourceUsage() {
        return resourceUsage;
    }

    /** Whether the action succeeded, and the exception that failed it when it did not. */
    public TaskOutcome getOutcome() {
        return outcome;
    }
}
