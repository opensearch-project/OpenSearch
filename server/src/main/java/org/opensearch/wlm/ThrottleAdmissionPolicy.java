/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.search.MultiSearchAction;
import org.opensearch.action.search.SearchScrollRequest;
import org.opensearch.common.lease.Releasable;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.tasks.Task;
import org.opensearch.tasks.TaskManager;

import java.util.function.BooleanSupplier;

import static org.opensearch.action.search.SearchAdmission.NOOP_PERMIT;

/**
 * Charges a search or scroll page against its workload group's throttle ({@link WorkloadGroupService#acquireThrottlePermit}).
 *
 * @opensearch.internal
 */
final class ThrottleAdmissionPolicy implements WorkloadGroupAdmissionPolicy {

    private final WorkloadGroupService workloadGroupService;
    private final TaskManager taskManager;
    private final WorkloadGroupAdmissionPolicy resourceLimits;

    /**
     * @param resourceLimits the resource-limit policy that runs before this one, run again for a request that waited in
     *                       the queue (see {@link #recheckResourceLimits})
     */
    ThrottleAdmissionPolicy(
        WorkloadGroupService workloadGroupService,
        TaskManager taskManager,
        WorkloadGroupAdmissionPolicy resourceLimits
    ) {
        this.workloadGroupService = workloadGroupService;
        this.taskManager = taskManager;
        this.resourceLimits = resourceLimits;
    }

    @Override
    public boolean isActive() {
        return workloadGroupService.isThrottlingActive();
    }

    /** Applies to searches and scroll pages in a group that configures throttling. */
    @Override
    public boolean appliesTo(WorkloadGroupTask task, ActionRequest request) {
        return workloadGroupService.configuresThrottling(task.getWorkloadGroupId());
    }

    @Override
    public void admit(WorkloadGroupTask task, ActionRequest request, ActionListener<Releasable> listener) {
        // acquireThrottlePermit delivers null when it charged nothing, so pass NOOP_PERMIT on instead.
        final ActionListener<Releasable> permitListener = ActionListener.delegateFailure(listener, (l, permit) -> {
            final Releasable admitted = permit == null ? NOOP_PERMIT : permit;
            if (task.hasWaitedInQueue()) {
                recheckResourceLimits(task, request, admitted, l);
            } else {
                l.onResponse(admitted);
            }
        });
        // A scroll page is never a nested search, so it never inherits a parent's charge.
        final BooleanSupplier parentAlreadyCounted = request instanceof SearchScrollRequest
            ? () -> false
            : () -> parentAlreadyCounted(task);
        workloadGroupService.acquireThrottlePermit(task, parentAlreadyCounted, permitListener);
    }

    /**
     * A request that waited in the queue passed the resource-limit check when it arrived, possibly long before it runs.
     * Checks it again, so it gets the rejection a request arriving now would get. A rejection closes its permit, which
     * frees the slot for the next waiter, and that one is checked the same way. A resource-limit breach therefore turns the
     * whole backlog into rejections at once, which is accepted.
     */
    private void recheckResourceLimits(
        WorkloadGroupTask task,
        ActionRequest request,
        Releasable permit,
        ActionListener<Releasable> listener
    ) {
        boolean applies;
        try {
            applies = resourceLimits.isActive() && resourceLimits.appliesTo(task, request);
        } catch (Exception e) {
            // Fail open, like the first check.
            applies = false;
        }
        if (applies == false) {
            listener.onResponse(permit);
            return;
        }
        resourceLimits.admit(task, request, new ActionListener<>() {
            @Override
            public void onResponse(Releasable ignored) {
                listener.onResponse(permit);
            }

            @Override
            public void onFailure(Exception e) {
                permit.close();
                listener.onFailure(e);
            }
        });
    }

    /**
     * Whether this request's parent task is already counted against a throttle bucket, so admission charges it
     * nothing (see {@link WorkloadGroupService#acquireThrottlePermit}). A nested coordinator search issued during rewrite
     * or collapse expansion would otherwise make the request compete with itself. A rewrite search is parented directly
     * on the counted search, or inherits the local rewrite callback's parent when it uses a separate client in the same
     * throttle bucket. A collapse expansion runs through an internal {@code _msearch}, so an {@code _msearch} parent
     * is skipped and its own parent checked. A user's {@code _msearch} has no counted parent, so each of its sub-searches
     * is still charged, as intended. Remote parents are skipped (see {@link TaskManager#getLocalTask(TaskId)}).
     */
    private boolean parentAlreadyCounted(final WorkloadGroupTask task) {
        final TaskId parentTaskId = task.getParentTaskId();
        final TaskId rewriteId = workloadGroupService.getRewriteParentTaskId();
        final boolean parentCounted;
        if (rewriteId != null && (parentTaskId == null || parentTaskId.isSet() == false || descendsFrom(parentTaskId, rewriteId))) {
            parentCounted = taskManager.getLocalTask(rewriteId) instanceof final WorkloadGroupTask parent
                && parent.isThrottleCounted()
                && parent.isCancelled() == false
                && task.getThrottleBucket() != null
                && task.getThrottleBucket().equals(parent.getThrottleBucket());
        } else {
            final Task parent = taskManager.getLocalTask(parentTaskId);
            final Task searchParent = parent != null && MultiSearchAction.NAME.equals(parent.getAction())
                ? taskManager.getLocalTask(parent.getParentTaskId())
                : parent;
            parentCounted = searchParent instanceof final WorkloadGroupTask counted
                && counted.isThrottleCounted()
                && counted.isCancelled() == false;
        }
        return parentCounted;
    }

    private boolean descendsFrom(TaskId taskId, TaskId ancestor) {
        // Local task IDs increase at registration, so only older IDs can be ancestors.
        TaskId current = taskId;
        while (current != null && current.isSet() && current.getNodeId().equals(ancestor.getNodeId())) {
            if (current.equals(ancestor)) {
                return true;
            }
            final Task task = taskManager.getLocalTask(current);
            final TaskId parent = task == null ? null : task.getParentTaskId();
            if (parent == null || parent.getId() >= current.getId()) {
                break;
            }
            current = parent;
        }
        return false;
    }
}
