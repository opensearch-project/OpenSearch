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
import org.opensearch.ResourceNotFoundException;
import org.opensearch.action.search.SearchExecutionGate;
import org.opensearch.action.search.SearchScrollAction;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterStateApplier;
import org.opensearch.cluster.ClusterStateListener;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.metadata.WorkloadGroup;
import org.opensearch.cluster.metadata.WorkloadGroupMetadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.annotation.InternalApi;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.lifecycle.AbstractLifecycleComponent;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.monitor.jvm.JvmStats;
import org.opensearch.monitor.process.ProcessProbe;
import org.opensearch.search.backpressure.trackers.NodeDuressTrackers;
import org.opensearch.search.backpressure.trackers.NodeDuressTrackers.NodeDuressTracker;
import org.opensearch.tasks.Task;
import org.opensearch.tasks.TaskResourceTrackingService;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.wlm.cancellation.WorkloadGroupTaskCancellationService;
import org.opensearch.wlm.stats.WorkloadGroupState;
import org.opensearch.wlm.stats.WorkloadGroupStats;
import org.opensearch.wlm.stats.WorkloadGroupStats.WorkloadGroupStatsHolder;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;

import static org.opensearch.wlm.tracker.WorkloadGroupResourceUsageTrackerService.TRACKED_RESOURCES;

/**
 * As of now this is a stub and main implementation PR will be raised soon.Coming PR will collate these changes with core WorkloadGroupService changes
 * @opensearch.experimental
 */
public class WorkloadGroupService extends AbstractLifecycleComponent
    implements
        ClusterStateApplier,
        ClusterStateListener,
        TaskResourceTrackingService.TaskCompletionListener {

    private static final Logger logger = LogManager.getLogger(WorkloadGroupService.class);

    /**
     * Separator between the segments of a throttle bucket key,
     * {@code <workload_group_id><delimiter><dimension><delimiter><dimension_value>}. Safe as a separator because no
     * segment can contain it: the id is a base64 UUID, the dimension is the internal group scope or one of
     * {@link WorkloadGroupThrottleSettings#ALLOWED_BY_VALUES}, and only the trailing segment is caller-supplied.
     */
    static final String BUCKET_KEY_DELIMITER = ":";

    private final WorkloadGroupTaskCancellationService taskCancellationService;
    private volatile Scheduler.Cancellable scheduledFuture;
    private final ThreadPool threadPool;
    private final ClusterService clusterService;
    private final WorkloadManagementSettings workloadManagementSettings;
    private Set<WorkloadGroup> activeWorkloadGroups;
    private final Set<WorkloadGroup> deletedWorkloadGroups;
    private final NodeDuressTrackers nodeDuressTrackers;
    private final WorkloadGroupsStateAccessor workloadGroupsStateAccessor;
    // Node-local in-flight counters per throttle bucket.
    private final WorkloadGroupThrottleTracker throttleTracker = new WorkloadGroupThrottleTracker();
    private volatile WorkloadGroupSharedThrottleService sharedThrottleService;
    // Whether any workload group in the applied cluster state configures throttling; see isThrottlingActive.
    private volatile boolean throttlingConfigured;
    // queue.size_per_bucket by group id, for the workload groups in the applied cluster state that queue. Read when the
    // cluster state changes rather than on every admission.
    private volatile Map<String, Integer> queueSizePerBucketByGroup;
    // Whether the applied cluster state has any workload group; see isResourceLimitCheckActive.
    private volatile boolean hasWorkloadGroups;
    // Coordinator-local request queues for searches a node limit denied.
    private final WorkloadGroupQueueService queueService;

    public WorkloadGroupService(
        WorkloadGroupTaskCancellationService taskCancellationService,
        ClusterService clusterService,
        ThreadPool threadPool,
        WorkloadManagementSettings workloadManagementSettings,
        WorkloadGroupsStateAccessor workloadGroupsStateAccessor
    ) {

        this(
            taskCancellationService,
            clusterService,
            threadPool,
            workloadManagementSettings,
            new NodeDuressTrackers(
                Map.of(
                    ResourceType.CPU,
                    new NodeDuressTracker(
                        () -> workloadManagementSettings.getNodeLevelCpuCancellationThreshold() < ProcessProbe.getInstance()
                            .getProcessCpuPercent() / 100.0,
                        workloadManagementSettings::getDuressStreak
                    ),
                    ResourceType.MEMORY,
                    new NodeDuressTracker(
                        () -> workloadManagementSettings.getNodeLevelMemoryCancellationThreshold() <= JvmStats.jvmStats()
                            .getMem()
                            .getHeapUsedPercent() / 100.0,
                        workloadManagementSettings::getDuressStreak
                    )
                )
            ),
            workloadGroupsStateAccessor,
            new HashSet<>(),
            new HashSet<>()
        );
    }

    public WorkloadGroupService(
        WorkloadGroupTaskCancellationService taskCancellationService,
        ClusterService clusterService,
        ThreadPool threadPool,
        WorkloadManagementSettings workloadManagementSettings,
        NodeDuressTrackers nodeDuressTrackers,
        WorkloadGroupsStateAccessor workloadGroupsStateAccessor,
        Set<WorkloadGroup> activeWorkloadGroups,
        Set<WorkloadGroup> deletedWorkloadGroups
    ) {
        this(
            taskCancellationService,
            clusterService,
            threadPool,
            workloadManagementSettings,
            nodeDuressTrackers,
            workloadGroupsStateAccessor,
            activeWorkloadGroups,
            deletedWorkloadGroups,
            new WorkloadGroupQueueService(threadPool, workloadGroupsStateAccessor)
        );
    }

    WorkloadGroupService(
        WorkloadGroupTaskCancellationService taskCancellationService,
        ClusterService clusterService,
        ThreadPool threadPool,
        WorkloadManagementSettings workloadManagementSettings,
        NodeDuressTrackers nodeDuressTrackers,
        WorkloadGroupsStateAccessor workloadGroupsStateAccessor,
        Set<WorkloadGroup> activeWorkloadGroups,
        Set<WorkloadGroup> deletedWorkloadGroups,
        WorkloadGroupQueueService queueService
    ) {
        this.taskCancellationService = taskCancellationService;
        this.clusterService = clusterService;
        this.threadPool = threadPool;
        this.workloadManagementSettings = workloadManagementSettings;
        this.nodeDuressTrackers = nodeDuressTrackers;
        this.activeWorkloadGroups = activeWorkloadGroups;
        this.throttlingConfigured = anyGroupConfiguresThrottling(activeWorkloadGroups);
        this.queueSizePerBucketByGroup = queueSizesByGroup(activeWorkloadGroups);
        this.hasWorkloadGroups = activeWorkloadGroups.isEmpty() == false;
        this.deletedWorkloadGroups = deletedWorkloadGroups;
        this.workloadGroupsStateAccessor = workloadGroupsStateAccessor;
        this.queueService = queueService;
        activeWorkloadGroups.forEach(workloadGroup -> this.workloadGroupsStateAccessor.addNewWorkloadGroup(workloadGroup.get_id()));
        this.workloadGroupsStateAccessor.addNewWorkloadGroup(WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get());
        this.clusterService.addStateApplier(this);
        this.clusterService.addListener(this);
    }

    /**
     * run at regular interval
     */
    void doRun() {
        final WlmMode wlmMode = workloadManagementSettings.getWlmMode();
        if (wlmMode != WlmMode.ENABLED) {
            releaseQueuedRequestsWhileNotEnabled();
            if (wlmMode == WlmMode.DISABLED) {
                return;
            }
        }
        taskCancellationService.cancelTasks(nodeDuressTrackers::isNodeInDuress, activeWorkloadGroups, deletedWorkloadGroups);
        taskCancellationService.pruneDeletedWorkloadGroups(deletedWorkloadGroups);
        // Queue backstop. Fills slots a node_limit increase added and recovers a missed hand-off (see sweepDrainNode).
        queueService.sweep(this::sweepDrainNode);
    }

    // While WLM is not ENABLED, queued requests would still wait for node permits under limits WLM no longer enforces, and
    // while DISABLED the backstop sweep never runs. So each run releases them untracked, including one that parks after the
    // switch. With an empty queue this only reads each group's depth. A park racing a re-enable is released too. Unlike a
    // config-change release, this one does not retire the queue, which is accepted since mode switches are rare.
    private void releaseQueuedRequestsWhileNotEnabled() {
        if (queueService.hasWaitingRequests() == false) {
            return;
        }
        for (String groupId : queueService.queuedGroupIds()) {
            if (queueService.waitingDepth(groupId) > 0) {
                releaseQueuedGroup(groupId, "WLM is not enabled", () -> queueService.releaseAllUntracked(groupId));
            }
        }
    }

    // Runs a release of the group's queued requests and logs how many it admitted.
    private void releaseQueuedGroup(String groupId, String reason, IntSupplier release) {
        try {
            final int released = release.getAsInt();
            if (released > 0) {
                logger.info("Released {} queued request(s) for workload group [{}]: {}.", released, groupId, reason);
            }
        } catch (Exception e) {
            logger.warn("Failed to release the queued backlog for workload group [" + groupId + "]", e);
        }
    }

    /**
     * The group's <em>current</em> {@code node_limit} from cluster state, or {@link WorkloadGroupThrottleSettings#UNSET_LIMIT}
     * if the group is gone, the tier is not configured, or its config cannot be read. Read fresh (not captured) everywhere
     * a drain re-acquires, so a live limit update takes effect on the very next drain.
     */
    private int currentNodeLimit(String groupId) {
        try {
            WorkloadGroup workloadGroup = getWorkloadGroupById(groupId);
            if (workloadGroup == null) {
                return WorkloadGroupThrottleSettings.UNSET_LIMIT;
            }
            return WorkloadGroupThrottleSettings.NODE_LIMIT.get(workloadGroup.getMutableWorkloadGroupFragment().getThrottling());
        } catch (Exception e) {
            return WorkloadGroupThrottleSettings.UNSET_LIMIT;
        }
    }

    /**
     * {@link AbstractLifecycleComponent} lifecycle method
     */
    @Override
    protected void doStart() {
        scheduledFuture = threadPool.scheduleWithFixedDelay(() -> {
            try {
                doRun();
            } catch (Exception e) {
                logger.debug("Exception occurred in Workload Group service", e);
            }
        }, this.workloadManagementSettings.getWorkloadGroupServiceRunInterval(), ThreadPool.Names.GENERIC);
    }

    @Override
    protected void doStop() {
        if (scheduledFuture != null) {
            scheduledFuture.cancel();
        }
    }

    @Override
    protected void doClose() throws IOException {}

    /**
     * Retires and releases the queue of each group that a config change deletes or whose admission policy it changes (see
     * {@link #requiresQueueRelease}). This runs as a cluster state applier, before searches can read the new config, so a
     * search that reads it can only park in the fresh queue and is never released with the old one. A search that read the
     * old config just before the change and parks after it waits in the fresh queue, where the hand-off or the backstop
     * sweep admits or releases it under the live config.
     */
    @Override
    public void applyClusterState(ClusterChangedEvent event) {
        try {
            if (event.changedCustomMetadataSet().contains(WorkloadGroupMetadata.TYPE) == false) {
                return;
            }
            Map<String, WorkloadGroup> previousWorkloadGroups = event.previousState().metadata().workloadGroups();
            Map<String, WorkloadGroup> currentWorkloadGroups = event.state().metadata().workloadGroups();
            Set<String> groupIdsToRelease = new HashSet<>();
            for (Map.Entry<String, WorkloadGroup> previous : previousWorkloadGroups.entrySet()) {
                if (requiresQueueRelease(previous.getValue(), currentWorkloadGroups.get(previous.getKey()))) {
                    groupIdsToRelease.add(previous.getKey());
                }
            }
            releaseQueuedGroupsAsync(groupIdsToRelease, "workload group deleted or its admission policy changed");
        } catch (Exception e) {
            // An applier that throws fails the whole cluster state update, so a queue problem must never escape.
            logger.warn("Failed to release the queues of changed workload groups", e);
        }
    }

    @Override
    public void clusterChanged(ClusterChangedEvent event) {
        // Everything below derives from workload group metadata, so skip the cluster state changes that leave it alone.
        if (event.changedCustomMetadataSet().contains(WorkloadGroupMetadata.TYPE) == false) {
            return;
        }
        // Retrieve the current and previous cluster states
        Metadata previousMetadata = event.previousState().metadata();
        Metadata currentMetadata = event.state().metadata();

        // Extract the workload groups from both the current and previous cluster states
        Map<String, WorkloadGroup> previousWorkloadGroups = previousMetadata.workloadGroups();
        Map<String, WorkloadGroup> currentWorkloadGroups = currentMetadata.workloadGroups();
        Set<String> deletedGroupIds = new HashSet<>();

        // Detect new workload groups added in the current cluster state
        for (String workloadGroupName : currentWorkloadGroups.keySet()) {
            if (!previousWorkloadGroups.containsKey(workloadGroupName)) {
                // New workload group detected
                WorkloadGroup newWorkloadGroup = currentWorkloadGroups.get(workloadGroupName);
                // Perform any necessary actions with the new workload group
                workloadGroupsStateAccessor.addNewWorkloadGroup(newWorkloadGroup.get_id());
            }
        }

        // Detect workload groups deleted in the current cluster state
        for (String workloadGroupName : previousWorkloadGroups.keySet()) {
            if (!currentWorkloadGroups.containsKey(workloadGroupName)) {
                // Workload group deleted
                WorkloadGroup deletedWorkloadGroup = previousWorkloadGroups.get(workloadGroupName);
                // Perform any necessary actions with the deleted workload group
                this.deletedWorkloadGroups.add(deletedWorkloadGroup);
                workloadGroupsStateAccessor.removeWorkloadGroup(deletedWorkloadGroup.get_id());
                deletedGroupIds.add(workloadGroupName);
            }
        }
        this.activeWorkloadGroups = new HashSet<>(currentMetadata.workloadGroups().values());
        this.throttlingConfigured = anyGroupConfiguresThrottling(currentWorkloadGroups.values());
        this.queueSizePerBucketByGroup = queueSizesByGroup(currentWorkloadGroups.values());
        this.hasWorkloadGroups = activeWorkloadGroups.isEmpty() == false;
        // applyClusterState released a deleted group's queue already. A search that read the old config and parked after
        // that sits in a fresh queue, which nothing else would remove now that the group is gone.
        releaseQueuedGroupsAsync(deletedGroupIds, "workload group deleted");
    }

    private static boolean anyGroupConfiguresThrottling(Iterable<WorkloadGroup> workloadGroups) {
        for (WorkloadGroup workloadGroup : workloadGroups) {
            Settings throttling = workloadGroup.getMutableWorkloadGroupFragment().getThrottling();
            if (throttling != null && throttling.isEmpty() == false) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether any request can currently be throttled: WLM is {@link WlmMode#ENABLED} and some workload group configures
     * throttling. Backs {@link ThrottleAdmissionPolicy#isActive()}, so searches skip the throttle while no group configures
     * one. Like every admission input, a group's throttling takes effect once its cluster state is applied on this node.
     */
    public boolean isThrottlingActive() {
        return throttlingConfigured && workloadManagementSettings.getWlmMode() == WlmMode.ENABLED;
    }

    /**
     * Whether a search may be rejected on resource limits ({@link #rejectIfNeeded}): WLM is {@link WlmMode#ENABLED} and some
     * workload group exists. Backs {@link ResourceLimitAdmissionPolicy#isActive()}.
     */
    public boolean isResourceLimitCheckActive() {
        return hasWorkloadGroups && workloadManagementSettings.getWlmMode() == WlmMode.ENABLED;
    }

    /**
     * Queue-release policy for live configuration changes. Queued requests are admitted untracked when a group is deleted,
     * its throttle dimension ({@code by}) changes, its {@code node_limit} tier turns off, or it enters {@code MONITOR}.
     * Turning the tier on releases nothing, since only a {@code node_limit} denial queues a request. {@link #doRun} does the same while global WLM is not {@code ENABLED}. Numeric limit changes,
     * {@code shared_limit} changes, queue-depth changes, and unrelated group updates do not release the queue. A {@code node_limit}
     * below 1 turns the node tier off, the same as unset, so moving between 0 and unset is not a tier change. A numeric
     * increase is filled oldest first by the next request that arrives in the bucket, or by the next backstop sweep if none
     * arrives (see {@link #sweepDrainNode}).
     * <p>
     * This is a best-effort cutover. The release runs asynchronously, and the released backlog (at most
     * {@link WorkloadGroupQueueSettings#MAX_GROUP_QUEUE_DEPTH} requests per group on each coordinator) starts at once with
     * no permit on top of new arrivals. That briefly exceeds the new limits after a rare operator action, which is accepted.
     * <p>
     * {@code previousGroup} must be non-null. Package-private for tests.
     */
    static boolean requiresQueueRelease(WorkloadGroup previousGroup, WorkloadGroup currentGroup) {
        if (currentGroup == null) {
            return true;
        }
        if (previousGroup == currentGroup) {
            return false;
        }
        if (previousGroup.getResiliencyMode() != MutableWorkloadGroupFragment.ResiliencyMode.MONITOR
            && currentGroup.getResiliencyMode() == MutableWorkloadGroupFragment.ResiliencyMode.MONITOR) {
            return true;
        }
        Settings previousThrottling = previousGroup.getMutableWorkloadGroupFragment().getThrottling();
        Settings currentThrottling = currentGroup.getMutableWorkloadGroupFragment().getThrottling();
        if (Objects.equals(effectiveBy(previousThrottling), effectiveBy(currentThrottling)) == false) {
            return true;
        }
        return isNodeTierActive(previousThrottling) && isNodeTierActive(currentThrottling) == false;
    }

    // The effective throttle dimension, or null if this node cannot interpret the throttling config.
    private static String effectiveBy(Settings throttling) {
        try {
            return WorkloadGroupThrottleSettings.getEffectiveBy(throttling);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static boolean isNodeTierActive(Settings throttling) {
        try {
            return WorkloadGroupThrottleSettings.NODE_LIMIT.get(throttling) > 0;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /**
     * Retires the queues of the supplied groups here, then submits one asynchronous best-effort task that releases them. A
     * request that parks after the queue is retired waits in a fresh queue, so the release does not take it.
     * Config updates run on cluster-state application threads, which must not poll deep queues and complete one listener
     * per request.
     */
    private void releaseQueuedGroupsAsync(Set<String> groupIds, String reason) {
        final Map<String, WorkloadGroupQueue> retired = new HashMap<>();
        for (String groupId : groupIds) {
            final WorkloadGroupQueue queue = queueService.retire(groupId);
            if (queue != null) {
                retired.put(groupId, queue);
            }
        }
        if (retired.isEmpty()) {
            return;
        }
        threadPool.executor(ThreadPool.Names.GENERIC)
            .execute(
                () -> retired.forEach(
                    (groupId, queue) -> releaseQueuedGroup(groupId, reason, () -> queueService.releaseRetired(groupId, queue))
                )
            );
    }

    /**
     * updates the failure stats for the workload group
     *
     * @param workloadGroupId workload group identifier
     */
    public void incrementFailuresFor(final String workloadGroupId) {
        WorkloadGroupState workloadGroupState = workloadGroupsStateAccessor.getWorkloadGroupState(workloadGroupId);
        // This can happen if the request failed for a deleted workload group
        // or new workloadGroup is being created and has not been acknowledged yet
        if (workloadGroupState == null) {
            return;
        }
        workloadGroupState.failures.inc();
    }

    /**
     * @return node level workload group stats
     */
    public WorkloadGroupStats nodeStats(Set<String> workloadGroupIds, Boolean requestedBreached) {
        final Map<String, WorkloadGroupStatsHolder> statsHolderMap = new HashMap<>();
        Map<String, WorkloadGroupState> existingStateMap = workloadGroupsStateAccessor.getWorkloadGroupStateMap();
        if (!workloadGroupIds.contains("_all")) {
            for (String id : workloadGroupIds) {
                if (!existingStateMap.containsKey(id)) {
                    throw new ResourceNotFoundException("WorkloadGroup with id " + id + " does not exist");
                }
            }
        }
        if (existingStateMap != null) {
            existingStateMap.forEach((workloadGroupId, currentState) -> {
                boolean shouldInclude = workloadGroupIds.contains("_all") || workloadGroupIds.contains(workloadGroupId);
                if (shouldInclude) {
                    if (requestedBreached == null || requestedBreached == resourceLimitBreached(workloadGroupId, currentState)) {
                        long queueCurrent = queueService.waitingDepth(workloadGroupId);
                        statsHolderMap.put(workloadGroupId, WorkloadGroupStatsHolder.from(currentState, queueCurrent));
                    }
                }
            });
        }
        return new WorkloadGroupStats(statsHolderMap);
    }

    /**
     * @return if the WorkloadGroup breaches any resource limit based on the LastRecordedUsage
     */
    public boolean resourceLimitBreached(String id, WorkloadGroupState currentState) {
        WorkloadGroup workloadGroup = clusterService.state().metadata().workloadGroups().get(id);
        if (workloadGroup == null) {
            throw new ResourceNotFoundException("WorkloadGroup with id " + id + " does not exist");
        }

        for (ResourceType resourceType : TRACKED_RESOURCES) {
            if (workloadGroup.getResourceLimits().containsKey(resourceType)) {
                final double threshold = getNormalisedRejectionThreshold(workloadGroup.getResourceLimits().get(resourceType), resourceType);
                final double lastRecordedUsage = currentState.getResourceState().get(resourceType).getLastRecordedUsage();
                if (threshold < lastRecordedUsage) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * @param workloadGroupId workload group identifier
     */
    public void rejectIfNeeded(String workloadGroupId) {
        if (workloadManagementSettings.getWlmMode() != WlmMode.ENABLED) {
            return;
        }

        if (workloadGroupId == null || workloadGroupId.equals(WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get())) return;
        WorkloadGroupState workloadGroupState = workloadGroupsStateAccessor.getWorkloadGroupState(workloadGroupId);

        // This can happen if the request failed for a deleted workload group
        // or new workloadGroup is being created and has not been acknowledged yet or invalid workload group id
        if (workloadGroupState == null) {
            return;
        }

        // Rejections do not happen for MONITOR mode and only happen for SOFT mode when the node is in duress.
        Optional<WorkloadGroup> optionalWorkloadGroup = activeWorkloadGroups.stream()
            .filter(x -> x.get_id().equals(workloadGroupId))
            .findFirst();

        if (optionalWorkloadGroup.isPresent()) {
            MutableWorkloadGroupFragment.ResiliencyMode resiliencyMode = optionalWorkloadGroup.get().getResiliencyMode();
            if (resiliencyMode == MutableWorkloadGroupFragment.ResiliencyMode.MONITOR
                || (resiliencyMode == MutableWorkloadGroupFragment.ResiliencyMode.SOFT && !nodeDuressTrackers.isNodeInDuress())) {
                return;
            }
        }

        optionalWorkloadGroup.ifPresent(workloadGroup -> {
            boolean reject = false;
            final StringBuilder reason = new StringBuilder();
            for (ResourceType resourceType : TRACKED_RESOURCES) {
                if (workloadGroup.getResourceLimits().containsKey(resourceType)) {
                    final double threshold = getNormalisedRejectionThreshold(
                        workloadGroup.getResourceLimits().get(resourceType),
                        resourceType
                    );
                    final double lastRecordedUsage = workloadGroupState.getResourceState().get(resourceType).getLastRecordedUsage();
                    if (threshold < lastRecordedUsage) {
                        reject = true;
                        reason.append(resourceType)
                            .append(" limit is breaching for workload group ")
                            .append(workloadGroup.get_id())
                            .append(", ")
                            .append(threshold)
                            .append(" < ")
                            .append(lastRecordedUsage)
                            .append(", wlm mode is ")
                            .append(workloadGroup.getResiliencyMode())
                            .append(". ");
                        workloadGroupState.getResourceState().get(resourceType).rejections.inc();
                        // should not double count even if both the resource limits are breaching
                        break;
                    }
                }
            }
            if (reject) {
                workloadGroupState.totalRejections.inc();
                throw new OpenSearchRejectedExecutionException(
                    "WorkloadGroup " + workloadGroupId + " is already contended. " + reason.toString()
                );
            }
        });
    }

    /** Late-binds the cluster-level ({@code shared_limit}) tier, which needs the transport service built after this one. */
    public void setSharedThrottleService(WorkloadGroupSharedThrottleService sharedThrottleService) {
        this.sharedThrottleService = sharedThrottleService;
    }

    /**
     * Whether the search task {@code taskId}, coordinated by this node, is parked in workload group
     * {@code workloadGroupId}'s request queue waiting for a throttle permit. A point-in-time answer that a racing admission
     * or cancellation can change at once. For monitoring callers such as Query Insights live queries.
     *
     * @param workloadGroupId the task's workload group id
     * @param taskId the coordinator-local search task id
     * @return {@code true} if the task is queued, {@code false} otherwise
     */
    @InternalApi
    public boolean isQueued(String workloadGroupId, long taskId) {
        return workloadGroupId != null && queueService.isWaiting(workloadGroupId, taskId);
    }

    /**
     * Admits a search against the node-local allowance ({@code node_limit}), then the shared allowance
     * ({@code shared_limit}, a cluster-wide overflow pool on top of every node's local allowance) if the local bucket is
     * full. While no node can own a shared bucket ({@link WorkloadGroupSharedThrottleService#hasEligibleOwner}),
     * {@code shared_limit} is treated as unset. Only shared admission and a queued request complete asynchronously. A
     * counted parent exempts nested searches at both tiers.
     * MONITOR records would-be throttling without rejecting; SOFT and ENFORCED reject at the effective limit. A request
     * denied by {@code node_limit} with no {@code shared_limit} to try waits for a node permit instead, if the group's
     * {@code queue.size_per_bucket} allows it (see {@link #parkOrRejectNodeTierBreach}). While its bucket has waiting
     * requests, a request first gives any free node permits to them, oldest first, so after a {@code node_limit} increase a
     * new request waits behind them. Search actions reach this through {@link ThrottleAdmissionPolicy};
     * {@link SearchExecutionGate#execute} releases the permit.
     *
     * @param task the search task to mark as counted when admitted against a throttle
     * @param parentAlreadyCounted supplies whether this task inherits an existing throttle charge
     * @param listener receives a permit to release on completion, {@code null} when no permit is needed, a 429, or a
     *                 {@link org.opensearch.core.tasks.TaskCancelledException} if the task is cancelled while queued
     */
    public void acquireThrottlePermit(WorkloadGroupTask task, BooleanSupplier parentAlreadyCounted, ActionListener<Releasable> listener) {
        final ThrottlePlan plan;
        try {
            plan = resolveThrottlePlan(task.getWorkloadGroupId(), task.getThrottlePrincipal());
        } catch (Exception e) {
            logger.debug(() -> "Skipping throttle for workload group [" + task.getWorkloadGroupId() + "] due to an error", e);
            listener.onResponse(null);
            return;
        }
        if (plan == null) {
            listener.onResponse(null);
            return;
        }
        final boolean inherited;
        try {
            inherited = parentAlreadyCounted.getAsBoolean();
        } catch (Exception e) {
            logger.debug(() -> "Skipping throttle for workload group [" + task.getWorkloadGroupId() + "] due to an error", e);
            listener.onResponse(null);
            return;
        }
        if (inherited) {
            task.setThrottleCounted(true);
            listener.onResponse(null);
            return;
        }

        if (plan.nodeLimit() > 0) {
            final String groupId = plan.workloadGroup().get_id();
            final Releasable localPermit;
            try {
                // Queued requests come first. Give any free slots to the bucket's backlog, oldest first, before this request
                // tries for one.
                if (queueService.hasWaiting(groupId, plan.bucketKey())) {
                    sweepDrainNode(groupId, plan.bucketKey());
                }
                localPermit = acquireNodePermit(groupId, plan.bucketKey(), plan.nodeLimit());
            } catch (Exception e) {
                logger.debug(
                    () -> "Skipping node-level throttle for workload group [" + task.getWorkloadGroupId() + "] due to an error",
                    e
                );
                listener.onResponse(null);
                return;
            }
            if (localPermit != null) {
                task.setThrottleCounted(true);
                listener.onResponse(localPermit);
                return;
            }
        }

        if (plan.sharedLimit() < 1) {
            // No shared tier to try (or a shared_limit no node can own) and the local allowance is exhausted. Park the
            // request until a node permit frees, if the group queues and has room, else reject (or observe, in MONITOR).
            parkOrRejectNodeTierBreach(plan, task, listener);
            return;
        }
        WorkloadGroupSharedThrottleService sharedService = sharedThrottleService;
        if (sharedService == null) {
            // Defensive (only test-built instances lack it): fail closed like any unanswerable shared acquire.
            deliverThrottleBreach(plan, true, false, task, listener);
            return;
        }
        final boolean monitor = plan.workloadGroup().getResiliencyMode() == MutableWorkloadGroupFragment.ResiliencyMode.MONITOR;
        // MONITOR proceeds on every outcome, so the shared tier never delivers a search-pool rejection for it.
        sharedService.acquireAsync(plan.bucketKey(), plan.sharedLimit(), task.getId(), monitor, ActionListener.wrap(permit -> {
            task.setThrottleCounted(true);
            listener.onResponse(permit);
        }, e -> {
            if (WorkloadGroupSharedThrottleService.isDenial(e)) {
                deliverThrottleBreach(plan, false, false, task, listener);
            } else if (e instanceof OpenSearchRejectedExecutionException && monitor == false) {
                // The search pool rejected the hand-off (permit already released): a real 429, not a throttle breach.
                listener.onFailure(e);
            } else {
                // The shared tier could not answer: fail closed so shared_limit is never silently exceeded (MONITOR admits).
                if (WorkloadGroupSharedThrottleService.isUnavailable(e) == false) {
                    logger.debug(() -> "Shared throttle for workload group [" + task.getWorkloadGroupId() + "] failed", e);
                }
                deliverThrottleBreach(plan, true, false, task, listener);
            }
        }));
    }

    private void deliverThrottleBreach(
        ThrottlePlan plan,
        boolean sharedUnavailable,
        boolean queueFull,
        WorkloadGroupTask task,
        ActionListener<Releasable> listener
    ) {
        try {
            onThrottleBreach(plan, sharedUnavailable, queueFull, task);
        } catch (OpenSearchRejectedExecutionException e) {
            listener.onFailure(e);
            return;
        }
        listener.onResponse(null);
    }

    // Parks a node-tier breach if the group queues and has room, else delivers the breach (the queue-full wording if the
    // group queues but had no room). MONITOR never parks.
    private void parkOrRejectNodeTierBreach(ThrottlePlan plan, WorkloadGroupTask task, ActionListener<Releasable> listener) {
        final String groupId = plan.workloadGroup().get_id();
        // A scroll page is not queued. It is not cancelled when its client disconnects, so a page that waited past the client's
        // timeout would still run later and consume the page the client retries for.
        if (plan.queueSizePerBucket() <= 0
            || plan.workloadGroup().getResiliencyMode() == MutableWorkloadGroupFragment.ResiliencyMode.MONITOR
            || SearchScrollAction.NAME.equals(task.getAction())) {
            deliverThrottleBreach(plan, false, false, task, listener);
            return;
        }
        if (queueService.tryEnqueue(groupId, plan.bucketKey(), task, plan.queueSizePerBucket(), listener) == false) {
            // Queueing is enabled (checked above), so a refusal means the bucket or group queue is full.
            deliverThrottleBreach(plan, false, true, task, listener);
            return;
        }
        // Closes the deny-then-park race. A completion that freed its slot after this request's acquire failed, but before
        // the request was queued, saw an empty queue and released the slot to nobody. Retry once now that the request is
        // visible. Like the sweep, this admits the bucket head only against a slot it actually acquires, so it can never
        // over-admit.
        sweepDrainNode(groupId, plan.bucketKey());
    }

    // Acquires a node-local permit for admission, wrapped so its close() can hand the slot to a queued request.
    private Releasable acquireNodePermit(String groupId, String bucketKey, int nodeLimit) {
        return wrapNodePermit(throttleTracker.tryAcquire(bucketKey, nodeLimit), groupId, bucketKey);
    }

    // Wraps a raw node permit so its close() atomically hands the still-held tracker slot to the oldest queued request
    // for this bucket. The tracker count remains occupied while the queue lock is held, so a racing new arrival cannot
    // barge ahead in a release-then-reacquire window. Only when there is no queued request is the raw slot released.
    // Every handed-off request receives a fresh one-shot wrapper around the same raw permit, so the chain can continue
    // until the queue empties, at which point the underlying tracker permit is closed exactly once.
    //
    // node_limit is re-read on every handoff. If a live decrease leaves the bucket above its new limit (or the node tier
    // is no longer active), this completion releases instead of transferring, and the reacquire path then admits only after
    // the count falls below the new ceiling. This preserves dynamic-limit enforcement while keeping the normal
    // steady-limit path atomic.
    private Releasable wrapNodePermit(Releasable raw, String groupId, String bucketKey) {
        if (raw == null) {
            return null;
        }
        final AtomicBoolean closed = new AtomicBoolean(false);
        return () -> {
            if (closed.compareAndSet(false, true) == false) {
                return;
            }

            // Keep the raw tracker slot occupied while selecting the queue head. At or under the current limit it is safe
            // to transfer an existing slot. Above a lowered limit, release it so concurrency can converge downward.
            // Checked per bucket, since a node permit can only admit a request queued on its own bucket.
            if (queueService.hasWaiting(groupId, bucketKey)) {
                final int liveNodeLimit = currentNodeLimit(groupId);
                if (liveNodeLimit > 0
                    && throttleTracker.inFlight(bucketKey) <= liveNodeLimit
                    && queueService.handoffNodePermit(groupId, bucketKey, wrapNodePermit(raw, groupId, bucketKey))) {
                    return;
                }
            }

            raw.close();

            // Recovery path for a concurrent enqueue or a live limit decrease. The normal steady-state queue handoff
            // returned above without exposing a free slot, so only these uncommon cases retain the reacquire race.
            if (queueService.hasWaiting(groupId, bucketKey)) {
                final int liveNodeLimit = currentNodeLimit(groupId);
                if (liveNodeLimit > 0) {
                    queueService.drainNode(groupId, bucketKey, () -> acquireNodePermit(groupId, bucketKey, liveNodeLimit));
                }
            }
        };
    }

    /**
     * Backstop drain, run by the sweep, before a new request tries for a node permit in a bucket with waiting requests, and
     * once right after a request parks. Admits the queued requests of
     * {@code bucketKey}, oldest first, while node permits are free, and is a no-op otherwise. Wired into
     * {@link WorkloadGroupQueueService#sweep}. This recovers a request the completion hand-off missed, and fills slots a live
     * {@code node_limit} increase added, without re-running full admission and without dequeuing and re-parking, so a
     * still-waiting request stays parked in place. A deleted group, or one with no {@code node_limit} left, has no permit
     * that could admit its queued requests, so they are released untracked, as the live-config release would release them.
     */
    private void sweepDrainNode(String groupId, String bucketKey) {
        // Read the group's current limit, the same live read the completion hand-off uses.
        final int nodeLimit = currentNodeLimit(groupId);
        if (nodeLimit >= 1) {
            // Fill every free slot, oldest first, not just one, since a live node_limit increase adds several slots that no
            // completion will hand to the backlog. tryAcquire against the live limit stops the loop, and the count cap is
            // only a backstop.
            int admitted = 0;
            while (admitted < nodeLimit
                && queueService.drainNode(groupId, bucketKey, () -> acquireNodePermit(groupId, bucketKey, nodeLimit))) {
                admitted++;
            }
        } else {
            final int released = queueService.releaseAllUntracked(groupId, bucketKey);
            if (released > 0) {
                logger.info(
                    "Released {} queued request(s) for workload group [{}]: workload group deleted or no node limit applies.",
                    released,
                    groupId
                );
            }
        }
    }

    // queueFull: the group queues, but its queue had no room for this request (never true in MONITOR, which never parks).
    private void onThrottleBreach(ThrottlePlan plan, boolean sharedUnavailable, boolean queueFull, WorkloadGroupTask task) {
        if (plan.workloadGroup().getResiliencyMode() == MutableWorkloadGroupFragment.ResiliencyMode.MONITOR) {
            if (logger.isDebugEnabled()) {
                logger.debug("Request would be throttled (monitor mode, not rejected): {}.", throttleDescription(plan, sharedUnavailable));
            }
            recordThrottleStat(plan.workloadGroup().get_id(), true);
            task.setThrottleCounted(true);
            return;
        }
        recordThrottleStat(plan.workloadGroup().get_id(), false);
        final String queueSuffix = queueFull ? ", and its request queue is full" : "";
        throw new OpenSearchRejectedExecutionException(
            "Request throttled: " + throttleDescription(plan, sharedUnavailable) + queueSuffix + "."
        );
    }

    private static String throttleDescription(ThrottlePlan plan, boolean sharedUnavailable) {
        String target = "workload group [" + plan.workloadGroup().getName() + "]";
        if (WorkloadGroupThrottleSettings.GROUP_SCOPE.equals(plan.by()) == false) {
            target += " for " + plan.by() + " [" + plan.byValue() + "]";
        }
        // A breach means every configured tier is exhausted, so name each one; an unavailable shared tier was not checked.
        if (sharedUnavailable) {
            String sharedUnchecked = "could not check its shared limit of "
                + plan.sharedLimit()
                + " concurrent requests (cluster-wide throttle unavailable)";
            return plan.nodeLimit() > 0
                ? target + " reached its per-node limit of " + plan.nodeLimit() + " concurrent requests and " + sharedUnchecked
                : target + " " + sharedUnchecked;
        } else if (plan.nodeLimit() > 0 && plan.sharedLimit() > 0) {
            return target
                + " reached its per-node limit of "
                + plan.nodeLimit()
                + " and shared limit of "
                + plan.sharedLimit()
                + " concurrent requests";
        } else if (plan.nodeLimit() > 0) {
            return target + " reached its per-node limit of " + plan.nodeLimit() + " concurrent requests";
        }
        return target + " reached its shared limit of " + plan.sharedLimit() + " concurrent requests";
    }

    private ThrottlePlan resolveThrottlePlan(String workloadGroupId, String principal) {
        if (workloadManagementSettings.getWlmMode() != WlmMode.ENABLED) {
            return null;
        }
        if (workloadGroupId == null || workloadGroupId.equals(WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get())) {
            return null;
        }
        WorkloadGroup workloadGroup = getWorkloadGroupById(workloadGroupId);
        if (workloadGroup == null) {
            return null;
        }
        Settings throttling = workloadGroup.getMutableWorkloadGroupFragment().getThrottling();
        if (throttling == null || throttling.isEmpty()) {
            return null;
        }
        int nodeLimit = WorkloadGroupThrottleSettings.NODE_LIMIT.get(throttling);
        int sharedLimit = WorkloadGroupThrottleSettings.SHARED_LIMIT.get(throttling);
        // With no eligible owner, no node counts shared_limit: treat it as unset, so node_limit alone decides.
        final WorkloadGroupSharedThrottleService sharedService = sharedThrottleService;
        if (sharedLimit >= 1 && sharedService != null && sharedService.hasEligibleOwner() == false) {
            sharedLimit = WorkloadGroupThrottleSettings.UNSET_LIMIT;
        }
        if (nodeLimit < 1 && sharedLimit < 1) {
            return null;
        }
        String by = WorkloadGroupThrottleSettings.getEffectiveBy(throttling);
        String byValue = resolveThrottleByValue(by, principal);
        if (byValue == null) {
            return null;
        }
        String bucketKey = workloadGroupId + BUCKET_KEY_DELIMITER + by + BUCKET_KEY_DELIMITER + byValue;
        int queueSizePerBucket = queueSizePerBucketByGroup.getOrDefault(workloadGroupId, 0);
        return new ThrottlePlan(workloadGroup, bucketKey, by, byValue, nodeLimit, sharedLimit, queueSizePerBucket);
    }

    // The queue.size_per_bucket of each group that queues, by group id. A group whose size is 0 is left out.
    private static Map<String, Integer> queueSizesByGroup(Iterable<WorkloadGroup> workloadGroups) {
        Map<String, Integer> sizes = new HashMap<>();
        for (WorkloadGroup workloadGroup : workloadGroups) {
            int size = queueSizePerBucket(workloadGroup.getMutableWorkloadGroupFragment().getQueue());
            if (size > 0) {
                sizes.put(workloadGroup.get_id(), size);
            }
        }
        return sizes;
    }

    // queue.size_per_bucket, or 0 (queueing disabled, reject immediately) when unset or unreadable. A config this node
    // considers invalid was accepted leniently on deserialization, and it must disable queueing, not throttling.
    private static int queueSizePerBucket(Settings queue) {
        if (queue == null || queue.isEmpty()) {
            return 0;
        }
        try {
            WorkloadGroupQueueSettings.validate(queue);
            return WorkloadGroupQueueSettings.SIZE_PER_BUCKET.get(queue);
        } catch (IllegalArgumentException e) {
            return 0;
        }
    }

    private record ThrottlePlan(WorkloadGroup workloadGroup, String bucketKey, String by, String byValue, int nodeLimit, int sharedLimit,
        int queueSizePerBucket) {
    }

    /**
     * Bumps {@code total_would_throttle} ({@code wouldThrottleOnly == true}, MONITOR observed) or {@code total_throttled}
     * (actual rejection). Swallows stats failures so they can't mask the request's outcome, and uses the raw state map so a
     * not-yet-registered group isn't misattributed to DEFAULT.
     */
    private void recordThrottleStat(String workloadGroupId, boolean wouldThrottleOnly) {
        try {
            WorkloadGroupState workloadGroupState = workloadGroupsStateAccessor.getWorkloadGroupStateMap().get(workloadGroupId);
            if (workloadGroupState != null) {
                if (wouldThrottleOnly) {
                    workloadGroupState.totalWouldThrottle.inc();
                } else {
                    workloadGroupState.totalThrottled.inc();
                }
            }
        } catch (Exception statsException) {
            logger.warn("Failed to record throttle stat for workload group [" + workloadGroupId + "]", statsException);
        }
    }

    /**
     * Resolves the bucket key value: {@link WorkloadGroupThrottleSettings#GROUP_SCOPE} for whole-group throttling, else the
     * principal's {@code username}/{@code role} value. When a principal carries several values for the subfield (a user in
     * many roles), the lexicographically smallest is chosen so the same caller lands in a stable bucket.
     *
     * @return the bucket dimension value, or {@code null} to fail open when the principal has no usable value
     */
    private String resolveThrottleByValue(String by, String principal) {
        if (WorkloadGroupThrottleSettings.GROUP_SCOPE.equals(by)) {
            return WorkloadGroupThrottleSettings.GROUP_SCOPE;
        }
        if (principal == null || principal.isEmpty()) {
            return null;
        }
        // Trim the token, not the value: trimming past the delimiter would fold "username|alice " into alice's bucket.
        String subfieldPrefix = by + WorkloadGroupTask.WORKLOAD_GROUP_PRINCIPAL_SUBFIELD_DELIMITER;
        String selected = null;
        for (String token : principal.split(WorkloadGroupTask.WORKLOAD_GROUP_PRINCIPAL_VALUE_DELIMITER)) {
            String trimmed = token.trim();
            if (trimmed.startsWith(subfieldPrefix)) {
                String value = trimmed.substring(subfieldPrefix.length());
                if (value.isEmpty() == false && (selected == null || value.compareTo(selected) < 0)) {
                    selected = value;
                }
            }
        }
        return selected;
    }

    private double getNormalisedRejectionThreshold(double limit, ResourceType resourceType) {
        if (resourceType == ResourceType.CPU) {
            return limit * workloadManagementSettings.getNodeLevelCpuRejectionThreshold();
        } else if (resourceType == ResourceType.MEMORY) {
            return limit * workloadManagementSettings.getNodeLevelMemoryRejectionThreshold();
        }
        throw new IllegalArgumentException(resourceType + " is not supported in WLM yet");
    }

    public Set<WorkloadGroup> getActiveWorkloadGroups() {
        return activeWorkloadGroups;
    }

    // Package-private so tests can set a group's recorded usage.
    WorkloadGroupsStateAccessor getWorkloadGroupsStateAccessor() {
        return workloadGroupsStateAccessor;
    }

    /**
     * Returns the workload group with the given ID, or null if not found.
     * @param workloadGroupId the workload group identifier
     * @return the WorkloadGroup or null
     */
    public WorkloadGroup getWorkloadGroupById(String workloadGroupId) {
        return clusterService.state().metadata().workloadGroups().get(workloadGroupId);
    }

    /**
     * Whether {@code workloadGroupId} names a workload group whose resource limits can reject a search: it exists and is
     * not in MONITOR mode. Backs {@link ResourceLimitAdmissionPolicy#appliesTo}.
     */
    public boolean enforcesResourceLimits(String workloadGroupId) {
        WorkloadGroup workloadGroup = getNonDefaultWorkloadGroup(workloadGroupId);
        return workloadGroup != null && workloadGroup.getResiliencyMode() != MutableWorkloadGroupFragment.ResiliencyMode.MONITOR;
    }

    /**
     * Whether {@code workloadGroupId} names a workload group that configures throttling. Backs
     * {@link ThrottleAdmissionPolicy#appliesTo}; keep in step with the first checks of {@code resolveThrottlePlan}.
     */
    public boolean configuresThrottling(String workloadGroupId) {
        WorkloadGroup workloadGroup = getNonDefaultWorkloadGroup(workloadGroupId);
        Settings throttling = workloadGroup == null ? null : workloadGroup.getMutableWorkloadGroupFragment().getThrottling();
        return throttling != null && throttling.isEmpty() == false;
    }

    private WorkloadGroup getNonDefaultWorkloadGroup(String workloadGroupId) {
        if (workloadGroupId == null || workloadGroupId.equals(WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get())) {
            return null;
        }
        return getWorkloadGroupById(workloadGroupId);
    }

    /**
     * Returns the workload group attached to the calling thread context, or null if the current
     * request does not map to a workload group (no header set, or the referenced group does not
     * exist).
     */
    public WorkloadGroup getCurrentWorkloadGroup() {
        String workloadGroupId = threadPool.getThreadContext().getHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER);
        if (workloadGroupId == null) {
            return null;
        }
        return getWorkloadGroupById(workloadGroupId);
    }

    public Set<WorkloadGroup> getDeletedWorkloadGroups() {
        return deletedWorkloadGroups;
    }

    /**
     * This method determines whether the task should be accounted by SBP if both features co-exist
     * @param t WorkloadGroupTask
     * @return whether or not SBP handle it
     */
    public boolean shouldSBPHandle(Task t) {
        WorkloadGroupTask task = (WorkloadGroupTask) t;
        boolean isInvalidWorkloadGroupTask = true;
        if (task.isWorkloadGroupSet() && !WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get().equals(task.getWorkloadGroupId())) {
            isInvalidWorkloadGroupTask = activeWorkloadGroups.stream()
                .noneMatch(workloadGroup -> workloadGroup.get_id().equals(task.getWorkloadGroupId()));
        }
        return workloadManagementSettings.getWlmMode() != WlmMode.ENABLED || isInvalidWorkloadGroupTask;
    }

    @Override
    public void onTaskCompleted(Task task) {
        if (!(task instanceof WorkloadGroupTask workloadGroupTask) || !workloadGroupTask.isWorkloadGroupSet()) {
            return;
        }
        // A task refused by search admission never ran, so it is not a completion.
        if (workloadGroupTask.isAdmissionRejected()) {
            return;
        }
        String workloadGroupId = workloadGroupTask.getWorkloadGroupId();

        // set the default workloadGroupId if not existing in the active workload groups
        String finalWorkloadGroupId = workloadGroupId;
        boolean exists = activeWorkloadGroups.stream().anyMatch(workloadGroup -> workloadGroup.get_id().equals(finalWorkloadGroupId));

        if (!exists) {
            workloadGroupId = WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get();
        }

        workloadGroupsStateAccessor.getWorkloadGroupState(workloadGroupId).totalCompletions.inc();
    }
}
