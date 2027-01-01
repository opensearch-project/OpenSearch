/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.opensearch.Version;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.search.SearchAction;
import org.opensearch.action.search.SearchExecutionGate;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchScrollAction;
import org.opensearch.action.search.SearchScrollRequest;
import org.opensearch.action.search.SearchTask;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.metadata.WorkloadGroup;
import org.opensearch.cluster.metadata.WorkloadGroupMetadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodeRole;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.OpenSearchExecutors;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.search.backpressure.trackers.NodeDuressTrackers;
import org.opensearch.search.builder.PointInTimeBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.tasks.Task;
import org.opensearch.tasks.TaskManager;
import org.opensearch.test.MockLogAppender;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.VersionUtils;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;
import org.opensearch.wlm.cancellation.TaskSelectionStrategy;
import org.opensearch.wlm.cancellation.WorkloadGroupTaskCancellationService;
import org.opensearch.wlm.stats.WorkloadGroupState;
import org.opensearch.wlm.tracker.WorkloadGroupResourceUsageTrackerService;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.IntPredicate;
import java.util.function.Supplier;

import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import static org.opensearch.wlm.SharedThrottleTestPermits.clusterState;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.deniedMarker;
import static org.opensearch.wlm.WorkloadGroupSharedThrottleService.unavailableMarker;
import static org.opensearch.wlm.tracker.ResourceUsageCalculatorTests.createMockTaskWithResourceStats;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class WorkloadGroupServiceTests extends OpenSearchTestCase {
    public static final String WORKLOAD_GROUP_ID = "workloadGroupId1";
    private WorkloadGroupService workloadGroupService;
    private WorkloadGroupTaskCancellationService mockCancellationService;
    private ClusterService mockClusterService;
    private ThreadPool mockThreadPool;
    private WorkloadManagementSettings mockWorkloadManagementSettings;
    private Scheduler.Cancellable mockScheduledFuture;
    private Map<String, WorkloadGroupState> mockWorkloadGroupStateMap;
    NodeDuressTrackers mockNodeDuressTrackers;
    WorkloadGroupsStateAccessor mockWorkloadGroupsStateAccessor;

    public void setUp() throws Exception {
        super.setUp();
        mockClusterService = Mockito.mock(ClusterService.class);
        mockThreadPool = Mockito.mock(ThreadPool.class);
        // The queue wraps queued listeners to restore the caller's thread context, so the mock needs a real one.
        when(mockThreadPool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        // A config change that releases queued searches submits that release to GENERIC.
        when(mockThreadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(OpenSearchExecutors.newDirectExecutorService());
        mockScheduledFuture = Mockito.mock(Scheduler.Cancellable.class);
        mockWorkloadManagementSettings = Mockito.mock(WorkloadManagementSettings.class);
        mockWorkloadGroupStateMap = new HashMap<>();
        mockNodeDuressTrackers = Mockito.mock(NodeDuressTrackers.class);
        mockCancellationService = Mockito.mock(TestWorkloadGroupCancellationService.class);
        mockWorkloadGroupsStateAccessor = new WorkloadGroupsStateAccessor();
        when(mockNodeDuressTrackers.isNodeInDuress()).thenReturn(false);

        workloadGroupService = new WorkloadGroupService(
            mockCancellationService,
            mockClusterService,
            mockThreadPool,
            mockWorkloadManagementSettings,
            mockNodeDuressTrackers,
            mockWorkloadGroupsStateAccessor,
            new HashSet<>(),
            new HashSet<>()
        );
    }

    public void tearDown() throws Exception {
        super.tearDown();
        mockThreadPool.shutdown();
    }

    public void testInitialGroupsSetTheAdmissionFlags() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        WorkloadGroupService service = new WorkloadGroupService(
            mockCancellationService,
            mockClusterService,
            mockThreadPool,
            mockWorkloadManagementSettings,
            mockNodeDuressTrackers,
            mockWorkloadGroupsStateAccessor,
            new HashSet<>(Set.of(throttledGroup("wg-1", Settings.builder().put("node_limit", 1).build()))),
            new HashSet<>()
        );
        // Without waiting for a cluster state to be applied.
        assertTrue(service.isThrottlingActive());
        assertTrue(service.isResourceLimitCheckActive());
    }

    public void testIsThrottlingActiveFollowsGroupThrottlingAndWlmMode() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        assertFalse("no cluster state applied yet", workloadGroupService.isThrottlingActive());

        WorkloadGroup unthrottled = throttledGroup("wg-1", Settings.EMPTY);
        WorkloadGroup throttled = throttledGroup("wg-1", Settings.builder().put("node_limit", 1).build());
        applyWorkloadGroups(Map.of(), Map.of("wg-1", unthrottled));
        assertFalse("no group configures throttling", workloadGroupService.isThrottlingActive());

        applyWorkloadGroups(Map.of("wg-1", unthrottled), Map.of("wg-1", throttled));
        assertTrue(workloadGroupService.isThrottlingActive());
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.MONITOR_ONLY);
        assertFalse("throttling only applies in enabled mode", workloadGroupService.isThrottlingActive());
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.DISABLED);
        assertFalse(workloadGroupService.isThrottlingActive());
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        assertTrue(workloadGroupService.isThrottlingActive());

        applyWorkloadGroups(Map.of("wg-1", throttled), Map.of());
        assertFalse("the throttled group was deleted", workloadGroupService.isThrottlingActive());
    }

    public void testIsResourceLimitCheckActiveFollowsWorkloadGroupsAndWlmMode() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        assertFalse("no cluster state applied yet", workloadGroupService.isResourceLimitCheckActive());

        WorkloadGroup unthrottled = throttledGroup("wg-1", Settings.EMPTY);
        applyWorkloadGroups(Map.of(), Map.of("wg-1", unthrottled));
        assertTrue("a group without throttling can still reject on resource limits", workloadGroupService.isResourceLimitCheckActive());
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.MONITOR_ONLY);
        assertFalse("rejection only applies in enabled mode", workloadGroupService.isResourceLimitCheckActive());
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.DISABLED);
        assertFalse(workloadGroupService.isResourceLimitCheckActive());
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        assertTrue(workloadGroupService.isResourceLimitCheckActive());

        applyWorkloadGroups(Map.of("wg-1", unthrottled), Map.of());
        assertFalse("the last group was deleted", workloadGroupService.isResourceLimitCheckActive());
    }

    private void applyWorkloadGroups(Map<String, WorkloadGroup> previous, Map<String, WorkloadGroup> current) {
        applyWorkloadGroups(previous, current, Set.of(WorkloadGroupMetadata.TYPE));
    }

    // changedCustomMetadataTypes is what the event reports as changed, normally the workload group metadata type.
    private void applyWorkloadGroups(
        Map<String, WorkloadGroup> previous,
        Map<String, WorkloadGroup> current,
        Set<String> changedCustomMetadataTypes
    ) {
        ClusterChangedEvent event = Mockito.mock(ClusterChangedEvent.class);
        ClusterState previousState = Mockito.mock(ClusterState.class);
        ClusterState currentState = Mockito.mock(ClusterState.class);
        Metadata previousMetadata = Mockito.mock(Metadata.class);
        Metadata currentMetadata = Mockito.mock(Metadata.class);
        when(event.previousState()).thenReturn(previousState);
        when(event.state()).thenReturn(currentState);
        when(previousState.metadata()).thenReturn(previousMetadata);
        when(currentState.metadata()).thenReturn(currentMetadata);
        when(previousMetadata.workloadGroups()).thenReturn(previous);
        when(currentMetadata.workloadGroups()).thenReturn(current);
        when(event.changedCustomMetadataSet()).thenReturn(changedCustomMetadataTypes);
        // ClusterApplierService makes the new state visible before it calls listeners, so the queue sweep reads it.
        ClusterState liveState = mockClusterService.state();
        if (liveState == null) {
            liveState = Mockito.mock(ClusterState.class);
            when(mockClusterService.state()).thenReturn(liveState);
        }
        Metadata liveMetadata = liveState.metadata();
        if (liveMetadata == null) {
            liveMetadata = Mockito.mock(Metadata.class);
            when(liveState.metadata()).thenReturn(liveMetadata);
        }
        when(liveMetadata.workloadGroups()).thenReturn(current);
        workloadGroupService.clusterChanged(event);
    }

    public void testClusterChanged() {
        ClusterChangedEvent mockClusterChangedEvent = Mockito.mock(ClusterChangedEvent.class);
        ClusterState mockPreviousClusterState = Mockito.mock(ClusterState.class);
        ClusterState mockClusterState = Mockito.mock(ClusterState.class);
        Metadata mockPreviousMetadata = Mockito.mock(Metadata.class);
        Metadata mockMetadata = Mockito.mock(Metadata.class);
        WorkloadGroup addedWorkloadGroup = new WorkloadGroup(
            "addedWorkloadGroup",
            "4242",
            new MutableWorkloadGroupFragment(MutableWorkloadGroupFragment.ResiliencyMode.ENFORCED, Map.of(ResourceType.MEMORY, 0.5)),
            1L
        );
        WorkloadGroup deletedWorkloadGroup = new WorkloadGroup(
            "deletedWorkloadGroup",
            "4241",
            new MutableWorkloadGroupFragment(MutableWorkloadGroupFragment.ResiliencyMode.ENFORCED, Map.of(ResourceType.MEMORY, 0.5)),
            1L
        );
        Map<String, WorkloadGroup> previousWorkloadGroups = new HashMap<>();
        previousWorkloadGroups.put("4242", addedWorkloadGroup);
        Map<String, WorkloadGroup> currentWorkloadGroups = new HashMap<>();
        currentWorkloadGroups.put("4241", deletedWorkloadGroup);

        when(mockClusterChangedEvent.previousState()).thenReturn(mockPreviousClusterState);
        when(mockClusterChangedEvent.state()).thenReturn(mockClusterState);
        when(mockPreviousClusterState.metadata()).thenReturn(mockPreviousMetadata);
        when(mockClusterState.metadata()).thenReturn(mockMetadata);
        when(mockPreviousMetadata.workloadGroups()).thenReturn(previousWorkloadGroups);
        when(mockMetadata.workloadGroups()).thenReturn(currentWorkloadGroups);
        when(mockClusterChangedEvent.changedCustomMetadataSet()).thenReturn(Set.of(WorkloadGroupMetadata.TYPE));
        workloadGroupService.clusterChanged(mockClusterChangedEvent);

        Set<WorkloadGroup> currentWorkloadGroupsExpected = Set.of(currentWorkloadGroups.get("4241"));
        Set<WorkloadGroup> previousWorkloadGroupsExpected = Set.of(previousWorkloadGroups.get("4242"));

        assertEquals(currentWorkloadGroupsExpected, workloadGroupService.getActiveWorkloadGroups());
        assertEquals(previousWorkloadGroupsExpected, workloadGroupService.getDeletedWorkloadGroups());
    }

    public void testClusterChangeThatLeavesWorkloadGroupMetadataAloneIsIgnored() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        WorkloadGroup throttled = throttledGroup("wg-1", Settings.builder().put("node_limit", 1).build());

        applyWorkloadGroups(Map.of(), Map.of("wg-1", throttled), Set.of());

        assertFalse(workloadGroupService.isThrottlingActive());
    }

    public void testDoStart_SchedulesTask() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        when(mockWorkloadManagementSettings.getWorkloadGroupServiceRunInterval()).thenReturn(TimeValue.timeValueSeconds(1));
        workloadGroupService.doStart();
        Mockito.verify(mockThreadPool).scheduleWithFixedDelay(any(Runnable.class), any(TimeValue.class), eq(ThreadPool.Names.GENERIC));
    }

    public void testDoStop_CancelsScheduledTask() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        when(mockThreadPool.scheduleWithFixedDelay(any(), any(), any())).thenReturn(mockScheduledFuture);
        workloadGroupService.doStart();
        workloadGroupService.doStop();
        Mockito.verify(mockScheduledFuture).cancel();
    }

    public void testDoRun_WhenModeEnabled() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        when(mockNodeDuressTrackers.isNodeInDuress()).thenReturn(true);
        // Call the method
        workloadGroupService.doRun();

        // Verify that refreshWorkloadGroups was called

        // Verify that cancelTasks was called with a BooleanSupplier
        ArgumentCaptor<BooleanSupplier> booleanSupplierCaptor = ArgumentCaptor.forClass(BooleanSupplier.class);
        Mockito.verify(mockCancellationService).cancelTasks(booleanSupplierCaptor.capture(), any(), any());

        // Assert the behavior of the BooleanSupplier
        BooleanSupplier capturedSupplier = booleanSupplierCaptor.getValue();
        assertTrue(capturedSupplier.getAsBoolean());

    }

    public void testDoRun_WhenModeDisabled() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.DISABLED);
        when(mockNodeDuressTrackers.isNodeInDuress()).thenReturn(false);
        workloadGroupService.doRun();
        // Verify that refreshWorkloadGroups was called

        Mockito.verify(mockCancellationService, never()).cancelTasks(any(), any(), any());

    }

    public void testRejectIfNeeded_whenWorkloadGroupIdIsNullOrDefaultOne() {
        WorkloadGroup testWorkloadGroup = new WorkloadGroup(
            "testWorkloadGroup",
            "workloadGroupId1",
            new MutableWorkloadGroupFragment(MutableWorkloadGroupFragment.ResiliencyMode.ENFORCED, Map.of(ResourceType.CPU, 0.10)),
            1L
        );
        Set<WorkloadGroup> activeWorkloadGroups = new HashSet<>() {
            {
                add(testWorkloadGroup);
            }
        };
        mockWorkloadGroupStateMap = new HashMap<>();
        mockWorkloadGroupsStateAccessor = new WorkloadGroupsStateAccessor(mockWorkloadGroupStateMap);
        mockWorkloadGroupStateMap.put("workloadGroupId1", new WorkloadGroupState());

        Map<String, WorkloadGroupState> spyMap = spy(mockWorkloadGroupStateMap);

        workloadGroupService = new WorkloadGroupService(
            mockCancellationService,
            mockClusterService,
            mockThreadPool,
            mockWorkloadManagementSettings,
            mockNodeDuressTrackers,
            mockWorkloadGroupsStateAccessor,
            activeWorkloadGroups,
            new HashSet<>()
        );
        workloadGroupService.rejectIfNeeded(null);

        verify(spyMap, never()).get(any());

        workloadGroupService.rejectIfNeeded(WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get());
        verify(spyMap, never()).get(any());
    }

    public void testRejectIfNeeded_whenSoftModeWorkloadGroupIsContendedAndNodeInDuress() {
        Set<WorkloadGroup> activeWorkloadGroups = getActiveWorkloadGroups(
            "testWorkloadGroup",
            WORKLOAD_GROUP_ID,
            MutableWorkloadGroupFragment.ResiliencyMode.SOFT,
            Map.of(ResourceType.CPU, 0.10)
        );
        mockWorkloadGroupStateMap = new HashMap<>();
        mockWorkloadGroupStateMap.put("workloadGroupId1", new WorkloadGroupState());
        WorkloadGroupState state = new WorkloadGroupState();
        WorkloadGroupState.ResourceTypeState cpuResourceState = new WorkloadGroupState.ResourceTypeState(ResourceType.CPU);
        cpuResourceState.setLastRecordedUsage(0.10);
        state.getResourceState().put(ResourceType.CPU, cpuResourceState);
        WorkloadGroupState spyState = spy(state);
        mockWorkloadGroupStateMap.put(WORKLOAD_GROUP_ID, spyState);

        mockWorkloadGroupsStateAccessor = new WorkloadGroupsStateAccessor(mockWorkloadGroupStateMap);

        workloadGroupService = new WorkloadGroupService(
            mockCancellationService,
            mockClusterService,
            mockThreadPool,
            mockWorkloadManagementSettings,
            mockNodeDuressTrackers,
            mockWorkloadGroupsStateAccessor,
            activeWorkloadGroups,
            new HashSet<>()
        );
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        when(mockNodeDuressTrackers.isNodeInDuress()).thenReturn(true);
        assertThrows(OpenSearchRejectedExecutionException.class, () -> workloadGroupService.rejectIfNeeded("workloadGroupId1"));
    }

    public void testRejectIfNeeded_whenWorkloadGroupIsSoftMode() {
        Set<WorkloadGroup> activeWorkloadGroups = getActiveWorkloadGroups(
            "testWorkloadGroup",
            WORKLOAD_GROUP_ID,
            MutableWorkloadGroupFragment.ResiliencyMode.SOFT,
            Map.of(ResourceType.CPU, 0.10)
        );
        mockWorkloadGroupStateMap = new HashMap<>();
        WorkloadGroupState spyState = spy(new WorkloadGroupState());
        mockWorkloadGroupStateMap.put("workloadGroupId1", spyState);

        mockWorkloadGroupsStateAccessor = new WorkloadGroupsStateAccessor(mockWorkloadGroupStateMap);

        workloadGroupService = new WorkloadGroupService(
            mockCancellationService,
            mockClusterService,
            mockThreadPool,
            mockWorkloadManagementSettings,
            mockNodeDuressTrackers,
            mockWorkloadGroupsStateAccessor,
            activeWorkloadGroups,
            new HashSet<>()
        );
        workloadGroupService.rejectIfNeeded("workloadGroupId1");

        verify(spyState, never()).getResourceState();
    }

    public void testRejectIfNeeded_whenWorkloadGroupIsMonitorMode() {
        Set<WorkloadGroup> activeWorkloadGroups = getActiveWorkloadGroups(
            "testWorkloadGroup",
            WORKLOAD_GROUP_ID,
            MutableWorkloadGroupFragment.ResiliencyMode.MONITOR,
            Map.of(ResourceType.CPU, 0.10)
        );
        mockWorkloadGroupStateMap = new HashMap<>();
        WorkloadGroupState workloadGroupState = new WorkloadGroupState();
        workloadGroupState.getResourceState().get(ResourceType.CPU).setLastRecordedUsage(0.18);
        mockWorkloadGroupStateMap.put(WORKLOAD_GROUP_ID, workloadGroupState);
        mockWorkloadGroupsStateAccessor = new WorkloadGroupsStateAccessor(mockWorkloadGroupStateMap);

        workloadGroupService = new WorkloadGroupService(
            mockCancellationService,
            mockClusterService,
            mockThreadPool,
            mockWorkloadManagementSettings,
            mockNodeDuressTrackers,
            mockWorkloadGroupsStateAccessor,
            activeWorkloadGroups,
            new HashSet<>()
        );
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        when(mockWorkloadManagementSettings.getNodeLevelCpuRejectionThreshold()).thenReturn(0.8);
        when(mockNodeDuressTrackers.isNodeInDuress()).thenReturn(true);

        workloadGroupService.rejectIfNeeded(WORKLOAD_GROUP_ID);

        assertEquals(0, workloadGroupState.getResourceState().get(ResourceType.CPU).rejections.count());
        assertEquals(0, workloadGroupState.totalRejections.count());
    }

    public void testRejectIfNeeded_whenWorkloadGroupIsAbsentFromActiveWorkloadGroups() {
        Set<WorkloadGroup> activeWorkloadGroups = getActiveWorkloadGroups(
            "otherWorkloadGroup",
            "otherWorkloadGroupId",
            MutableWorkloadGroupFragment.ResiliencyMode.ENFORCED,
            Map.of(ResourceType.CPU, 0.10)
        );
        mockWorkloadGroupStateMap = new HashMap<>();
        WorkloadGroupState workloadGroupState = new WorkloadGroupState();
        workloadGroupState.getResourceState().get(ResourceType.CPU).setLastRecordedUsage(0.18);
        mockWorkloadGroupStateMap.put(WORKLOAD_GROUP_ID, workloadGroupState);
        mockWorkloadGroupsStateAccessor = new WorkloadGroupsStateAccessor(mockWorkloadGroupStateMap);

        workloadGroupService = new WorkloadGroupService(
            mockCancellationService,
            mockClusterService,
            mockThreadPool,
            mockWorkloadManagementSettings,
            mockNodeDuressTrackers,
            mockWorkloadGroupsStateAccessor,
            activeWorkloadGroups,
            new HashSet<>()
        );
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);

        workloadGroupService.rejectIfNeeded(WORKLOAD_GROUP_ID);

        assertEquals(0, workloadGroupState.getResourceState().get(ResourceType.CPU).rejections.count());
        assertEquals(0, workloadGroupState.totalRejections.count());
    }

    public void testRejectIfNeeded_whenWorkloadGroupIsEnforcedMode_andNotBreaching() {
        WorkloadGroup testWorkloadGroup = getWorkloadGroup(
            "testWorkloadGroup",
            "workloadGroupId1",
            MutableWorkloadGroupFragment.ResiliencyMode.ENFORCED,
            Map.of(ResourceType.CPU, 0.10)
        );
        WorkloadGroup spuWorkloadGroup = spy(testWorkloadGroup);
        Set<WorkloadGroup> activeWorkloadGroups = new HashSet<>() {
            {
                add(spuWorkloadGroup);
            }
        };
        mockWorkloadGroupStateMap = new HashMap<>();
        WorkloadGroupState workloadGroupState = new WorkloadGroupState();
        workloadGroupState.getResourceState().get(ResourceType.CPU).setLastRecordedUsage(0.05);

        mockWorkloadGroupStateMap.put("workloadGroupId1", workloadGroupState);

        mockWorkloadGroupsStateAccessor = new WorkloadGroupsStateAccessor(mockWorkloadGroupStateMap);

        workloadGroupService = new WorkloadGroupService(
            mockCancellationService,
            mockClusterService,
            mockThreadPool,
            mockWorkloadManagementSettings,
            mockNodeDuressTrackers,
            mockWorkloadGroupsStateAccessor,
            activeWorkloadGroups,
            new HashSet<>()
        );
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        when(mockWorkloadManagementSettings.getNodeLevelCpuRejectionThreshold()).thenReturn(0.8);
        workloadGroupService.rejectIfNeeded("workloadGroupId1");

        // verify the check to compare the current usage and limit
        // this should happen 3 times => 2 to check whether the resource limit has the TRACKED resource type and 1 to get the value
        verify(spuWorkloadGroup, times(3)).getResourceLimits();
        assertEquals(0, workloadGroupState.getResourceState().get(ResourceType.CPU).rejections.count());
        assertEquals(0, workloadGroupState.totalRejections.count());
    }

    public void testRejectIfNeeded_whenWorkloadGroupIsEnforcedMode_andBreaching() {
        WorkloadGroup testWorkloadGroup = new WorkloadGroup(
            "testWorkloadGroup",
            "workloadGroupId1",
            new MutableWorkloadGroupFragment(
                MutableWorkloadGroupFragment.ResiliencyMode.ENFORCED,
                Map.of(ResourceType.CPU, 0.10, ResourceType.MEMORY, 0.10)
            ),
            1L
        );
        WorkloadGroup spuWorkloadGroup = spy(testWorkloadGroup);
        Set<WorkloadGroup> activeWorkloadGroups = new HashSet<>() {
            {
                add(spuWorkloadGroup);
            }
        };
        mockWorkloadGroupStateMap = new HashMap<>();
        WorkloadGroupState workloadGroupState = new WorkloadGroupState();
        workloadGroupState.getResourceState().get(ResourceType.CPU).setLastRecordedUsage(0.18);
        workloadGroupState.getResourceState().get(ResourceType.MEMORY).setLastRecordedUsage(0.18);
        WorkloadGroupState spyState = spy(workloadGroupState);

        mockWorkloadGroupsStateAccessor = new WorkloadGroupsStateAccessor(mockWorkloadGroupStateMap);

        mockWorkloadGroupStateMap.put("workloadGroupId1", spyState);

        workloadGroupService = new WorkloadGroupService(
            mockCancellationService,
            mockClusterService,
            mockThreadPool,
            mockWorkloadManagementSettings,
            mockNodeDuressTrackers,
            mockWorkloadGroupsStateAccessor,
            activeWorkloadGroups,
            new HashSet<>()
        );
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        assertThrows(OpenSearchRejectedExecutionException.class, () -> workloadGroupService.rejectIfNeeded("workloadGroupId1"));

        // verify the check to compare the current usage and limit
        // this should happen 3 times => 1 to check whether the resource limit has the TRACKED resource type and 1 to get the value
        // because it will break out of the loop since the limits are breached
        verify(spuWorkloadGroup, times(2)).getResourceLimits();
        assertEquals(
            1,
            workloadGroupState.getResourceState().get(ResourceType.CPU).rejections.count() + workloadGroupState.getResourceState()
                .get(ResourceType.MEMORY).rejections.count()
        );
        assertEquals(1, workloadGroupState.totalRejections.count());
    }

    public void testRejectIfNeeded_whenFeatureIsNotEnabled() {
        WorkloadGroup testWorkloadGroup = new WorkloadGroup(
            "testWorkloadGroup",
            "workloadGroupId1",
            new MutableWorkloadGroupFragment(MutableWorkloadGroupFragment.ResiliencyMode.ENFORCED, Map.of(ResourceType.CPU, 0.10)),
            1L
        );
        Set<WorkloadGroup> activeWorkloadGroups = new HashSet<>() {
            {
                add(testWorkloadGroup);
            }
        };
        mockWorkloadGroupStateMap = new HashMap<>();
        mockWorkloadGroupStateMap.put("workloadGroupId1", new WorkloadGroupState());

        Map<String, WorkloadGroupState> spyMap = spy(mockWorkloadGroupStateMap);

        mockWorkloadGroupsStateAccessor = new WorkloadGroupsStateAccessor(mockWorkloadGroupStateMap);

        workloadGroupService = new WorkloadGroupService(
            mockCancellationService,
            mockClusterService,
            mockThreadPool,
            mockWorkloadManagementSettings,
            mockNodeDuressTrackers,
            mockWorkloadGroupsStateAccessor,
            activeWorkloadGroups,
            new HashSet<>()
        );
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.DISABLED);

        workloadGroupService.rejectIfNeeded(testWorkloadGroup.get_id());
        verify(spyMap, never()).get(any());
    }

    public void testOnTaskCompleted() {
        Task task = new SearchTask(12, "", "", () -> "", null, null);
        mockThreadPool = new TestThreadPool("workloadGroupServiceTests");
        mockThreadPool.getThreadContext().putHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, "testId");
        WorkloadGroupState workloadGroupState = new WorkloadGroupState();
        mockWorkloadGroupStateMap.put("testId", workloadGroupState);
        mockWorkloadGroupsStateAccessor = new WorkloadGroupsStateAccessor(mockWorkloadGroupStateMap);
        workloadGroupService = new WorkloadGroupService(
            mockCancellationService,
            mockClusterService,
            mockThreadPool,
            mockWorkloadManagementSettings,
            mockNodeDuressTrackers,
            mockWorkloadGroupsStateAccessor,
            new HashSet<>() {
                {
                    add(
                        new WorkloadGroup(
                            "testWorkloadGroup",
                            "testId",
                            new MutableWorkloadGroupFragment(
                                MutableWorkloadGroupFragment.ResiliencyMode.ENFORCED,
                                Map.of(ResourceType.CPU, 0.10, ResourceType.MEMORY, 0.10)
                            ),
                            1L
                        )
                    );
                }
            },
            new HashSet<>()
        );

        ((WorkloadGroupTask) task).setWorkloadGroupId(mockThreadPool.getThreadContext());
        workloadGroupService.onTaskCompleted(task);

        assertEquals(1, workloadGroupState.totalCompletions.count());

        // A task refused by search admission never ran, so it is not a completion.
        WorkloadGroupTask rejected = new SearchTask(13, "", "", () -> "", null, null);
        rejected.setWorkloadGroupId(mockThreadPool.getThreadContext());
        rejected.markAdmissionRejected();
        workloadGroupService.onTaskCompleted(rejected);
        assertEquals(1, workloadGroupState.totalCompletions.count());

        // test non WorkloadGroupTask
        task = new Task(1, "simple", "test", "mock task", null, null);
        workloadGroupService.onTaskCompleted(task);

        // It should still be 1
        assertEquals(1, workloadGroupState.totalCompletions.count());

        mockThreadPool.shutdown();
    }

    public void testGetCurrentWorkloadGroupReturnsNullWhenHeaderMissing() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        when(mockThreadPool.getThreadContext()).thenReturn(threadContext);
        assertNull(workloadGroupService.getCurrentWorkloadGroup());
    }

    public void testGetCurrentWorkloadGroupReturnsGroupWhenPresent() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.putHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, "wg-1");
        when(mockThreadPool.getThreadContext()).thenReturn(threadContext);
        WorkloadGroup wg = new WorkloadGroup(
            "wg-1-name",
            "wg-1",
            new MutableWorkloadGroupFragment(MutableWorkloadGroupFragment.ResiliencyMode.SOFT, Map.of(ResourceType.MEMORY, 0.5)),
            1L
        );
        ClusterState clusterState = Mockito.mock(ClusterState.class);
        Metadata metadata = Mockito.mock(Metadata.class);
        when(mockClusterService.state()).thenReturn(clusterState);
        when(clusterState.metadata()).thenReturn(metadata);
        when(metadata.workloadGroups()).thenReturn(Map.of("wg-1", wg));
        assertSame(wg, workloadGroupService.getCurrentWorkloadGroup());
    }

    public void testGetCurrentWorkloadGroupReturnsNullWhenGroupMissing() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.putHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, "missing-id");
        when(mockThreadPool.getThreadContext()).thenReturn(threadContext);
        ClusterState clusterState = Mockito.mock(ClusterState.class);
        Metadata metadata = Mockito.mock(Metadata.class);
        when(mockClusterService.state()).thenReturn(clusterState);
        when(clusterState.metadata()).thenReturn(metadata);
        when(metadata.workloadGroups()).thenReturn(Collections.emptyMap());
        assertNull(workloadGroupService.getCurrentWorkloadGroup());
    }

    private void stubClusterStateWithGroup(WorkloadGroup wg) {
        ClusterState clusterState = Mockito.mock(ClusterState.class);
        Metadata metadata = Mockito.mock(Metadata.class);
        String workloadGroupId = wg.get_id();
        when(mockClusterService.state()).thenReturn(clusterState);
        when(clusterState.metadata()).thenReturn(metadata);
        when(metadata.workloadGroups()).thenReturn(Map.of(workloadGroupId, wg));
    }

    // Stubs the group and applies it as the current cluster state, so the search gate sees throttling configured and
    // admission sees the group's queue size.
    private void stubAndApplyGroup(WorkloadGroup wg) {
        stubClusterStateWithGroup(wg);
        applyWorkloadGroups(Map.of(wg.get_id(), wg), Map.of(wg.get_id(), wg));
    }

    private WorkloadGroupSharedThrottleService stubLocalSharedService(WorkloadGroup workloadGroup) {
        return stubLocalSharedService(workloadGroup, Set.of(DiscoveryNodeRole.DATA_ROLE));
    }

    // A real shared service on this node, the owner of every bucket unless localRoles leaves out the data role. It is wired
    // into the service under test as Node wires it, so a test that rebuilds that service (newDirectQueueService) does so first.
    private WorkloadGroupSharedThrottleService stubLocalSharedService(WorkloadGroup workloadGroup, Set<DiscoveryNodeRole> localRoles) {
        return stubLocalSharedService(workloadGroup, localRoles, new AtomicInteger());
    }

    // As above, counting in probes every acquire a request sends the owner itself.
    private WorkloadGroupSharedThrottleService stubLocalSharedService(WorkloadGroup workloadGroup, AtomicInteger probes) {
        return stubLocalSharedService(workloadGroup, Set.of(DiscoveryNodeRole.DATA_ROLE), probes);
    }

    private WorkloadGroupSharedThrottleService stubLocalSharedService(
        WorkloadGroup workloadGroup,
        Set<DiscoveryNodeRole> localRoles,
        AtomicInteger probes
    ) {
        stubAndApplyGroup(workloadGroup);
        DiscoveryNode localNode = node("local", localRoles, Version.CURRENT);
        when(mockClusterService.localNode()).thenReturn(localNode);
        when(mockClusterService.getSettings()).thenReturn(Settings.EMPTY);
        WorkloadGroupSharedThrottleService sharedService = new WorkloadGroupSharedThrottleService(
            mockClusterService,
            mockThreadPool,
            Mockito.mock(TransportService.class)
        ) {
            @Override
            void acquireAsync(
                String bucketKey,
                int sharedLimit,
                long coordinatorTaskId,
                boolean proceedsOnDenial,
                ActionListener<Releasable> listener
            ) {
                probes.incrementAndGet();
                super.acquireAsync(bucketKey, sharedLimit, coordinatorTaskId, proceedsOnDenial, listener);
            }
        };
        workloadGroupService.setSharedThrottleService(sharedService);
        deliverNodes(
            sharedService,
            DiscoveryNodes.EMPTY_NODES,
            DiscoveryNodes.builder().add(localNode).localNodeId(localNode.getId()).build()
        );
        return sharedService;
    }

    // Applies a membership change that leaves the workload group metadata alone. As the cluster applier does, the new nodes
    // become the applied state's nodes before the shared service's listener sees the change.
    private void deliverNodes(WorkloadGroupSharedThrottleService sharedService, DiscoveryNodes previousNodes, DiscoveryNodes nodes) {
        ClusterState applied = mockClusterService.state();
        when(applied.nodes()).thenReturn(nodes);
        sharedService.clusterChanged(new ClusterChangedEvent("test", clusterState(nodes, Map.of()), clusterState(previousNodes, Map.of())));
    }

    private static DiscoveryNode node(String id, Set<DiscoveryNodeRole> roles, Version version) {
        return new DiscoveryNode(id, id, buildNewFakeTransportAddress(), Collections.emptyMap(), roles, version);
    }

    private Releasable acquireThrottlePermitSync(WorkloadGroupTask task, BooleanSupplier parentAlreadyCounted) {
        return acquireThrottlePermitSync(workloadGroupService, task, parentAlreadyCounted);
    }

    // Admits a fresh top-level task carrying the given principal, exercising bucket resolution and the limit directly.
    private Releasable acquireThrottle(String workloadGroupId, String principal) {
        return acquireThrottle(workloadGroupService, workloadGroupId, principal);
    }

    private Releasable acquireThrottle(WorkloadGroupService service, String workloadGroupId, String principal) {
        WorkloadGroupTask task = throttleTask(workloadGroupId);
        task.setThrottlePrincipal(principal);
        return acquireThrottlePermitSync(service, task, () -> false);
    }

    private static Releasable acquireThrottlePermitSync(
        WorkloadGroupService service,
        WorkloadGroupTask task,
        BooleanSupplier parentAlreadyCounted
    ) {
        AtomicReference<Releasable> permit = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        AtomicBoolean completed = new AtomicBoolean(false);
        service.acquireThrottlePermit(task, parentAlreadyCounted, ActionListener.wrap(grantedPermit -> {
            permit.set(grantedPermit);
            completed.set(true);
        }, exception -> {
            failure.set(exception);
            completed.set(true);
        }));
        assertTrue("local-owner admission must complete inline", completed.get());
        if (failure.get() instanceof RuntimeException exception) {
            throw exception;
        }
        if (failure.get() != null) {
            throw new AssertionError(failure.get());
        }
        return permit.get();
    }

    private WorkloadGroup throttledGroup(String id, Settings throttling) {
        return throttledGroup(id, throttling, MutableWorkloadGroupFragment.ResiliencyMode.ENFORCED);
    }

    private WorkloadGroup throttledGroup(String id, Settings throttling, MutableWorkloadGroupFragment.ResiliencyMode mode) {
        return new WorkloadGroup(
            id + "-name",
            id,
            new MutableWorkloadGroupFragment(mode, Map.of(ResourceType.MEMORY, 0.5), Settings.EMPTY, throttling),
            1L
        );
    }

    private WorkloadGroup deserializedThrottledGroup(String id, Settings throttling) throws IOException {
        return deserializedThrottledGroup(id, throttling, Settings.EMPTY);
    }

    // Built without validation and read back from the wire, which accepts a config this node considers invalid.
    private WorkloadGroup deserializedThrottledGroup(String id, Settings throttling, Settings queue) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        out.writeString(id + "-name");
        out.writeString(id);
        new MutableWorkloadGroupFragment(
            MutableWorkloadGroupFragment.ResiliencyMode.ENFORCED,
            Map.of(ResourceType.MEMORY, 0.5),
            Settings.EMPTY,
            throttling,
            queue,
            false
        ).writeTo(out);
        out.writeLong(1L);

        StreamInput in = out.bytes().streamInput();
        return new WorkloadGroup(in);
    }

    public void testAcquireThrottleAdmitsNestedRequestWithoutASecondPermit() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling));

        // The outer request takes the group's only permit and is marked as counted.
        WorkloadGroupTask outer = throttleTask("wg-1");
        Releasable outerPermit = acquireThrottlePermitSync(outer, () -> false);
        assertNotNull(outerPermit);
        assertTrue("a successful acquire must mark the task as counted", outer.isThrottleCounted());

        // A nested rewrite search has a counted parent, so it's admitted without a permit (null = nothing to release).
        WorkloadGroupTask nested = throttleTask("wg-1");
        assertNull(acquireThrottlePermitSync(nested, () -> true));
        // Exempt but still marked counted, so a grandchild search doesn't take a fresh permit.
        assertTrue("an exempt request must be marked as counted, so the accounting propagates transitively", nested.isThrottleCounted());
        assertEquals(
            "an exemption is not a throttle",
            0,
            mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled()
        );

        // An independent request still hits the limit.
        WorkloadGroupTask independent = throttleTask("wg-1");
        expectThrows(OpenSearchRejectedExecutionException.class, () -> acquireThrottlePermitSync(independent, () -> false));

        outerPermit.close();
    }

    public void testAcquireThrottleChargesASearchWhoseParentWasNotCounted() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling));

        // An _msearch parent never goes through admission, so each sub-search is charged.
        WorkloadGroupTask firstSubSearch = throttleTask("wg-1");
        Releasable firstPermit = acquireThrottlePermitSync(firstSubSearch, () -> false);
        assertNotNull("the first sub-search of an _msearch must take its own permit", firstPermit);
        assertTrue(firstSubSearch.isThrottleCounted());

        WorkloadGroupTask secondSubSearch = throttleTask("wg-1");
        expectThrows(OpenSearchRejectedExecutionException.class, () -> acquireThrottlePermitSync(secondSubSearch, () -> false));
        assertFalse("a rejected request must not be marked as counted", secondSubSearch.isThrottleCounted());
        assertEquals(
            "an _msearch sub-search rejected by the limit is a real throttle",
            1,
            mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled()
        );

        firstPermit.close();
    }

    public void testAcquireThrottleExemptionIsTransitiveAcrossTwoLevelsOfNesting() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling));

        // Two levels of nesting: root A pays, and B and C ride on that one permit.
        WorkloadGroupTask rootA = throttleTask("wg-1");
        Releasable rootPermit = acquireThrottlePermitSync(rootA, () -> false);
        assertNotNull(rootPermit);
        assertTrue(rootA.isThrottleCounted());

        WorkloadGroupTask nestedB = throttleTask("wg-1");
        assertNull(acquireThrottlePermitSync(nestedB, () -> rootA.isThrottleCounted()));

        // C reads only B; if exempt B recorded nothing, C would take a fresh permit and self-reject.
        WorkloadGroupTask grandchildC = throttleTask("wg-1");
        assertNull(
            "a second level of nesting must inherit the accounting through the exempt middle task",
            acquireThrottlePermitSync(grandchildC, () -> nestedB.isThrottleCounted())
        );
        assertEquals(
            "no level of a single request's own nesting may be counted as a throttle",
            0,
            mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled()
        );

        // The accounting must not leak into unrelated requests: the group is still at its limit for anyone else.
        WorkloadGroupTask independent = throttleTask("wg-1");
        expectThrows(OpenSearchRejectedExecutionException.class, () -> acquireThrottlePermitSync(independent, () -> false));

        rootPermit.close();
    }

    private WorkloadGroupTask throttleTask(String workloadGroupId) {
        return throttleTask(workloadGroupId, 1L);
    }

    private WorkloadGroupTask throttleTask(String workloadGroupId, long taskId) {
        WorkloadGroupTask task = new WorkloadGroupTask(taskId, "transport", "Search", "test task", TaskId.EMPTY_TASK_ID, Map.of());
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.putHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, workloadGroupId);
        task.setWorkloadGroupId(threadContext);
        return task;
    }

    // --- queueing ---------------------------------------------------------------------------------------------------

    // Whole-group bucket key, as WorkloadGroupService builds it.
    private static String groupBucket(String groupId) {
        return groupId + ":group:group";
    }

    // Same as throttledGroup but with a queue bag, so a throttle denial can park instead of rejecting.
    private WorkloadGroup queueingGroup(String id, Settings throttling, Settings queue) {
        return queueingGroup(id, throttling, queue, MutableWorkloadGroupFragment.ResiliencyMode.ENFORCED);
    }

    private WorkloadGroup queueingGroup(String id, Settings throttling, Settings queue, MutableWorkloadGroupFragment.ResiliencyMode mode) {
        return new WorkloadGroup(
            id + "-name",
            id,
            new MutableWorkloadGroupFragment(mode, Map.of(ResourceType.MEMORY, 0.5), Settings.EMPTY, throttling, queue),
            1L
        );
    }

    private static Settings queueOf(int sizePerBucket) {
        return Settings.builder().put("size_per_bucket", sizePerBucket).build();
    }

    // Rebuilds the service around a real queue service the test can inspect.
    private WorkloadGroupQueueService newDirectQueueService() {
        WorkloadGroupQueueService queueService = new WorkloadGroupQueueService(mockThreadPool, mockWorkloadGroupsStateAccessor);
        useQueueService(queueService);
        return queueService;
    }

    // Rebuilds the service under test around queueService, so call it before any other setup of the service.
    private void useQueueService(WorkloadGroupQueueService queueService) {
        workloadGroupService = new WorkloadGroupService(
            mockCancellationService,
            mockClusterService,
            mockThreadPool,
            mockWorkloadManagementSettings,
            mockNodeDuressTrackers,
            mockWorkloadGroupsStateAccessor,
            new HashSet<>(),
            new HashSet<>(),
            queueService
        );
    }

    private void enqueueWaitingRequest(WorkloadGroupQueueService queueService, String groupId, String bucketKey, AtomicInteger admissions) {
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup(groupId);
        assertTrue(queueService.tryEnqueue(groupId, bucketKey, throttleTask(groupId), 10, ActionListener.wrap(permit -> {
            admissions.incrementAndGet();
            permit.close();
        }, e -> { throw new AssertionError("queue-release request failed instead of being admitted", e); })));
    }

    // Registers a request whose shared acquire is still in flight, as the shared tier does before it asks the owner.
    private void registerPendingRequest(
        WorkloadGroupQueueService queueService,
        String groupId,
        String bucketKey,
        AtomicInteger admissions
    ) {
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup(groupId);
        assertNotNull(queueService.tryRegisterPendingAcquire(groupId, bucketKey, throttleTask(groupId), ActionListener.wrap(permit -> {
            admissions.incrementAndGet();
            permit.close();
        }, e -> { throw new AssertionError("pending queue-release request failed instead of being admitted", e); })));
    }

    /** What one admission attempt produced. A parked request is neither admitted nor failed (yet). */
    private static final class Admission {
        final WorkloadGroupTask task;
        final AtomicReference<Releasable> permit = new AtomicReference<>();
        final AtomicReference<Exception> failure = new AtomicReference<>();
        final AtomicBoolean completed = new AtomicBoolean();
        final AtomicInteger completions = new AtomicInteger();

        Admission(WorkloadGroupTask task) {
            this.task = task;
        }
    }

    private Admission admitOrPark(String workloadGroupId) {
        return admitOrPark(workloadGroupId, null);
    }

    private Admission admitOrPark(String workloadGroupId, String principal) {
        WorkloadGroupTask task = throttleTask(workloadGroupId);
        task.setThrottlePrincipal(principal);
        return admitOrPark(task);
    }

    private Admission admitOrPark(WorkloadGroupTask task) {
        Admission admission = new Admission(task);
        workloadGroupService.acquireThrottlePermit(admission.task, () -> false, ActionListener.wrap(p -> {
            admission.permit.set(p);
            admission.completed.set(true);
            admission.completions.incrementAndGet();
        }, e -> {
            admission.failure.set(e);
            admission.completed.set(true);
            admission.completions.incrementAndGet();
        }));
        return admission;
    }

    public void testNodeTierBreachParksAndHandsTheCompletingPermitToTheQueue() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        stubAndApplyGroup(queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(5)));

        Admission holder = admitOrPark("wg-1");
        assertNotNull(holder.permit.get());
        Admission parked = admitOrPark("wg-1");
        assertFalse("a node-tier breach with queue room parks the request", parked.completed.get());
        assertEquals(1, queueService.waitingDepth("wg-1"));
        assertEquals("parking is not a rejection", 0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
        assertEquals("its wait has not ended yet", 0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getQueueCompletions());

        holder.permit.get().close();
        assertNotNull("the completing request's slot goes to the parked one", parked.permit.get());
        assertTrue("a handed-off admission carries the throttle charge", parked.task.isThrottleCounted());
        assertEquals(
            "the hand-off ends its wait once",
            1,
            mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getQueueCompletions()
        );
        parked.permit.get().close();
        assertNotNull("the slot is released once the queue is empty", admitOrPark("wg-1").permit.get());
    }

    public void testNodeTierQueueFullRejectsWithTheQueueFullMessage() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        stubAndApplyGroup(queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(1)));

        assertNotNull(admitOrPark("wg-1").permit.get());
        assertFalse(admitOrPark("wg-1").completed.get());
        Admission rejected = admitOrPark("wg-1");
        assertTrue(rejected.failure.get() instanceof OpenSearchRejectedExecutionException);
        assertEquals(
            "Request throttled: workload group [wg-1-name] reached its per-node limit of 1 concurrent requests, "
                + "and its request queue is full.",
            rejected.failure.get().getMessage()
        );
        assertEquals(1, queueService.waitingDepth("wg-1"));
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getQueueRejections());
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
    }

    public void testQueueSizeChangeTakesEffectWhenTheClusterStateIsApplied() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        Settings throttling = Settings.builder().put("node_limit", 1).build();
        WorkloadGroup previous = queueingGroup("wg-1", throttling, queueOf(1));
        stubAndApplyGroup(previous);
        assertNotNull(admitOrPark("wg-1").permit.get());
        assertFalse(admitOrPark("wg-1").completed.get());

        WorkloadGroup current = queueingGroup("wg-1", throttling, queueOf(2));
        stubClusterStateWithGroup(current);
        applyWorkloadGroups(Map.of("wg-1", previous), Map.of("wg-1", current));

        assertFalse("the larger queue takes a second waiter", admitOrPark("wg-1").completed.get());
        assertEquals(2, queueService.waitingDepth("wg-1"));
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getQueueRejections());
    }

    public void testIsQueuedIsTrueOnlyWhileANodeTierDeniedSearchIsParked() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        newDirectQueueService();
        stubAndApplyGroup(queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(5)));

        Admission holder = admitOrPark(throttleTask("wg-1", 1L));
        assertNotNull(holder.permit.get());
        assertFalse("a running request is not queued", workloadGroupService.isQueued("wg-1", 1L));
        Admission parked = admitOrPark(throttleTask("wg-1", 2L));
        assertFalse(parked.completed.get());
        assertTrue("a node-tier-denied search that parked is queued", workloadGroupService.isQueued("wg-1", 2L));
        assertFalse("the wrong group id is not asked", workloadGroupService.isQueued("wg-2", 2L));
        assertFalse("a task with no group id is not queued", workloadGroupService.isQueued(null, 2L));

        holder.permit.get().close();
        assertNotNull("the freed permit admits the parked request", parked.permit.get());
        assertFalse("an admitted request is no longer queued", workloadGroupService.isQueued("wg-1", 2L));
        parked.permit.get().close();
    }

    // No admission code looks at a PIT, so this pins the decision that PIT searches queue like any search.
    public void testPointInTimeSearchParksAndIsAdmittedWhenASlotFrees() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        stubAndApplyGroup(queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(5)));
        Admission holder = admitOrPark("wg-1");
        assertNotNull(holder.permit.get());

        SearchRequest pitSearch = new SearchRequest().source(
            new SearchSourceBuilder().pointInTimeBuilder(new PointInTimeBuilder("pit-id"))
        );
        GatedRequest gated = executeThroughSearchGate(searchTaskFor("wg-1", SearchAction.NAME), pitSearch);
        assertNull("a request at the limit must wait, not run", gated.running.get());
        assertNull("nor be rejected", gated.failure.get());
        assertEquals(1, queueService.waitingDepth("wg-1"));
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());

        holder.permit.get().close();
        assertNotNull("the freed slot admits the parked request", gated.running.get());
        assertTrue("it runs on the handed-off permit", gated.task.isThrottleCounted());
        assertEquals(0, queueService.waitingDepth("wg-1"));
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getQueueCompletions());
        gated.running.get().onResponse("done");
        assertEquals("done", gated.response.get());
        Admission next = admitOrPark("wg-1");
        assertNotNull("the request returned its slot when it completed", next.permit.get());
        next.permit.get().close();
    }

    // A search that waited in the queue is checked against its group's resource limits again before it runs, so it gets
    // the rejection a search arriving now would get. Each rejection frees the slot for the next waiter, checked the same way.
    public void testParkedSearchesAreRejectedWhenTheirGroupBreachesAResourceLimitBeforeTheyRun() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        stubAndApplyGroup(queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(5)));
        Admission holder = admitOrPark("wg-1");
        GatedRequest first = executeThroughSearchGate(searchTaskFor("wg-1", SearchAction.NAME), new SearchRequest());
        GatedRequest second = executeThroughSearchGate(searchTaskFor("wg-1", SearchAction.NAME), new SearchRequest());
        assertEquals("both passed the arrival check and parked", 2, queueService.waitingDepth("wg-1"));

        WorkloadGroupState state = mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1");
        state.getResourceState().get(ResourceType.MEMORY).setLastRecordedUsage(0.99);
        holder.permit.get().close();

        for (GatedRequest parked : List.of(first, second)) {
            assertNull("a parked search over the limit never runs", parked.running.get());
            assertTrue(parked.failure.get() instanceof OpenSearchRejectedExecutionException);
            assertTrue(parked.failure.get().getMessage(), parked.failure.get().getMessage().contains("is already contended"));
        }
        assertEquals(0, queueService.waitingDepth("wg-1"));
        assertEquals("both left the queue", 2, state.getQueueCompletions());
        assertEquals("both count as resource-limit rejections", 2, state.getTotalRejections());
        Admission next = admitOrPark("wg-1");
        assertNotNull("the rejected searches returned the slot", next.permit.get());
        next.permit.get().close();
    }

    // A scroll page is not queued, because it is not cancelled when its client disconnects. At the limit it gets the 429.
    public void testScrollPageAtTheLimitIsRejectedNotQueued() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        stubAndApplyGroup(queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(5)));
        Admission holder = admitOrPark("wg-1");
        GatedRequest page = executeThroughSearchGate(searchTaskFor("wg-1", SearchScrollAction.NAME), new SearchScrollRequest("scroll-id"));
        assertNull(page.running.get());
        assertTrue(page.failure.get() instanceof OpenSearchRejectedExecutionException);
        assertEquals(
            "Request throttled: workload group [wg-1-name] reached its per-node limit of 1 concurrent requests.",
            page.failure.get().getMessage()
        );
        assertEquals(0, queueService.waitingDepth("wg-1"));
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getQueueRejections());
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
        holder.permit.get().close();
    }

    /** One request run through the search gate, with the listener its body got once admitted and the request's outcome. */
    private static final class GatedRequest {
        final SearchTask task;
        final AtomicReference<ActionListener<String>> running = new AtomicReference<>();
        final AtomicReference<String> response = new AtomicReference<>();
        final AtomicReference<Exception> failure = new AtomicReference<>();

        GatedRequest(SearchTask task) {
            this.task = task;
        }
    }

    private GatedRequest executeThroughSearchGate(SearchTask task, ActionRequest request) {
        GatedRequest gated = new GatedRequest(task);
        activeSearchGate().execute(task, request, ActionListener.<String>wrap(gated.response::set, gated.failure::set), gated.running::set);
        return gated;
    }

    // A search task for `action`, tagged to the workload group the way the search actions tag it.
    private static SearchTask searchTaskFor(String workloadGroupId, String action) {
        SearchTask task = new SearchTask(1L, "transport", action, () -> "test", TaskId.EMPTY_TASK_ID, Map.of());
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.putHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, workloadGroupId);
        task.setWorkloadGroupId(threadContext);
        return task;
    }

    public void testCountedParentIsExemptBeforeTheQueue() {
        // The nested-search exemption runs before any enqueue, so a search whose parent already holds the charge must not
        // park behind (or deadlock with) that parent.
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        stubAndApplyGroup(queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(5)));

        WorkloadGroupTask root = throttleTask("wg-1");
        Releasable rootPermit = acquireThrottlePermitSync(root, () -> false);
        assertNotNull(rootPermit);
        WorkloadGroupTask nested = throttleTask("wg-1");
        assertNull(acquireThrottlePermitSync(nested, root::isThrottleCounted));
        assertEquals("an exempt nested search never parks", 0, queueService.waitingDepth("wg-1"));
        rootPermit.close();
    }

    public void testRemovingFinalThrottleTierSchedulesQueuedBacklogRelease() {
        // Removing the final tier leaves parked requests with no permit source, so the config callback must run them all
        // untracked instead of waiting for the periodic service loop.
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        WorkloadGroup throttled = queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(5));
        stubAndApplyGroup(throttled);

        assertNotNull(admitOrPark("wg-1").permit.get());
        Admission parkedA = admitOrPark("wg-1");
        Admission parkedB = admitOrPark("wg-1");
        assertEquals("two requests should be parked", 2, queueService.waitingDepth("wg-1"));

        // Queue settings may remain configured, but queueing becomes inert. The backlog queued under the old admission
        // policy must run without waiting for the periodic service sweep.
        WorkloadGroup unthrottled = queueingGroup("wg-1", Settings.EMPTY, queueOf(5));
        applyWorkloadGroups(Map.of("wg-1", throttled), Map.of("wg-1", unthrottled));

        assertEquals("the scheduled release must empty the whole backlog", 0, queueService.waitingDepth("wg-1"));
        for (Admission parked : List.of(parkedA, parkedB)) {
            assertNull(parked.failure.get());
            assertNotNull("released with an untracked no-op permit", parked.permit.get());
            assertFalse("an untracked release holds no permit, so it is not charged", parked.task.isThrottleCounted());
        }
    }

    public void testDeletingGroupReleasesWaitingAndPendingRequests() {
        WorkloadGroupQueueService queueService = newDirectQueueService();
        AtomicInteger admissions = new AtomicInteger();
        enqueueWaitingRequest(queueService, "wg-1", groupBucket("wg-1"), admissions);
        registerPendingRequest(queueService, "wg-1", groupBucket("wg-1"), admissions);
        assertEquals(1, queueService.waitingDepth("wg-1"));
        assertEquals(2, queueService.retainedDepth("wg-1"));

        WorkloadGroup group = queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(10));
        applyWorkloadGroups(Map.of("wg-1", group), Map.of());

        assertEquals(0, queueService.retainedDepth("wg-1"));
        assertEquals(2, admissions.get());
    }

    // End to end, a numeric change keeps queued searches and admits them with permits. testCanWaitIn covers the predicate.
    public void testNumericLimitChangeDoesNotReleaseQueue() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        WorkloadGroup previous = queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(10));
        stubAndApplyGroup(previous);
        Admission holder = admitOrPark("wg-1");
        assertNotNull(holder.permit.get());
        Admission parked = admitOrPark("wg-1");
        assertEquals(1, queueService.waitingDepth("wg-1"));

        WorkloadGroup current = queueingGroup("wg-1", Settings.builder().put("node_limit", 2).build(), queueOf(10));
        applyWorkloadGroups(Map.of("wg-1", previous), Map.of("wg-1", current));

        assertNotNull("the raised limit admits the queued search at once", parked.permit.get());
        assertTrue("with a permit, not released untracked", parked.task.isThrottleCounted());
    }

    public void testCanWaitIn() {
        Settings nodeLimit = Settings.builder().put("node_limit", 1).build();
        String bucket = groupBucket("wg-1");
        // The shared-tier rule the node tier applies while the shared tier can admit, and while it refuses, here because no
        // node can own the shared bucket.
        IntPredicate ownerEligible = sharedLimit -> sharedLimit >= 1;
        IntPredicate noEligibleOwner = sharedLimit -> false;
        assertTrue("same config", canWaitIn(queueingGroup("wg-1", nodeLimit, queueOf(10)), bucket, noEligibleOwner));
        assertFalse("group deleted", canWaitIn(null, bucket, ownerEligible));
        WorkloadGroup byUser = queueingGroup("wg-1", Settings.builder().put("by", "username").put("node_limit", 1).build(), queueOf(10));
        assertFalse("by change", canWaitIn(byUser, bucket, ownerEligible));
        assertTrue("a bucket of the new dimension", canWaitIn(byUser, "wg-1:username:alice", ownerEligible));
        assertFalse(
            "entering MONITOR",
            canWaitIn(
                queueingGroup("wg-1", nodeLimit, queueOf(10), MutableWorkloadGroupFragment.ResiliencyMode.MONITOR),
                bucket,
                ownerEligible
            )
        );
        assertFalse("every tier removed", canWaitIn(queueingGroup("wg-1", Settings.EMPTY, queueOf(10)), bucket, ownerEligible));
        // A request waits for a node permit or a shared grant of its own bucket, so these changes keep it.
        assertTrue(
            "shared tier added",
            canWaitIn(
                queueingGroup("wg-1", Settings.builder().put("node_limit", 1).put("shared_limit", 1).build(), queueOf(10)),
                bucket,
                noEligibleOwner
            )
        );
        assertTrue(
            "numeric change",
            canWaitIn(queueingGroup("wg-1", Settings.builder().put("node_limit", 3).build(), queueOf(10)), bucket, noEligibleOwner)
        );
        assertTrue("queue resize", canWaitIn(queueingGroup("wg-1", nodeLimit, queueOf(20)), bucket, noEligibleOwner));
        assertTrue(
            "SOFT",
            canWaitIn(
                queueingGroup("wg-1", nodeLimit, queueOf(20), MutableWorkloadGroupFragment.ResiliencyMode.SOFT),
                bucket,
                noEligibleOwner
            )
        );

        // Without an active node tier, only a shared tier that can admit keeps the bucket.
        WorkloadGroup sharedOnly = queueingGroup("wg-1", Settings.builder().put("shared_limit", 1).build(), queueOf(10));
        assertTrue("node tier removed while the shared tier can admit", canWaitIn(sharedOnly, bucket, ownerEligible));
        assertFalse("no node can own the shared bucket", canWaitIn(sharedOnly, bucket, noEligibleOwner));
        WorkloadGroup zeroNodeLimit = queueingGroup(
            "wg-1",
            Settings.builder().put("node_limit", 0).put("shared_limit", 2).build(),
            queueOf(10)
        );
        assertFalse("a node_limit below 1 turns the node tier off", canWaitIn(zeroNodeLimit, bucket, noEligibleOwner));
    }

    private static boolean canWaitIn(WorkloadGroup liveGroup, String bucketKey, IntPredicate sharedTierAdmits) {
        return WorkloadGroupNodeThrottleService.canWaitIn(liveGroup, bucketKey, sharedTierAdmits);
    }

    public void testConfigChangeReleasesOnlyBucketsTheNewConfigNoLongerQueuesIn() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        WorkloadGroup byGroup = queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(10));
        stubAndApplyGroup(byGroup);
        assertNotNull(admitOrPark("wg-1").permit.get());
        Admission oldConfig = admitOrPark("wg-1");

        // The new state is visible, and alice's search parks under it before the listener runs.
        WorkloadGroup byUser = queueingGroup("wg-1", Settings.builder().put("by", "username").put("node_limit", 1).build(), queueOf(10));
        stubClusterStateWithGroup(byUser);
        assertNotNull(admitOrPark("wg-1", "username|alice").permit.get());
        Admission newConfig = admitOrPark("wg-1", "username|alice");
        applyWorkloadGroups(Map.of("wg-1", byGroup), Map.of("wg-1", byUser));

        assertNotNull("the search queued under the old config is released", oldConfig.permit.get());
        assertFalse("released untracked", oldConfig.task.isThrottleCounted());
        assertFalse("the search queued under the new config keeps waiting", newConfig.completed.get());
        assertEquals(1, queueService.waitingDepth("wg-1"));
    }

    public void testSearchQueuedUnderAnOldConfigIsReleasedByTheSweep() throws Exception {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        Settings nodeLimit = Settings.builder().put("node_limit", 1).build();
        WorkloadGroup enforced = queueingGroup("wg-1", nodeLimit, queueOf(10));
        stubAndApplyGroup(enforced);
        assertNotNull(admitOrPark("wg-1").permit.get());
        WorkloadGroup monitor = queueingGroup("wg-1", nodeLimit, queueOf(10), MutableWorkloadGroupFragment.ResiliencyMode.MONITOR);
        applyWorkloadGroups(Map.of("wg-1", enforced), Map.of("wg-1", monitor));

        // It read the ENFORCED config just before the change and parks just after the listener settled the queue.
        AtomicInteger admissions = new AtomicInteger();
        enqueueWaitingRequest(queueService, "wg-1", groupBucket("wg-1"), admissions);
        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(WorkloadGroupNodeThrottleService.class))) {
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation(
                    "a config-change release is logged at INFO",
                    WorkloadGroupNodeThrottleService.class.getName(),
                    Level.INFO,
                    "Released 1 queued request(s) for workload group [wg-1]: its config no longer queues them."
                )
            );
            workloadGroupService.doRun();
            appender.assertAllExpectationsMatched();
        }

        assertEquals("MONITOR never queues, so the sweep releases it", 1, admissions.get());
    }

    public void testSearchThatReadItsPlanBeforeAChangeIsReleasedByItsOwnPostParkDrain() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroup byGroup = queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(10));
        WorkloadGroup byUser = queueingGroup("wg-1", Settings.builder().put("by", "username").put("node_limit", 1).build(), queueOf(10));
        AtomicBoolean changeConfig = new AtomicBoolean();
        WorkloadGroupQueueService queueService = new WorkloadGroupQueueService(mockThreadPool, mockWorkloadGroupsStateAccessor) {
            @Override
            boolean tryEnqueue(
                String groupId,
                String bucketKey,
                WorkloadGroupTask task,
                int sizePerBucket,
                ActionListener<Releasable> listener
            ) {
                // The new state becomes visible after this search read its plan and before it parks.
                if (changeConfig.compareAndSet(true, false)) {
                    stubClusterStateWithGroup(byUser);
                }
                return super.tryEnqueue(groupId, bucketKey, task, sizePerBucket, listener);
            }
        };
        useQueueService(queueService);
        stubAndApplyGroup(byGroup);
        assertNotNull(admitOrPark("wg-1").permit.get());

        changeConfig.set(true);
        Admission stale = admitOrPark("wg-1");

        assertNotNull("its own post-park drain releases it at once", stale.permit.get());
        assertFalse("released untracked", stale.task.isThrottleCounted());
        assertEquals(0, queueService.waitingDepth("wg-1"));
    }

    // A queue service that runs beforeRegistering's action once, just before it retains the next shared-tier request, after
    // that request read its plan. The service under test is rebuilt around it, so call this before any other setup of it.
    private WorkloadGroupQueueService queueServiceRunningBeforeTheNextPendingAcquire(AtomicReference<Runnable> beforeRegistering) {
        WorkloadGroupQueueService queueService = new WorkloadGroupQueueService(mockThreadPool, mockWorkloadGroupsStateAccessor) {
            @Override
            WorkloadGroupQueue.QueuedRequest tryRegisterPendingAcquire(
                String groupId,
                String bucketKey,
                WorkloadGroupTask task,
                ActionListener<Releasable> listener
            ) {
                Runnable action = beforeRegistering.getAndSet(null);
                if (action != null) {
                    action.run();
                }
                return super.tryRegisterPendingAcquire(groupId, bucketKey, task, listener);
            }
        };
        useQueueService(queueService);
        return queueService;
    }

    public void testSharedTierDenialOfAGroupThatStoppedQueueingIsReleasedNotRejected() {
        // The group moves to MONITOR without a queue while the shared acquire is in flight. Its live queue size is 0, but the
        // live config no longer queues in the bucket, so the plan's size applies and the settle after the denial releases it.
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings sharedLimit = Settings.builder().put("shared_limit", 1).build();
        AtomicReference<Runnable> beforeRegistering = new AtomicReference<>();
        WorkloadGroupQueueService queueService = queueServiceRunningBeforeTheNextPendingAcquire(beforeRegistering);
        stubLocalSharedService(queueingGroup("wg-1", sharedLimit, queueOf(10)));
        Admission holder = admitOrPark("wg-1");
        assertNotNull(holder.permit.get());

        WorkloadGroup monitorWithoutQueue = queueingGroup(
            "wg-1",
            sharedLimit,
            Settings.EMPTY,
            MutableWorkloadGroupFragment.ResiliencyMode.MONITOR
        );
        beforeRegistering.set(() -> stubClusterStateWithGroup(monitorWithoutQueue));
        Admission stale = admitOrPark("wg-1");

        assertNull("not rejected", stale.failure.get());
        assertNotNull("released at once by the settle", stale.permit.get());
        assertFalse("released untracked", stale.task.isThrottleCounted());
        assertEquals(0, queueService.retainedDepth("wg-1"));
        holder.permit.get().close();
    }

    public void testSharedTierDenialIsQueuedUnderTheQueueSizeLiveWhenItStartsWaiting() {
        // The group's queue size drops while the shared acquire is in flight. The one request already waiting fills the new
        // size, so the denial gets the queue-full 429 rather than a second waiting slot. That request waits without a ticket
        // yet, as after a refused one, so the arrival asks the owner instead of joining behind it.
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings sharedLimit = Settings.builder().put("shared_limit", 1).build();
        AtomicReference<Runnable> beforeRegistering = new AtomicReference<>();
        WorkloadGroupQueueService queueService = queueServiceRunningBeforeTheNextPendingAcquire(beforeRegistering);
        WorkloadGroupSharedThrottleService sharedService = stubLocalSharedService(queueingGroup("wg-1", sharedLimit, queueOf(2)));
        Admission holder = admitOrPark("wg-1");
        AtomicInteger waitingAdmissions = new AtomicInteger();
        enqueueWaitingRequest(queueService, "wg-1", groupBucket("wg-1"), waitingAdmissions);
        assertEquals(1, queueService.waitingDepth("wg-1"));
        assertEquals("no ticket serves it yet", 0, sharedService.outstandingTickets(groupBucket("wg-1")));

        beforeRegistering.set(() -> stubClusterStateWithGroup(queueingGroup("wg-1", sharedLimit, queueOf(1))));
        Admission rejected = admitOrPark("wg-1");

        assertTrue(rejected.failure.get() instanceof OpenSearchRejectedExecutionException);
        assertEquals(
            "Request throttled: workload group [wg-1-name] reached its shared limit of 1 concurrent requests, "
                + "and its request queue is full.",
            rejected.failure.get().getMessage()
        );
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getQueueRejections());
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
        assertEquals("the request already waiting stays", 0, waitingAdmissions.get());
        assertEquals(1, queueService.waitingDepth("wg-1"));
        holder.permit.get().close();
        sharedService.maintain();
        assertEquals("the top-up's ticket admits it", 1, waitingAdmissions.get());
    }

    public void testSharedTierDenialGetsTheThrottle429OnceItsGroupStopsQueueingWhileTheAcquireIsInFlight() {
        // The group's queue settings are removed while the shared acquire is in flight. The denial then gets the 429 a
        // request that read the new config gets, which is no queue rejection.
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings sharedLimit = Settings.builder().put("shared_limit", 1).build();
        AtomicReference<Runnable> beforeRegistering = new AtomicReference<>();
        WorkloadGroupQueueService queueService = queueServiceRunningBeforeTheNextPendingAcquire(beforeRegistering);
        stubLocalSharedService(queueingGroup("wg-1", sharedLimit, queueOf(5)));
        Admission holder = admitOrPark("wg-1");

        beforeRegistering.set(() -> stubClusterStateWithGroup(queueingGroup("wg-1", sharedLimit, Settings.EMPTY)));
        Admission rejected = admitOrPark("wg-1");

        assertTrue(rejected.failure.get() instanceof OpenSearchRejectedExecutionException);
        assertEquals(
            "Request throttled: workload group [wg-1-name] reached its shared limit of 1 concurrent requests.",
            rejected.failure.get().getMessage()
        );
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getQueueRejections());
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
        assertEquals(0, queueService.retainedDepth("wg-1"));
        holder.permit.get().close();
    }

    public void testReleaseRechecksTheLiveConfigUnderTheBucketLock() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        Settings nodeLimit = Settings.builder().put("node_limit", 1).build();
        WorkloadGroup enforced = queueingGroup("wg-1", nodeLimit, queueOf(10));
        stubAndApplyGroup(enforced);
        assertNotNull(admitOrPark("wg-1").permit.get());
        Admission parked = admitOrPark("wg-1");

        // The sweep reads MONITOR, and by the time it holds the bucket lock the config is back to ENFORCED.
        WorkloadGroup monitor = queueingGroup("wg-1", nodeLimit, queueOf(10), MutableWorkloadGroupFragment.ResiliencyMode.MONITOR);
        ClusterState state = Mockito.mock(ClusterState.class);
        Metadata metadata = Mockito.mock(Metadata.class);
        when(mockClusterService.state()).thenReturn(state);
        when(state.metadata()).thenReturn(metadata);
        when(metadata.workloadGroups()).thenReturn(Map.of("wg-1", monitor), Map.of("wg-1", enforced));
        workloadGroupService.doRun();

        assertFalse("a search that may wait under the live config stays", parked.completed.get());
        assertEquals(1, queueService.waitingDepth("wg-1"));
    }

    public void testPlanUsesTheQueueSizeOfTheGroupItRead() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        Settings nodeLimit = Settings.builder().put("node_limit", 1).build();
        stubAndApplyGroup(queueingGroup("wg-1", nodeLimit, queueOf(1)));

        // The new state is visible, and the listener has not refreshed the cached queue size yet.
        stubClusterStateWithGroup(queueingGroup("wg-1", nodeLimit, queueOf(2)));
        assertNotNull(admitOrPark("wg-1").permit.get());
        assertFalse(admitOrPark("wg-1").completed.get());

        assertFalse("the new size takes a second waiter", admitOrPark("wg-1").completed.get());
        assertEquals(2, queueService.waitingDepth("wg-1"));
    }

    public void testConfigChangeDispatchesQueueReleaseOffTheClusterApplierThread() {
        ExecutorService delayedExecutor = Mockito.mock(ExecutorService.class);
        when(mockThreadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(delayedExecutor);
        WorkloadGroupQueueService queueService = newDirectQueueService();
        AtomicInteger admissions = new AtomicInteger();
        enqueueWaitingRequest(queueService, "wg-1", groupBucket("wg-1"), admissions);

        Settings throttling = Settings.builder().put("node_limit", 1).build();
        WorkloadGroup enforced = queueingGroup("wg-1", throttling, queueOf(10));
        WorkloadGroup monitor = queueingGroup("wg-1", throttling, queueOf(10), MutableWorkloadGroupFragment.ResiliencyMode.MONITOR);
        applyWorkloadGroups(Map.of("wg-1", enforced), Map.of("wg-1", monitor));

        ArgumentCaptor<Runnable> releaseTask = ArgumentCaptor.forClass(Runnable.class);
        verify(delayedExecutor).execute(releaseTask.capture());
        assertEquals("the cluster-applier callback must only schedule the release", 1, queueService.waitingDepth("wg-1"));
        assertEquals(0, admissions.get());

        when(mockThreadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(OpenSearchExecutors.newDirectExecutorService());
        releaseTask.getValue().run();

        assertEquals(0, queueService.waitingDepth("wg-1"));
        assertEquals(1, admissions.get());
    }

    public void testServiceLoopReleasesQueuedRequestsWhileDisabled() {
        assertServiceLoopReleasesQueuedRequests(WlmMode.DISABLED);
        Mockito.verifyNoInteractions(mockCancellationService); // the enforcement work DISABLED skips still never runs
    }

    public void testServiceLoopReleasesQueuedRequestsInMonitorOnlyMode() {
        assertServiceLoopReleasesQueuedRequests(WlmMode.MONITOR_ONLY);
        // Unlike DISABLED, MONITOR_ONLY still runs the enforcement work after the release.
        verify(mockCancellationService).cancelTasks(any(), any(), any());
        verify(mockCancellationService).pruneDeletedWorkloadGroups(any());
    }

    // While WLM is not ENABLED, queued requests would still wait for node permits under limits WLM no longer enforces,
    // so the next run of the service loop releases them untracked.
    private void assertServiceLoopReleasesQueuedRequests(WlmMode notEnabled) {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        stubAndApplyGroup(queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(5)));
        Admission holder = admitOrPark("wg-1");
        assertNotNull(holder.permit.get());
        Admission parked = admitOrPark("wg-1");
        assertFalse(parked.completed.get());
        assertEquals(1, queueService.waitingDepth("wg-1"));

        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(notEnabled);
        workloadGroupService.doRun();

        assertTrue("the service loop must release the queued request", parked.completed.get());
        assertNull(parked.failure.get());
        assertNotNull("released with an untracked no-op permit", parked.permit.get());
        assertFalse("an untracked release holds no throttle slot", parked.task.isThrottleCounted());
        assertEquals(0, queueService.waitingDepth("wg-1"));
        holder.permit.get().close();
    }

    public void testServiceLoopRunsNothingWhileDisabledWithAnEmptyQueue() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.DISABLED);
        WorkloadGroupQueueService queueService = spy(new WorkloadGroupQueueService(mockThreadPool, mockWorkloadGroupsStateAccessor));
        useQueueService(queueService);
        // A group that held a request keeps its emptied queue object, and that must not cost the loop anything either. The
        // loop releases a pending request too.
        AtomicInteger admissions = new AtomicInteger();
        registerPendingRequest(queueService, "wg-1", groupBucket("wg-1"), admissions);
        workloadGroupService.doRun();
        assertEquals(1, admissions.get());
        Mockito.clearInvocations(queueService, mockThreadPool);

        workloadGroupService.doRun();

        verify(queueService).hasRetainedRequests();
        Mockito.verifyNoMoreInteractions(queueService);
        Mockito.verifyNoInteractions(mockCancellationService, mockThreadPool);
    }

    public void testNodePermitCompletionHandsSlotToQueueBeforeRacingArrival() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");

        AtomicBoolean injectedRacingArrival = new AtomicBoolean(false);
        AtomicReference<Admission> racingArrival = new AtomicReference<>();
        WorkloadGroupQueueService queueService = new WorkloadGroupQueueService(mockThreadPool, mockWorkloadGroupsStateAccessor) {
            @Override
            boolean handoffNodePermit(String groupId, String bucketKey, Releasable permit) {
                if (injectedRacingArrival.compareAndSet(false, true)) {
                    // Run a new arrival at the exact point where a release-then-reacquire implementation would already have
                    // freed the raw tracker slot. The handoff still owns that slot, so this request must queue instead of
                    // barging ahead.
                    racingArrival.set(admitOrPark("wg-1"));
                    assertFalse("the racing request must not acquire the queued request's slot", racingArrival.get().completed.get());
                    assertEquals("oldest waiter plus racing arrival", 2, waitingDepth("wg-1"));
                }
                return super.handoffNodePermit(groupId, bucketKey, permit);
            }
        };
        useQueueService(queueService);
        stubAndApplyGroup(queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(5)));

        Admission holder = admitOrPark("wg-1");
        assertNotNull(holder.permit.get());
        AtomicReference<Releasable> oldestQueuedPermit = new AtomicReference<>();
        assertTrue(
            queueService.tryEnqueue(
                "wg-1",
                groupBucket("wg-1"),
                throttleTask("wg-1"),
                5,
                ActionListener.wrap(oldestQueuedPermit::set, e -> fail("oldest queued request failed: " + e))
            )
        );

        holder.permit.get().close();
        holder.permit.get().close(); // the wrapper is one-shot, so a duplicate completion hands off nothing

        assertTrue(injectedRacingArrival.get());
        assertNotNull("the oldest queued request receives the still-held node slot", oldestQueuedPermit.get());
        assertNull("the racing request remains queued behind it", racingArrival.get().permit.get());
        assertEquals(1, queueService.waitingDepth("wg-1"));

        oldestQueuedPermit.get().close();
        assertNotNull("the same underlying slot chains to the next queued request", racingArrival.get().permit.get());
        assertEquals(0, queueService.waitingDepth("wg-1"));
        racingArrival.get().permit.get().close();

        Admission afterDrain = admitOrPark("wg-1");
        assertNotNull("the underlying tracker slot must be released when the queue empties", afterDrain.permit.get());
        afterDrain.permit.get().close();
    }

    public void testCompletionDrainHonoursALiveNodeLimitDecrease() {
        // The node-tier drain chain must re-read node_limit from cluster state on every hop instead of reusing the value
        // captured when the chain started. Otherwise a busy bucket keeps admitting above a lowered limit.
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        stubAndApplyGroup(queueingGroup("wg-1", Settings.builder().put("node_limit", 2).build(), queueOf(5)));

        Admission first = admitOrPark("wg-1");
        Admission second = admitOrPark("wg-1");
        assertNotNull(first.permit.get());
        assertNotNull(second.permit.get());
        Admission third = admitOrPark("wg-1");
        assertFalse("third request should be parked, not admitted", third.completed.get());
        assertEquals(1, queueService.waitingDepth("wg-1"));

        // Operator lowers node_limit to 1 while the bucket is busy with a backlog.
        stubClusterStateWithGroup(queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(5)));

        // Completing one request drops in-flight to 1, already AT the new limit, so the drain must not admit.
        first.permit.get().close();
        assertEquals("drain must respect the lowered node_limit, leaving the request parked", 1, queueService.waitingDepth("wg-1"));

        // Completing the second leaves room under the new limit -> the parked request drains.
        second.permit.get().close();
        assertEquals("a slot under the new limit must still drain the backlog", 0, queueService.waitingDepth("wg-1"));
        assertNotNull(third.permit.get());
    }

    // A request that resolved the old plan parks just after the one-shot live-config release (modeled by changing the
    // applied config without delivering clusterChanged, as if that release had already run against an empty queue). With no
    // tier left nothing can ever admit it, so the backstop releases it untracked, as the release would.
    public void testQueueBackstopReleasesARequestParkedAfterTheFinalTierWasRemoved() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        stubAndApplyGroup(queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(5)));
        Admission holder = admitOrPark("wg-1");
        assertNotNull(holder.permit.get());
        Admission parked = admitOrPark("wg-1");
        assertEquals(1, queueService.waitingDepth("wg-1"));

        stubClusterStateWithGroup(queueingGroup("wg-1", Settings.EMPTY, queueOf(5)));
        holder.permit.get().close();
        assertFalse("with no tier left the completion has no slot to hand off", parked.completed.get());

        workloadGroupService.doRun();

        assertTrue("the backstop must release the stranded request", parked.completed.get());
        assertNull(parked.failure.get());
        assertNotNull("released with an untracked no-op permit", parked.permit.get());
        assertFalse("an untracked release holds no throttle slot", parked.task.isThrottleCounted());
        assertEquals(0, queueService.waitingDepth("wg-1"));
    }

    public void testBackstopSweepFillsNodeSlotsAddedByALimitIncrease() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        stubAndApplyGroup(queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(5)));
        Admission holder = admitOrPark("wg-1");
        assertNotNull(holder.permit.get());
        Admission[] parked = new Admission[3];
        for (int i = 0; i < parked.length; i++) {
            parked[i] = admitOrPark("wg-1");
        }
        assertEquals(3, queueService.waitingDepth("wg-1"));

        // A numeric node_limit increase is not a queue release (see canWaitIn), and no completion hands the
        // added slots to the backlog.
        stubClusterStateWithGroup(queueingGroup("wg-1", Settings.builder().put("node_limit", 4).build(), queueOf(5)));
        workloadGroupService.doRun();

        assertEquals("one backstop pass must fill every added slot", 0, queueService.waitingDepth("wg-1"));
        for (Admission admission : parked) {
            assertNotNull(admission.permit.get());
        }
        Admission next = admitOrPark("wg-1");
        assertFalse("the bucket is at its new limit", next.completed.get());
        holder.permit.get().close();
        assertNotNull("a freed slot goes to the next waiter", next.permit.get());
        next.permit.get().close();
        for (Admission admission : parked) {
            admission.permit.get().close();
        }
    }

    public void testNewRequestWaitsBehindTheQueueAfterANodeLimitIncrease() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        stubAndApplyGroup(queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(5)));
        Admission holder = admitOrPark("wg-1");
        assertNotNull(holder.permit.get());
        Admission first = admitOrPark("wg-1");
        Admission second = admitOrPark("wg-1");
        assertEquals(2, queueService.waitingDepth("wg-1"));

        // No backstop sweep runs here, so only the new request can give the added slots to the queue.
        stubClusterStateWithGroup(queueingGroup("wg-1", Settings.builder().put("node_limit", 3).build(), queueOf(5)));
        Admission arrival = admitOrPark("wg-1");

        assertNotNull("the queued requests take the added slots", first.permit.get());
        assertNotNull(second.permit.get());
        assertFalse("the new request waits behind them", arrival.completed.get());
        assertEquals(1, queueService.waitingDepth("wg-1"));
        holder.permit.get().close();
        assertNotNull(arrival.permit.get());
    }

    public void testNodeTierParkRecoversASlotFreedBeforeItWasQueued() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        AtomicReference<Releasable> completesBeforeEnqueue = new AtomicReference<>();
        WorkloadGroupQueueService queueService = new WorkloadGroupQueueService(mockThreadPool, mockWorkloadGroupsStateAccessor) {
            @Override
            boolean tryEnqueue(
                String groupId,
                String bucketKey,
                WorkloadGroupTask task,
                int sizePerBucket,
                ActionListener<Releasable> listener
            ) {
                // The bucket's only in-flight request completes after this arrival's acquire failed but before it is
                // queued. Its close sees an empty queue and releases the slot to nobody.
                Releasable completing = completesBeforeEnqueue.getAndSet(null);
                if (completing != null) {
                    completing.close();
                }
                return super.tryEnqueue(groupId, bucketKey, task, sizePerBucket, listener);
            }
        };
        useQueueService(queueService);
        stubAndApplyGroup(queueingGroup("wg-1", Settings.builder().put("node_limit", 1).build(), queueOf(5)));

        Admission holder = admitOrPark("wg-1");
        assertNotNull(holder.permit.get());
        completesBeforeEnqueue.set(holder.permit.get());
        Admission parked = admitOrPark("wg-1");
        assertNotNull("a slot freed while the request was being parked must admit it at once", parked.permit.get());
        assertEquals(0, queueService.waitingDepth("wg-1"));
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getQueueCompletions());

        // The recovered slot is a real one. node_limit=1 still holds and the slot chains to the next waiter.
        Admission next = admitOrPark("wg-1");
        assertFalse(next.completed.get());
        parked.permit.get().close();
        assertNotNull(next.permit.get());
        next.permit.get().close();
        Admission afterDrain = admitOrPark("wg-1");
        assertNotNull("the tracker slot is released once the queue empties", afterDrain.permit.get());
        afterDrain.permit.get().close();
    }

    public void testNodePermitReleaseSkipsQueueWorkWhenOnlyAnotherBucketIsBacklogged() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        List<String> queueWork = new ArrayList<>();
        WorkloadGroupQueueService queueService = new WorkloadGroupQueueService(mockThreadPool, mockWorkloadGroupsStateAccessor) {
            @Override
            boolean handoffNodePermit(String groupId, String bucketKey, Releasable permit) {
                queueWork.add(bucketKey);
                return super.handoffNodePermit(groupId, bucketKey, permit);
            }

            @Override
            boolean drainNode(String groupId, String bucketKey, Supplier<Releasable> nodeAcquire) {
                queueWork.add(bucketKey);
                return super.drainNode(groupId, bucketKey, nodeAcquire);
            }
        };
        useQueueService(queueService);
        stubAndApplyGroup(queueingGroup("wg-1", Settings.builder().put("by", "username").put("node_limit", 1).build(), queueOf(5)));

        Admission alice = admitOrPark("wg-1", "username|alice");
        assertNotNull(alice.permit.get());
        Admission aliceQueued = admitOrPark("wg-1", "username|alice");
        assertFalse(aliceQueued.completed.get());
        Admission bob = admitOrPark("wg-1", "username|bob");
        assertNotNull(bob.permit.get());
        queueWork.clear(); // the park's own drain attempt is not what this test measures

        bob.permit.get().close();
        assertEquals("a release in a bucket with no backlog does no queue work", List.of(), queueWork);

        alice.permit.get().close();
        assertEquals(List.of("wg-1:username:alice"), queueWork);
        assertNotNull("alice's freed slot goes to her parked request", aliceQueued.permit.get());
        aliceQueued.permit.get().close();
        Admission fresh = admitOrPark("wg-1", "username|alice");
        assertNotNull("the slot is released once alice's queue empties", fresh.permit.get());
        fresh.permit.get().close();
    }

    public void testMonitorModeNeverParksEvenWhenQueueingIsEnabled() {
        // MONITOR observes and always admits, so it must never park a request because that would turn a dry run into a hang.
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        stubAndApplyGroup(
            queueingGroup(
                "wg-1",
                Settings.builder().put("node_limit", 1).build(),
                queueOf(5),
                MutableWorkloadGroupFragment.ResiliencyMode.MONITOR
            )
        );

        assertNotNull(admitOrPark("wg-1").permit.get());
        Admission observed = admitOrPark("wg-1");
        assertTrue("MONITOR admits immediately", observed.completed.get());
        assertNull(observed.permit.get());
        assertEquals("a monitor-mode request must never be parked", 0, queueService.waitingDepth("wg-1"));
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalWouldThrottle());
        assertEquals(
            "MONITOR never queues, so the queue stats stay 0",
            0,
            mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getQueueCompletions()
        );
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getQueueRejections());
    }

    public void testArrivalBehindTicketedWaitersWaitsWithoutAskingTheOwner() {
        // A shared denial with queue room parks the request and holds this node's ticket for it in the owner's FIFO. A request
        // whose bucket already has that waiting request, with its ticket outstanding, waits behind it at once and asks the
        // owner nothing, since the owner grants no probe while a ticket waits there. The ticket's grants then admit both,
        // oldest first.
        startLocalOwner(sharedGroup(1, 5));
        Admission holder = admitOrPark(throttleTask("wg-1", 1));
        assertNotNull(holder.permit.get());
        Admission waiting = admitOrPark(throttleTask("wg-1", 2));
        assertEquals(2, probes.get());
        assertEquals(1, localOwner.heldTickets(BUCKET));

        Admission arrival = admitOrPark(throttleTask("wg-1", 3));
        assertEquals("the arrival sends no acquire of its own", 2, probes.get());
        assertFalse(arrival.completed.get());
        assertTrue("its wait starts at once", workloadGroupService.isQueued("wg-1", 3));
        assertEquals(2, waitQueue.waitingDepth("wg-1"));
        assertEquals("the one ticket serves both", 1, localOwner.outstandingTickets(BUCKET));
        assertCounts(0, 0, 0);

        holder.permit.get().close();
        assertNotNull("the ticket's grant admits the older request first", waiting.permit.get());
        assertTrue(waiting.task.isThrottleCounted());
        assertEquals(1, localOwner.heldTickets(BUCKET));
        assertFalse(arrival.completed.get());
        waiting.permit.get().close();
        assertNotNull("and the refilled window's grant admits the arrival", arrival.permit.get());
        assertTrue(arrival.task.isThrottleCounted());
        arrival.permit.get().close();
        assertEquals(0, localOwner.tracker().inFlight(BUCKET));
        assertEquals(0, localOwner.heldTickets(BUCKET));
        assertCounts(0, 0, 2);
        assertEquals(2, probes.get());
    }

    public void testArrivalBehindTicketedWaitersWithAFullBucketGetsTheQueueFull429() {
        // The bucket's room is full of requests that a ticket already serves, so an arrival gets the queue-full 429 without
        // asking the owner, counted as a queue rejection and as throttled.
        startLocalOwner(sharedGroup(1, 1));
        Admission holder = admitOrPark(throttleTask("wg-1", 1));
        Admission waiting = admitOrPark(throttleTask("wg-1", 2));
        assertEquals(1, waitQueue.waitingDepth("wg-1"));
        assertEquals(1, localOwner.outstandingTickets(BUCKET));

        assertRejected(admitOrPark(throttleTask("wg-1", 3)), SHARED_QUEUE_FULL);
        assertEquals("it asked the owner nothing", 2, probes.get());
        assertCounts(1, 1, 0);
        assertFalse("the waiting request stays", waiting.completed.get());
        assertEquals(1, waitQueue.waitingDepth("wg-1"));
        holder.permit.get().close();
        assertNotNull(waiting.permit.get());
    }

    public void testArrivalBehindTicketedWaitersWithAFullGroupAsksTheOwner() {
        // The bucket has a ticketed waiting request and room, but the group already retains its ceiling of requests. The
        // arrival cannot join, so it asks the owner without being retained, and the denial gets the queue-full 429.
        startLocalOwner(sharedGroup(1, 5));
        Admission holder = admitOrPark(throttleTask("wg-1", 1));
        assertNotNull(holder.permit.get());
        Admission waiting = admitOrPark(throttleTask("wg-1", 2));
        assertEquals(1, localOwner.heldTickets(BUCKET));
        // The waiting request holds one of the group's slots, and requests of other buckets take the rest.
        AtomicInteger otherAdmissions = new AtomicInteger();
        for (int i = 0; i < WorkloadGroupQueueSettings.MAX_GROUP_QUEUE_DEPTH - 1; i++) {
            registerPendingRequest(waitQueue, "wg-1", "wg-1:username:other-" + (i % 10), otherAdmissions);
        }
        assertEquals(2, probes.get());

        assertRejected(admitOrPark(throttleTask("wg-1", 3)), SHARED_QUEUE_FULL);
        assertEquals("it asked the owner", 3, probes.get());
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getQueueRejections());
        assertEquals(1, waitQueue.waitingDepth("wg-1"));
        holder.permit.get().close();
        assertNotNull(waiting.permit.get());
    }

    public void testArrivalBehindWaitersWithoutATicketAsksTheOwner() {
        // A waiting request that no ticket serves does not hold an arrival back, which asks the owner itself as without
        // queueing. That holds before the bucket has a ticket window, and once its window has no ticket outstanding. The
        // arrival's denial then parks it and tickets the bucket.
        startLocalOwner(sharedGroup(1, 5));
        Admission holder = admitOrPark(throttleTask("wg-1", 1));
        assertNotNull(holder.permit.get());
        AtomicReference<Releasable> untracked = enqueueWithoutATicket(10);
        assertEquals(0, localOwner.outstandingTickets(BUCKET));

        Admission first = admitOrPark(throttleTask("wg-1", 2));
        assertEquals("with no ticket for the bucket, the arrival asks the owner", 2, probes.get());
        assertEquals(2, waitQueue.waitingDepth("wg-1"));
        assertEquals("its denial tickets the bucket", 1, localOwner.outstandingTickets(BUCKET));

        // Grants from the owner's FIFO admit both, oldest first, and leave the window with no ticket outstanding.
        holder.permit.get().close();
        assertNotNull(untracked.get());
        untracked.get().close();
        assertNotNull(first.permit.get());
        assertEquals(0, localOwner.outstandingTickets(BUCKET));

        // Again a request waits without a ticket, and an arrival asks the owner rather than joining it.
        AtomicReference<Releasable> again = enqueueWithoutATicket(11);
        Admission second = admitOrPark(throttleTask("wg-1", 3));
        assertEquals(3, probes.get());
        assertEquals(1, localOwner.outstandingTickets(BUCKET));
        first.permit.get().close();
        assertNotNull(again.get());
        again.get().close();
        assertNotNull(second.permit.get());
        assertCounts(0, 0, 4);
    }

    public void testDeniedLocalProbeMakesArrivalsWaitBehindTheBacklogAgain() {
        // A ticket granted at once shows this node, the owner, has room, so the next arrival asks it. That probe is denied,
        // since a ticket waits, which shows the owner is full again, so the arrival after it joins behind without asking.
        startLocalOwner(sharedGroup(8, 5));
        List<Admission> holders = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            holders.add(admitOrPark(throttleTask("wg-1", i + 1)));
            assertNotNull(holders.get(i).permit.get());
        }
        AtomicReference<Releasable> oldest = enqueueWithoutATicket(20);
        enqueueWithoutATicket(21);
        // With one slot free, the first of the two tickets is granted at once and admits the oldest request.
        holders.get(0).permit.get().close();
        localOwner.ensureTickets(BUCKET);
        assertNotNull(oldest.get());
        assertEquals("the second ticket waits", 1, localOwner.heldTickets(BUCKET));

        Admission denied = admitOrPark(throttleTask("wg-1", 30));
        assertEquals("the at-once grant made the arrival ask the owner", 9, probes.get());
        assertFalse(denied.completed.get());
        Admission behind = admitOrPark(throttleTask("wg-1", 31));
        assertEquals("the denial made the next arrival join behind", 9, probes.get());
        assertFalse(behind.completed.get());
        assertEquals(3, waitQueue.waitingDepth("wg-1"));
    }

    public void testNodePermitAdmitsATicketedWaiterAndTheTicketAdmitsTheNext() {
        // A freed node permit admits the oldest waiting request, which a ticket also serves, with no message to the owner.
        // The ticket stays at the owner, and its grant admits the next waiting request.
        startLocalOwner(nodeAndSharedGroup(1));
        Admission nodeHolder = admitOrPark(throttleTask("wg-1", 1));
        Admission sharedHolder = admitOrPark(throttleTask("wg-1", 2));
        assertNotNull("the second request takes the shared slot", sharedHolder.permit.get());
        assertEquals(1, localOwner.tracker().inFlight(BUCKET));
        Admission oldest = admitOrPark(throttleTask("wg-1", 3));
        Admission next = admitOrPark(throttleTask("wg-1", 4));
        assertEquals("the second waiting request joined behind the first", 2, probes.get());
        assertEquals(2, waitQueue.waitingDepth("wg-1"));
        assertEquals(1, localOwner.heldTickets(BUCKET));

        nodeHolder.permit.get().close();
        assertNotNull("the freed node permit admits the oldest waiting request", oldest.permit.get());
        assertFalse(next.completed.get());
        assertEquals("the ticket still waits at the owner", 1, localOwner.heldTickets(BUCKET));
        assertEquals("which counts only the shared slot's holder", 1, localOwner.tracker().inFlight(BUCKET));
        assertEquals(2, probes.get());

        sharedHolder.permit.get().close();
        assertNotNull("the ticket's grant admits the next request", next.permit.get());
        assertEquals(1, localOwner.tracker().inFlight(BUCKET));
        assertEquals(0, localOwner.heldTickets(BUCKET));
        assertEquals("nothing waits, so no ticket follows", 0, localOwner.outstandingTickets(BUCKET));
        assertCounts(0, 0, 2);
    }

    public void testOlderDataNodeTurnsSharedTierQueueingOffAndReleasesSharedOnlyWaiters() throws Exception {
        // A data node before shared-tier queueing can own a bucket but ignores hold, so it would never hold a ticket until a slot
        // frees. While it is in the cluster a shared-tier denial gets the 429, and the sweep releases the waiters only the
        // shared tier could admit, with a log.
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        WorkloadGroupSharedThrottleService sharedService = stubLocalSharedService(
            queueingGroup("wg-1", Settings.builder().put("shared_limit", 1).build(), queueOf(5))
        );
        Admission holder = admitOrPark("wg-1");
        assertNotNull(holder.permit.get());
        Admission parked = admitOrPark("wg-1");
        workloadGroupService.doRun();
        assertFalse("waits while every node that can own a bucket supports shared-tier queueing", parked.completed.get());

        DiscoveryNode localNode = mockClusterService.localNode();
        DiscoveryNode olderDataNode = node(
            "older",
            Set.of(DiscoveryNodeRole.DATA_ROLE),
            VersionUtils.getPreviousVersion(WorkloadGroupQueueSettings.MIN_SUPPORTED_VERSION)
        );
        deliverNodes(
            sharedService,
            DiscoveryNodes.builder().add(localNode).localNodeId("local").build(),
            DiscoveryNodes.builder().add(localNode).add(olderDataNode).localNodeId("local").build()
        );
        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(WorkloadGroupNodeThrottleService.class))) {
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation(
                    "the release names the older data node",
                    WorkloadGroupNodeThrottleService.class.getName(),
                    Level.WARN,
                    "Released 1 queued request(s) for workload group [wg-1]: "
                        + "a node that can own shared_limit buckets is on a version before "
                        + WorkloadGroupQueueSettings.MIN_SUPPORTED_VERSION
                        + "."
                )
            );
            workloadGroupService.doRun();
            appender.assertAllExpectationsMatched();
        }

        assertNotNull("released once the older data node joined", parked.permit.get());
        assertFalse("released untracked", parked.task.isThrottleCounted());
        assertEquals(0, queueService.retainedDepth("wg-1"));
        assertEquals("the owner answered its held ticket", 0, sharedService.heldTickets(groupBucket("wg-1")));
        assertEquals("and no ticket is sent while the older node is in the ring", 0, sharedService.outstandingTickets(groupBucket("wg-1")));
        Admission arrival = admitOrPark("wg-1");
        assertTrue("a new request is rejected", arrival.failure.get() instanceof OpenSearchRejectedExecutionException);
        assertEquals(
            "with the 429 it gets without a queue",
            "Request throttled: workload group [wg-1-name] reached its shared limit of 1 concurrent requests.",
            arrival.failure.get().getMessage()
        );
        assertEquals("and parks nothing", 0, queueService.retainedDepth("wg-1"));
        assertEquals("so it is no queue rejection", 0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getQueueRejections());
        holder.permit.get().close();
    }

    private static final String BUCKET = groupBucket("wg-1");
    private static final String SHARED_QUEUE_FULL =
        "Request throttled: workload group [wg-1-name] reached its shared limit of 1 concurrent requests, and its request queue is full.";

    // What startLocalOwner wires, and the acquires requests sent that owner.
    private WorkloadGroupQueueService waitQueue;
    private WorkloadGroupSharedThrottleService localOwner;
    private final AtomicInteger probes = new AtomicInteger();

    // Enables WLM, rebuilds the service under test around a real queue service, and makes this node the owner of group.
    private void startLocalOwner(WorkloadGroup group) {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup(group.get_id());
        waitQueue = newDirectQueueService();
        localOwner = stubLocalSharedService(group, probes);
    }

    // Group wg-1 with only shared_limit, and room for queueSize waiting requests per bucket.
    private WorkloadGroup sharedGroup(int sharedLimit, int queueSize) {
        return queueingGroup("wg-1", Settings.builder().put("shared_limit", sharedLimit).build(), queueOf(queueSize));
    }

    // Enqueues a waiting request of wg-1's group bucket that no ticket serves, as one the node tier parked before the group
    // gained its shared tier. The returned reference receives its permit.
    private AtomicReference<Releasable> enqueueWithoutATicket(long taskId) {
        final AtomicReference<Releasable> admitted = new AtomicReference<>();
        assertTrue(waitQueue.tryEnqueue("wg-1", BUCKET, throttleTask("wg-1", taskId), 5, ActionListener.wrap(admitted::set, e -> {})));
        return admitted;
    }

    private static void assertRejected(Admission admission, String message) {
        assertEquals(1, admission.completions.get());
        assertTrue(admission.failure.get() instanceof OpenSearchRejectedExecutionException);
        assertEquals(message, admission.failure.get().getMessage());
    }

    private void assertCounts(long queueRejections, long totalThrottled, long queueCompletions) {
        final WorkloadGroupState state = mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1");
        assertEquals("queue rejections", queueRejections, state.getQueueRejections());
        assertEquals("throttled", totalThrottled, state.getTotalThrottled());
        assertEquals("queue completions", queueCompletions, state.getQueueCompletions());
    }

    // Wires a spy of a shared service into the service under test, for group wg-1 configured as workloadGroup. It reports an
    // eligible owner that supports queueing, and stubAcquire sets its acquire's verdict. Call it after newDirectQueueService.
    private WorkloadGroupSharedThrottleService stubbedSharedService(WorkloadGroup workloadGroup) {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        stubClusterStateWithGroup(workloadGroup);
        when(mockClusterService.getSettings()).thenReturn(Settings.EMPTY);
        WorkloadGroupSharedThrottleService shared = spy(
            new WorkloadGroupSharedThrottleService(mockClusterService, mockThreadPool, Mockito.mock(TransportService.class))
        );
        doReturn(true).when(shared).hasEligibleOwner();
        doReturn(true).when(shared).ownersSupportQueueing();
        workloadGroupService.setSharedThrottleService(shared);
        return shared;
    }

    // Completes every probe of shared, queueing or not, with verdict.
    private static void stubAcquire(WorkloadGroupSharedThrottleService shared, Consumer<ActionListener<Releasable>> verdict) {
        doAnswer(invocation -> {
            verdict.accept(invocation.getArgument(4));
            return null;
        }).when(shared).acquireAsync(anyString(), anyInt(), anyLong(), anyBoolean(), any());
    }

    // Only shared_limit=1, with room for one waiting request per bucket.
    private WorkloadGroup sharedOnlyGroup() {
        return queueingGroup("wg-1", Settings.builder().put("shared_limit", 1).build(), queueOf(1));
    }

    // node_limit=nodeLimit and shared_limit=1, so a request the node tier denies goes on to the shared tier.
    private WorkloadGroup nodeAndSharedGroup(int nodeLimit) {
        return queueingGroup("wg-1", Settings.builder().put("node_limit", nodeLimit).put("shared_limit", 1).build(), queueOf(5));
    }

    public void testPendingSharedAcquireWaitsOnlyOnceADenialMovesItToWaiting() {
        // A pending request is retained beyond queue.size_per_bucket, but it is not queued and counts nowhere in queue.current.
        // A denial moves it to WAITING, which takes the bucket's one waiting slot, so a second denial gets the queue-full 429,
        // and an unavailable owner the unavailable one. A grant admits its request without counting it queued or throttled.
        WorkloadGroupQueueService queueService = newDirectQueueService();
        WorkloadGroupSharedThrottleService shared = stubbedSharedService(sharedOnlyGroup());
        List<ActionListener<Releasable>> ownerReplies = new ArrayList<>();
        stubAcquire(shared, ownerReplies::add);
        WorkloadGroupState state = mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1");

        List<Admission> pending = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            pending.add(admitOrPark(throttleTask("wg-1", i + 1)));
        }
        Admission first = pending.get(0);
        assertEquals(4, ownerReplies.size());
        assertEquals("all are retained as PENDING_ACQUIRE", 4, queueService.retainedDepth("wg-1"));
        assertEquals(0, queueService.waitingDepth("wg-1"));
        assertEquals(
            "the stats report WAITING depth only",
            0L,
            workloadGroupService.nodeStats(Set.of("wg-1"), null).getStats().get("wg-1").getQueueCurrent()
        );
        assertFalse("a PENDING_ACQUIRE request is not queued", workloadGroupService.isQueued("wg-1", first.task.getId()));

        Releasable sharedPermit = () -> {};
        ownerReplies.get(0).onFailure(deniedMarker());
        ownerReplies.get(1).onFailure(deniedMarker());
        ownerReplies.get(2).onFailure(unavailableMarker());
        ownerReplies.get(3).onResponse(sharedPermit);
        assertFalse("the first denial parks its request", first.completed.get());
        assertTrue("a denial moves it to WAITING, so it is queued", workloadGroupService.isQueued("wg-1", first.task.getId()));
        assertRejected(pending.get(1), SHARED_QUEUE_FULL);
        assertRejected(
            pending.get(2),
            "Request throttled: workload group [wg-1-name] could not check its shared limit of 1 concurrent requests "
                + "(cluster-wide throttle unavailable), and its request queue is full."
        );
        assertSame("a grant admits its request", sharedPermit, pending.get(3).permit.get());
        assertTrue("with the throttle charge", pending.get(3).task.isThrottleCounted());
        assertEquals("only the denial that moved to WAITING is waiting", 1, queueService.waitingDepth("wg-1"));
        assertEquals(1, queueService.retainedDepth("wg-1"));
        assertCounts(2, 2, 0);
        assertEquals("so no wait is recorded yet", 0, state.getQueueWaitTimeMillis());

        // A ticket's grant admits the waiting request, and only that admission ends its wait.
        assertTrue(queueService.admitWithPermit(groupBucket("wg-1"), () -> {}).isPresent());
        assertEquals(1, first.completions.get());
        assertNotNull(first.permit.get());
        assertTrue(first.task.isThrottleCounted());
        assertFalse("an admitted request is no longer queued", workloadGroupService.isQueued("wg-1", first.task.getId()));
        assertEquals("the wait ends exactly once", 1, state.getQueueCompletions());
        assertEquals(0, queueService.waitingDepth("wg-1"));
    }

    public void testUnavailableSharedTierParksUntilTheTopUpTicketsIt() {
        // An unanswered or failed probe parks the request as WAITING instead of rejecting it, and it never runs untracked.
        // No ticket serves it yet, so the maintenance pass tickets its bucket, and the ticket's grant admits it.
        WorkloadGroupQueueService queueService = newDirectQueueService();
        WorkloadGroupSharedThrottleService shared = stubbedSharedService(sharedOnlyGroup());
        WorkloadGroupState state = mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1");
        for (Exception refusal : List.of(unavailableMarker(), new IllegalStateException("boom"))) {
            stubAcquire(shared, listener -> listener.onFailure(refusal));

            Admission parked = admitOrPark("wg-1");
            assertFalse("neither admitted nor rejected after " + refusal, parked.completed.get());
            assertEquals("it parks as WAITING", 1, queueService.waitingDepth("wg-1"));
            assertFalse("not admitted, so not counted against a throttle", parked.task.isThrottleCounted());
            assertEquals(0, state.getTotalThrottled());
            assertEquals(0, state.getQueueRejections());

            Mockito.clearInvocations(shared);
            shared.maintain();
            verify(shared).ensureTickets(groupBucket("wg-1"));

            assertTrue(queueService.admitWithPermit(groupBucket("wg-1"), () -> {}).isPresent());
            assertEquals(1, parked.completions.get());
            assertNotNull(parked.permit.get());
            assertTrue(parked.task.isThrottleCounted());
            assertEquals(0, queueService.waitingDepth("wg-1"));
        }
        assertEquals("each admission ends its wait once", 2, state.getQueueCompletions());
    }

    public void testNodePermitsAdmitARequestStillWaitingForItsSharedAcquire() {
        // A new arrival gives a free node permit to a pending request of its bucket, and a completing request hands it its
        // node permit. The acquire's late outcome then finds the request gone, and a late grant's shared permit is returned.
        WorkloadGroupQueueService queueService = newDirectQueueService();
        WorkloadGroupSharedThrottleService shared = stubbedSharedService(nodeAndSharedGroup(1));
        Admission running = admitOrPark("wg-1");
        assertNotNull("the first request takes the only node permit", running.permit.get());
        List<ActionListener<Releasable>> ownerReplies = new ArrayList<>();
        stubAcquire(shared, ownerReplies::add);
        Admission first = admitOrPark("wg-1");
        assertEquals("it waits for its shared acquire's outcome", 1, queueService.retainedDepth("wg-1"));
        assertEquals(0, queueService.waitingDepth("wg-1"));

        // A node_limit increase adds a node permit, which the next arrival gives to the request retained before it.
        stubClusterStateWithGroup(nodeAndSharedGroup(2));
        Admission arrival = admitOrPark("wg-1");
        assertNotNull("the free node permit admits the queued request", first.permit.get());
        assertTrue(first.task.isThrottleCounted());
        assertFalse("the arrival waits for its own shared acquire's outcome", arrival.completed.get());

        running.permit.get().close();
        assertNotNull("the completing request hands its node permit to the arrival", arrival.permit.get());
        assertTrue(arrival.task.isThrottleCounted());
        assertEquals(0, queueService.retainedDepth("wg-1"));

        AtomicInteger sharedPermitCloses = new AtomicInteger();
        ownerReplies.get(0).onResponse(sharedPermitCloses::incrementAndGet);
        assertEquals("the late grant's unused shared permit is returned", 1, sharedPermitCloses.get());
        ownerReplies.get(1).onFailure(deniedMarker());
        assertEquals("a late outcome completes neither request again", 1, first.completions.get());
        assertEquals(1, arrival.completions.get());
        assertEquals(0, queueService.retainedDepth("wg-1"));
        WorkloadGroupState state = mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1");
        assertEquals(0, state.getTotalThrottled());
        assertEquals("neither request waited", 0, state.getQueueCompletions());

        // A request the shared tier could not answer parks, and the node permit a completing request hands its bucket admits it.
        stubAcquire(shared, listener -> listener.onFailure(unavailableMarker()));
        Admission parked = admitOrPark("wg-1");
        assertFalse(parked.completed.get());
        assertEquals(1, queueService.waitingDepth("wg-1"));
        first.permit.get().close();
        assertEquals("the freed node permit admits the parked request", 1, parked.completions.get());
        assertTrue(parked.task.isThrottleCounted());
        assertCounts(0, 0, 1);
    }

    public void testSearchPoolRejectionIsPassedThroughAndNeverParks() {
        // A search-pool rejection of a parkable request's acquire hand-off is the pool's own 429. It is not a shared-limit
        // denial, so it must not park the request or count a throttle.
        WorkloadGroupQueueService queueService = newDirectQueueService();
        WorkloadGroupSharedThrottleService shared = stubbedSharedService(sharedOnlyGroup());
        OpenSearchRejectedExecutionException poolRejection = new OpenSearchRejectedExecutionException("search pool full");
        stubAcquire(shared, listener -> listener.onFailure(poolRejection));

        Admission rejected = admitOrPark("wg-1");
        assertSame("the pool's rejection reaches the client unchanged", poolRejection, rejected.failure.get());
        assertEquals(0, queueService.retainedDepth("wg-1"));
        WorkloadGroupState state = mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1");
        assertEquals(0, state.getQueueRejections());
        assertEquals("not a throttle breach", 0, state.getTotalThrottled());
    }

    public void testFullRetainedCeilingStillAsksTheOwnerWithoutQueueing() {
        // A request the full group ceiling cannot retain still asks the owner, so a grant admits it. A denial or an
        // unavailable shared tier gets the queue-full 429 and counts a queue rejection, since the request would have waited.
        WorkloadGroupQueueService queueService = newDirectQueueService();
        WorkloadGroupSharedThrottleService shared = stubbedSharedService(sharedOnlyGroup());
        AtomicInteger noisyAdmissions = new AtomicInteger();
        for (int i = 0; i < WorkloadGroupQueueSettings.MAX_GROUP_QUEUE_DEPTH; i++) {
            registerPendingRequest(queueService, "wg-1", "wg-1:username:noisy-" + (i % 10), noisyAdmissions);
        }
        Releasable permit = () -> {};
        stubAcquire(shared, listener -> listener.onResponse(permit));
        Admission granted = admitOrPark("wg-1");
        assertSame("a full queue must not reject a request the owner admits", permit, granted.permit.get());
        assertTrue(granted.task.isThrottleCounted());
        WorkloadGroupState state = mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1");
        assertEquals(0, state.getQueueRejections());

        stubAcquire(shared, listener -> listener.onFailure(deniedMarker()));
        Admission denied = admitOrPark("wg-1");
        assertEquals(1, denied.completions.get());
        assertEquals(
            "Request throttled: workload group [wg-1-name] reached its shared limit of 1 concurrent requests, "
                + "and its request queue is full.",
            denied.failure.get().getMessage()
        );
        assertEquals(1, state.getQueueRejections());

        stubAcquire(shared, listener -> listener.onFailure(unavailableMarker()));
        Admission unavailable = admitOrPark("wg-1");
        assertEquals(1, unavailable.completions.get());
        assertEquals(
            "Request throttled: workload group [wg-1-name] could not check its shared limit of 1 concurrent requests "
                + "(cluster-wide throttle unavailable), and its request queue is full.",
            unavailable.failure.get().getMessage()
        );
        assertEquals(2, state.getQueueRejections());
        assertEquals(2, state.getTotalThrottled());
        verify(shared, never()).ensureTickets(anyString());
    }

    public void testNoEligibleOwnerAdmitsASharedOnlyGroupsWaitingRequestsUntracked() throws Exception {
        // With no eligible owner, shared_limit counts as unset, so a shared-only group has no tier that applies. The service
        // loop's sweep runs its WAITING requests untracked, as a new arrival would run, and the release log says why.
        WorkloadGroupQueueService queueService = newDirectQueueService();
        WorkloadGroupSharedThrottleService shared = stubbedSharedService(sharedOnlyGroup());
        stubAcquire(shared, listener -> listener.onFailure(deniedMarker()));
        Admission waiting = admitOrPark("wg-1");
        assertEquals(1, queueService.waitingDepth("wg-1"));
        WorkloadGroupState state = mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1");
        assertEquals(0, state.getQueueCompletions());

        doReturn(false).when(shared).hasEligibleOwner();
        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(WorkloadGroupNodeThrottleService.class))) {
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation(
                    "the release names the missing owner",
                    WorkloadGroupNodeThrottleService.class.getName(),
                    Level.WARN,
                    "Released 1 queued request(s) for workload group [wg-1]: no node can own its shared_limit bucket."
                )
            );
            workloadGroupService.doRun();
            appender.assertAllExpectationsMatched();
        }

        assertEquals(1, waiting.completions.get());
        assertNotNull(waiting.permit.get());
        assertFalse("an untracked admission carries no throttle charge", waiting.task.isThrottleCounted());
        assertEquals(0, queueService.retainedDepth("wg-1"));
        assertEquals(0, state.getTotalThrottled());
        assertEquals("the untracked release ends its wait once", 1, state.getQueueCompletions());
    }

    public void testInvalidQueueConfigDisablesQueueingButKeepsThrottling() throws IOException {
        // The wire read accepts a queue config this node rejects (timeout is unknown here). It must turn queueing off and
        // keep throttling on, not fail open.
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        Settings invalidQueue = Settings.builder().put("size_per_bucket", 5).put("timeout", "30s").build();
        stubAndApplyGroup(deserializedThrottledGroup("wg-1", Settings.builder().put("node_limit", 1).build(), invalidQueue));

        assertNotNull(admitOrPark("wg-1").permit.get());
        Admission rejected = admitOrPark("wg-1");
        assertTrue(rejected.failure.get() instanceof OpenSearchRejectedExecutionException);
        assertEquals(
            "Request throttled: workload group [wg-1-name] reached its per-node limit of 1 concurrent requests.",
            rejected.failure.get().getMessage()
        );
        assertEquals(0, queueService.waitingDepth("wg-1"));
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getQueueRejections());
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
    }

    public void testAcquireThrottleReturnsNullWhenNodeLimitUnset() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        stubClusterStateWithGroup(throttledGroup("wg-1", Settings.EMPTY)); // throttling not configured
        assertNull(acquireThrottle("wg-1", null));
    }

    public void testAcquireThrottleReturnsNullWhenNodeLimitIsZero() throws IOException {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("node_limit", 0).build();
        // Deserialization can keep a zero limit; admission must treat it as disabled before reaching the tracker.
        stubClusterStateWithGroup(deserializedThrottledGroup("wg-1", throttling));

        assertNull(acquireThrottle("wg-1", null));
        assertNull(acquireThrottle("wg-1", null));
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
    }

    public void testAcquireThrottleFailsOpenForUnsupportedThrottlingSchema() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        Map<String, Settings> unsupportedConfigs = Map.of(
            "explicit-group",
            Settings.builder().put("by", "group").put("node_limit", 1).build(),
            "legacy-attribute",
            Settings.builder().put("attribute", "username").put("node_limit", 1).build()
        );

        for (Map.Entry<String, Settings> entry : unsupportedConfigs.entrySet()) {
            WorkloadGroup workloadGroup = Mockito.mock(WorkloadGroup.class);
            MutableWorkloadGroupFragment fragment = Mockito.mock(MutableWorkloadGroupFragment.class);
            when(workloadGroup.get_id()).thenReturn(entry.getKey());
            when(workloadGroup.getMutableWorkloadGroupFragment()).thenReturn(fragment);
            when(fragment.getThrottling()).thenReturn(entry.getValue());
            stubClusterStateWithGroup(workloadGroup);

            assertNull(acquireThrottle(entry.getKey(), "username|alice"));
            assertNull(acquireThrottle(entry.getKey(), "username|alice"));
        }
    }

    public void testAcquireThrottleReturnsNullWhenWlmDisabled() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.DISABLED);
        assertNull(acquireThrottle("wg-1", null));
    }

    public void testAcquireThrottleRejectsAtLimitAndIncrementsStat() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling));

        Releasable permit = acquireThrottle("wg-1", null); // first admit succeeds
        assertNotNull(permit);
        // second admit hits node_limit of 1 -> 429 + total_throttled incremented. With no queue configured, the message has
        // no queue wording and no queue rejection is counted.
        OpenSearchRejectedExecutionException e = expectThrows(
            OpenSearchRejectedExecutionException.class,
            () -> acquireThrottle("wg-1", null)
        );
        assertEquals("Request throttled: workload group [wg-1-name] reached its per-node limit of 1 concurrent requests.", e.getMessage());
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getQueueRejections());

        // releasing the first permit frees the slot so a subsequent acquire succeeds
        permit.close();
        assertNotNull(acquireThrottle("wg-1", null));
    }

    public void testSearchGateReleasesPermitBeforeNotifying() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroup throttled = throttledGroup("wg-1", Settings.builder().put("node_limit", 1).build());
        stubClusterStateWithGroup(throttled);
        // Apply the group so the throttle policy is active.
        applyWorkloadGroups(Map.of(), Map.of("wg-1", throttled));

        AtomicReference<ActionListener<String>> admittedListener = new AtomicReference<>();
        AtomicReference<Releasable> admittedFromCompletion = new AtomicReference<>();
        activeSearchGate().execute(
            throttleTask("wg-1"),
            new SearchRequest(),
            ActionListener.<String>wrap(response -> admittedFromCompletion.set(acquireThrottle("wg-1", null)), e -> {
                throw new AssertionError("unexpected failure", e);
            }),
            admittedListener::set
        );
        assertNotNull("an admitted request must run", admittedListener.get());
        // The running request holds the only slot.
        expectThrows(OpenSearchRejectedExecutionException.class, () -> acquireThrottle("wg-1", null));

        admittedListener.get().onResponse("done");
        // Work started from the completion listener (an _msearch's next sub-search) finds the slot already free.
        assertNotNull(admittedFromCompletion.get());
        admittedFromCompletion.get().close();
    }

    public void testSearchGateRejectsAGroupOverItsResourceLimit() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        when(mockWorkloadManagementSettings.getNodeLevelMemoryRejectionThreshold()).thenReturn(0.8);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroup group = throttledGroup("wg-1", Settings.EMPTY); // memory limit 0.5, no throttling
        stubClusterStateWithGroup(group);
        applyWorkloadGroups(Map.of(), Map.of("wg-1", group));
        WorkloadGroupState state = mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1");
        // Above the normalised threshold of 0.5 * 0.8 = 0.4.
        state.getResourceState().get(ResourceType.MEMORY).setLastRecordedUsage(0.9);

        WorkloadGroupTask task = throttleTask("wg-1");
        AtomicBoolean ran = new AtomicBoolean();
        AtomicReference<Exception> failure = new AtomicReference<>();
        activeSearchGate().execute(
            task,
            new SearchRequest(),
            ActionListener.<String>wrap(response -> fail("must not succeed"), e -> assertTrue(failure.compareAndSet(null, e))),
            listener -> ran.set(true)
        );
        workloadGroupService.onTaskCompleted(task);

        assertFalse("a rejected request must not run", ran.get());
        assertTrue(failure.get() instanceof OpenSearchRejectedExecutionException);
        assertEquals(1, state.getTotalRejections());
        assertEquals("a rejected task is not a completion", 0, state.getTotalCompletions());
    }

    public void testEnforcesResourceLimitsAndConfiguresThrottling() {
        WorkloadGroup throttled = throttledGroup("wg-1", Settings.builder().put("node_limit", 1).build());
        stubClusterStateWithGroup(throttled);
        assertTrue(workloadGroupService.enforcesResourceLimits("wg-1"));
        assertTrue(workloadGroupService.configuresThrottling("wg-1"));
        assertFalse("no such group", workloadGroupService.enforcesResourceLimits("missing"));
        assertFalse(workloadGroupService.configuresThrottling("missing"));
        assertFalse(workloadGroupService.enforcesResourceLimits(null));
        assertFalse(workloadGroupService.configuresThrottling(WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get()));

        stubClusterStateWithGroup(throttledGroup("wg-1", Settings.EMPTY, MutableWorkloadGroupFragment.ResiliencyMode.SOFT));
        assertTrue("a SOFT group can reject under node duress", workloadGroupService.enforcesResourceLimits("wg-1"));
        assertFalse(workloadGroupService.configuresThrottling("wg-1"));

        stubClusterStateWithGroup(throttledGroup("wg-1", Settings.EMPTY, MutableWorkloadGroupFragment.ResiliencyMode.MONITOR));
        assertFalse("a MONITOR group never rejects", workloadGroupService.enforcesResourceLimits("wg-1"));
        assertFalse(workloadGroupService.configuresThrottling("wg-1"));
    }

    public void testSearchGateRejectsWithoutRunningTheRequest() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroup throttled = throttledGroup("wg-1", Settings.builder().put("node_limit", 1).build());
        stubClusterStateWithGroup(throttled);
        // Apply the group so the throttle policy is active.
        applyWorkloadGroups(Map.of(), Map.of("wg-1", throttled));
        Releasable held = acquireThrottle("wg-1", null);

        AtomicBoolean ran = new AtomicBoolean();
        AtomicReference<Exception> failure = new AtomicReference<>();
        activeSearchGate().execute(
            throttleTask("wg-1"),
            new SearchRequest(),
            ActionListener.<String>wrap(
                response -> fail("must not succeed"),
                e -> assertTrue("notified more than once", failure.compareAndSet(null, e))
            ),
            listener -> ran.set(true)
        );
        assertFalse("a throttled request must not run", ran.get());
        assertTrue(failure.get() instanceof OpenSearchRejectedExecutionException);
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
        held.close();
    }

    public void testSearchGateRunsWithoutAChargeWhenNotThrottled() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroup unthrottled = throttledGroup("wg-1", Settings.EMPTY);
        stubClusterStateWithGroup(unthrottled);
        // The resource-limit policy runs; the throttle is skipped because no group configures throttling.
        applyWorkloadGroups(Map.of(), Map.of("wg-1", unthrottled));
        assertFalse(workloadGroupService.isThrottlingActive());
        AtomicReference<String> response = new AtomicReference<>();
        activeSearchGate().execute(throttleTask("wg-1"), new SearchRequest(), ActionListener.<String>wrap(response::set, e -> {
            throw new AssertionError("unexpected failure", e);
        }), listener -> listener.onResponse("done"));
        assertEquals("done", response.get());
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
    }

    public void testSearchGateRunsTheRequestDirectlyWhileWlmIsDisabled() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.DISABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroup group = throttledGroup("wg-1", Settings.builder().put("node_limit", 1).build());
        stubClusterStateWithGroup(group);
        applyWorkloadGroups(Map.of(), Map.of("wg-1", group));
        mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getResourceState().get(ResourceType.MEMORY).setLastRecordedUsage(0.9);
        AtomicReference<String> response = new AtomicReference<>();
        activeSearchGate().execute(throttleTask("wg-1"), new SearchRequest(), ActionListener.<String>wrap(response::set, e -> {
            throw new AssertionError("unexpected failure", e);
        }), listener -> listener.onResponse("done"));
        assertEquals("done", response.get());
        WorkloadGroupState state = mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1");
        assertEquals("over its limit, but WLM is disabled", 0, state.getTotalRejections());
        assertEquals(0, state.getTotalThrottled());
    }

    private SearchExecutionGate activeSearchGate() {
        return new SearchExecutionGate(new WorkloadGroupSearchAdmission(workloadGroupService, Mockito.mock(TaskManager.class)));
    }

    public void testAcquireThrottleMonitorModeObservesWithoutRejecting() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling, MutableWorkloadGroupFragment.ResiliencyMode.MONITOR));

        assertNotNull(acquireThrottle("wg-1", null)); // first admit takes the only slot
        // MONITOR admits over-limit requests and counts them in total_would_throttle, not total_throttled.
        assertNull(acquireThrottle("wg-1", null));
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalWouldThrottle());
    }

    public void testAcquireThrottleMonitorModeDoesNotDoubleCountNestedSearch() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling, MutableWorkloadGroupFragment.ResiliencyMode.MONITOR));

        try (Releasable occupyingPermit = acquireThrottlePermitSync(throttleTask("wg-1"), () -> false)) {
            assertNotNull(occupyingPermit);
            WorkloadGroupTask outer = throttleTask("wg-1");
            assertNull(acquireThrottlePermitSync(outer, () -> false));
            assertTrue(outer.isThrottleCounted());

            WorkloadGroupTask nested = throttleTask("wg-1");
            assertNull(acquireThrottlePermitSync(nested, outer::isThrottleCounted));
            assertTrue(nested.isThrottleCounted());
            assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalWouldThrottle());
            assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());

            WorkloadGroupTask independent = throttleTask("wg-1");
            assertNull(acquireThrottlePermitSync(independent, () -> false));
            assertEquals(2, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalWouldThrottle());
        }
    }

    public void testAcquireThrottleEnforcedModeDoesNotCountWouldThrottle() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling, MutableWorkloadGroupFragment.ResiliencyMode.ENFORCED));

        assertNotNull(acquireThrottle("wg-1", null));
        // total_would_throttle is exclusive to MONITOR.
        expectThrows(OpenSearchRejectedExecutionException.class, () -> acquireThrottle("wg-1", null));
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalWouldThrottle());
    }

    public void testAcquireThrottleSoftModeStillRejects() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling, MutableWorkloadGroupFragment.ResiliencyMode.SOFT));

        assertNotNull(acquireThrottle("wg-1", null));
        // Only MONITOR is observe-only; SOFT enforces the throttle like ENFORCED does.
        expectThrows(OpenSearchRejectedExecutionException.class, () -> acquireThrottle("wg-1", null));
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
    }

    public void testAcquireThrottleUsernameKeepsPerUserBuckets() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("by", "username").put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling));

        // alice takes her single slot; a second alice request is rejected.
        Releasable alice = acquireThrottle("wg-1", "username|alice");
        assertNotNull(alice);
        expectThrows(OpenSearchRejectedExecutionException.class, () -> acquireThrottle("wg-1", "username|alice"));
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());

        // bob is a different bucket, so he is admitted even while alice is at her limit.
        Releasable bob = acquireThrottle("wg-1", "username|bob");
        assertNotNull(bob);

        // releasing alice frees her bucket
        alice.close();
        assertNotNull(acquireThrottle("wg-1", "username|alice"));
    }

    public void testAcquireThrottleUsernameWithCommaDoesNotCollide() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("by", "username").put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling));

        String delim = WorkloadGroupTask.WORKLOAD_GROUP_PRINCIPAL_VALUE_DELIMITER;
        // principal for user "a,b" with a role token appended
        String userAB = "username|a,b" + delim + "role|admin";
        // user "a" is a genuinely different principal
        String userA = "username|a";

        Releasable ab = acquireThrottle("wg-1", userAB); // fills "a,b" bucket
        assertNotNull(ab);
        // user "a" must NOT be treated as the same bucket as "a,b" -> still admitted
        assertNotNull(acquireThrottle("wg-1", userA));
        // a second "a,b" request hits the "a,b" bucket limit -> rejected
        expectThrows(OpenSearchRejectedExecutionException.class, () -> acquireThrottle("wg-1", userAB));
    }

    public void testAcquireThrottleRolePicksMatchingSubfieldFromMultiTokenPrincipal() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("by", "role").put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling));

        // A principal header may carry both subfields; the role bucket must key off the role token only.
        String delim = WorkloadGroupTask.WORKLOAD_GROUP_PRINCIPAL_VALUE_DELIMITER;
        assertNotNull(acquireThrottle("wg-1", "username|alice" + delim + "role|admin"));
        expectThrows(OpenSearchRejectedExecutionException.class, () -> acquireThrottle("wg-1", "username|bob" + delim + "role|admin"));
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
    }

    public void testAcquireThrottleRoleBucketIsStableAcrossTokenOrder() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("by", "role").put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling));

        // The same roles in any order must land in the same bucket.
        String delim = WorkloadGroupTask.WORKLOAD_GROUP_PRINCIPAL_VALUE_DELIMITER;
        assertNotNull(acquireThrottle("wg-1", "role|admin" + delim + "role|analyst"));
        expectThrows(OpenSearchRejectedExecutionException.class, () -> acquireThrottle("wg-1", "role|analyst" + delim + "role|admin"));
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
    }

    public void testAcquireThrottleRoleKeepsPerRoleBuckets() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("by", "role").put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling));

        String delim = WorkloadGroupTask.WORKLOAD_GROUP_PRINCIPAL_VALUE_DELIMITER;
        Releasable analyst = acquireThrottle("wg-1", "username|alice" + delim + "role|analyst");
        assertNotNull(analyst);
        expectThrows(OpenSearchRejectedExecutionException.class, () -> acquireThrottle("wg-1", "username|bob" + delim + "role|analyst"));

        assertNotNull(acquireThrottle("wg-1", "username|carol" + delim + "role|admin"));
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());

        analyst.close();
        assertNotNull(acquireThrottle("wg-1", "username|bob" + delim + "role|analyst"));
    }

    /** {@code by: role} charges only the smallest role, so it does not cap a role (documented limitation). */
    public void testAcquireThrottleRoleChargesOnlySmallestRole() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("by", "role").put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling));

        String delim = WorkloadGroupTask.WORKLOAD_GROUP_PRINCIPAL_VALUE_DELIMITER;
        // Charged to all_access, not readall.
        assertNotNull(acquireThrottle("wg-1", "role|all_access" + delim + "role|readall"));
        // readall's bucket is still empty.
        assertNotNull(acquireThrottle("wg-1", "role|readall"));
        expectThrows(OpenSearchRejectedExecutionException.class, () -> acquireThrottle("wg-1", "role|all_access" + delim + "role|zzz"));
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
    }

    public void testAcquireThrottleFailsOpenWhenPrincipalMissingForRole() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("by", "role").put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling));

        assertNull(acquireThrottle("wg-1", null));
        assertNull(acquireThrottle("wg-1", ""));
        assertNull(acquireThrottle("wg-1", "username|alice")); // no role token
        assertNull(acquireThrottle("wg-1", "role|")); // empty role value
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());

        // Control: proves the nulls above are fail-open, not throttling being off.
        assertNotNull(acquireThrottle("wg-1", "role|admin"));
        expectThrows(OpenSearchRejectedExecutionException.class, () -> acquireThrottle("wg-1", "role|admin"));
    }

    public void testThrottleRejectionNamesGroupAndByValue() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("by", "username").put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling));

        assertNotNull(acquireThrottle("wg-1", "username|alice"));
        OpenSearchRejectedExecutionException e = expectThrows(
            OpenSearchRejectedExecutionException.class,
            () -> acquireThrottle("wg-1", "username|alice")
        );
        // The operator (and the caller) must be able to tell which group and which principal was throttled.
        assertTrue(e.getMessage(), e.getMessage().contains("workload group [wg-1-name]"));
        assertTrue(e.getMessage(), e.getMessage().contains("username [alice]"));
        assertTrue(e.getMessage(), e.getMessage().contains("per-node limit of 1"));
    }

    public void testThrottleRejectionForWholeGroupOmitsByClause() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling));

        assertNotNull(acquireThrottle("wg-1", null));
        OpenSearchRejectedExecutionException e = expectThrows(
            OpenSearchRejectedExecutionException.class,
            () -> acquireThrottle("wg-1", null)
        );
        assertTrue(e.getMessage(), e.getMessage().contains("workload group [wg-1-name]"));
        assertFalse(e.getMessage(), e.getMessage().contains(" for group "));
    }

    public void testIncrementFailuresForUntaggedRequestDoesNotThrow() {
        // The failure listener passes null for an untagged request, and ConcurrentHashMap rejects null keys.
        workloadGroupService.incrementFailuresFor(null);
        assertEquals(
            1,
            mockWorkloadGroupsStateAccessor.getWorkloadGroupState(WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get()).getFailures()
        );
    }

    public void testAcquireThrottleFailsOpenWhenPrincipalMissingForUsername() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("by", "username").put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling));

        // No principal (e.g. security plugin not installed) or no matching subfield -> not throttled (fail open).
        assertNull(acquireThrottle("wg-1", null));
        assertNull(acquireThrottle("wg-1", ""));
        assertNull(acquireThrottle("wg-1", "role|admin")); // no username token
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
    }

    /**
     * A failure while recording the total_throttled stat must NOT swallow the rejection and admit the over-limit
     * request. Whether the state map lookup returns null (group not yet registered / just deleted) or throws, the
     * 429 must still propagate.
     */
    public void testAcquireThrottleStillRejectsWhenStatUpdateFails() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        Settings throttling = Settings.builder().put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling));

        // state map with no entry for wg-1 (as during the state-registration lag) -> raw get(id) returns null
        WorkloadGroupsStateAccessor emptyMapAccessor = Mockito.mock(WorkloadGroupsStateAccessor.class);
        when(emptyMapAccessor.getWorkloadGroupStateMap()).thenReturn(new HashMap<>());
        WorkloadGroupService serviceWithNullState = new WorkloadGroupService(
            mockCancellationService,
            mockClusterService,
            mockThreadPool,
            mockWorkloadManagementSettings,
            mockNodeDuressTrackers,
            emptyMapAccessor,
            new HashSet<>(),
            new HashSet<>()
        );

        assertNotNull(acquireThrottle(serviceWithNullState, "wg-1", null)); // first admit fills the single slot
        // second acquire is over the limit; a null state must not let the stat update swallow the 429
        expectThrows(OpenSearchRejectedExecutionException.class, () -> acquireThrottle(serviceWithNullState, "wg-1", null));

        // accessor whose state-map lookup throws must also still propagate the 429
        WorkloadGroupsStateAccessor throwingStateAccessor = Mockito.mock(WorkloadGroupsStateAccessor.class);
        when(throwingStateAccessor.getWorkloadGroupStateMap()).thenThrow(new RuntimeException("state map race"));
        WorkloadGroupService serviceWithThrowingState = new WorkloadGroupService(
            mockCancellationService,
            mockClusterService,
            mockThreadPool,
            mockWorkloadManagementSettings,
            mockNodeDuressTrackers,
            throwingStateAccessor,
            new HashSet<>(),
            new HashSet<>()
        );

        assertNotNull(acquireThrottle(serviceWithThrowingState, "wg-1", null)); // fills the single slot
        expectThrows(OpenSearchRejectedExecutionException.class, () -> acquireThrottle(serviceWithThrowingState, "wg-1", null));
    }

    /**
     * During the state-registration lag a node can enforce a new group's limit before its clusterChanged() registers
     * the state. The rejection stat must not be misattributed to the DEFAULT group in that window.
     */
    public void testAcquireThrottleDoesNotMisattributeToDefaultDuringRegistrationLag() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        Settings throttling = Settings.builder().put("node_limit", 1).build();
        stubClusterStateWithGroup(throttledGroup("wg-1", throttling));

        // DEFAULT group state exists, but wg-1 is NOT yet registered (registration lag).
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup(WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get());

        assertNotNull(acquireThrottle("wg-1", null)); // fills the single slot
        expectThrows(OpenSearchRejectedExecutionException.class, () -> acquireThrottle("wg-1", null));

        // the rejection must NOT have landed on the DEFAULT group
        assertEquals(
            0,
            mockWorkloadGroupsStateAccessor.getWorkloadGroupState(WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get())
                .getTotalThrottled()
        );
    }

    public void testSharedTierOverflowEnforcesClusterLimit() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("node_limit", 1).put("shared_limit", 1).build();
        stubLocalSharedService(throttledGroup("wg-1", throttling));

        WorkloadGroupTask firstTask = throttleTask("wg-1");
        Releasable localPermit = acquireThrottlePermitSync(firstTask, () -> false);
        assertNotNull(localPermit);
        assertTrue(firstTask.isThrottleCounted());

        WorkloadGroupTask secondTask = throttleTask("wg-1");
        Releasable sharedPermit = acquireThrottlePermitSync(secondTask, () -> false);
        assertNotNull(sharedPermit);
        assertTrue(secondTask.isThrottleCounted());

        WorkloadGroupTask thirdTask = throttleTask("wg-1");
        OpenSearchRejectedExecutionException rejection = expectThrows(
            OpenSearchRejectedExecutionException.class,
            () -> acquireThrottlePermitSync(thirdTask, () -> false)
        );
        assertEquals(
            "Request throttled: workload group [wg-1-name] reached its per-node limit of 1 and shared limit of 1 concurrent requests.",
            rejection.getMessage()
        );
        assertFalse(thirdTask.isThrottleCounted());
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());

        sharedPermit.close();
        Releasable replacement = acquireThrottlePermitSync(throttleTask("wg-1"), () -> false);
        assertNotNull(replacement);
        replacement.close();
        localPermit.close();
    }

    public void testSharedTierSupportsSharedOnlyAndZeroNodeLimit() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        for (Settings throttling : new Settings[] {
            Settings.builder().put("shared_limit", 1).build(),
            Settings.builder().put("node_limit", 0).put("shared_limit", 1).build() }) {
            stubLocalSharedService(throttledGroup("wg-1", throttling));
            Releasable permit = acquireThrottlePermitSync(throttleTask("wg-1"), () -> false);
            assertNotNull(permit);
            expectThrows(OpenSearchRejectedExecutionException.class, () -> acquireThrottlePermitSync(throttleTask("wg-1"), () -> false));
            permit.close();
        }
    }

    public void testSharedTierInheritsParentCharge() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        stubLocalSharedService(throttledGroup("wg-1", Settings.builder().put("shared_limit", 1).build()));

        WorkloadGroupTask root = throttleTask("wg-1");
        Releasable rootPermit = acquireThrottlePermitSync(root, () -> false);
        assertNotNull(rootPermit);
        WorkloadGroupTask nested = throttleTask("wg-1");
        assertNull(acquireThrottlePermitSync(nested, root::isThrottleCounted));
        assertTrue(nested.isThrottleCounted());
        WorkloadGroupTask grandchild = throttleTask("wg-1");
        assertNull(acquireThrottlePermitSync(grandchild, nested::isThrottleCounted));
        assertTrue(grandchild.isThrottleCounted());
        expectThrows(OpenSearchRejectedExecutionException.class, () -> acquireThrottlePermitSync(throttleTask("wg-1"), () -> false));
        rootPermit.close();
    }

    public void testSharedOnlyGroupIsNotThrottledWithoutAnEligibleOwner() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        stubLocalSharedService(
            throttledGroup("wg-1", Settings.builder().put("shared_limit", 1).build()),
            Set.of(DiscoveryNodeRole.CLUSTER_MANAGER_ROLE)
        );

        // No node counts shared_limit, so the group acts as if it had none: every request runs, uncounted.
        for (int i = 0; i < 3; i++) {
            WorkloadGroupTask task = throttleTask("wg-1");
            assertNull(acquireThrottlePermitSync(task, () -> false));
            assertFalse(task.isThrottleCounted());
        }
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
    }

    public void testNodeLimitAloneDecidesWithoutAnEligibleOwner() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        stubLocalSharedService(
            throttledGroup("wg-1", Settings.builder().put("node_limit", 1).put("shared_limit", 5).build()),
            Set.of(DiscoveryNodeRole.CLUSTER_MANAGER_ROLE)
        );

        Releasable nodePermit = acquireThrottlePermitSync(throttleTask("wg-1"), () -> false);
        assertNotNull(nodePermit);
        // Rejected by node_limit alone, as if shared_limit were unset, rather than reported as an unavailable shared tier.
        OpenSearchRejectedExecutionException rejection = expectThrows(
            OpenSearchRejectedExecutionException.class,
            () -> acquireThrottlePermitSync(throttleTask("wg-1"), () -> false)
        );
        assertEquals(
            "Request throttled: workload group [wg-1-name] reached its per-node limit of 1 concurrent requests.",
            rejection.getMessage()
        );
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
        nodePermit.close();
        Releasable next = acquireThrottlePermitSync(throttleTask("wg-1"), () -> false);
        assertNotNull("the freed node permit admits the next request", next);
        next.close();
    }

    public void testNodeLimitBreachParksWithoutAnEligibleOwner() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        WorkloadGroupQueueService queueService = newDirectQueueService();
        stubLocalSharedService(
            queueingGroup("wg-1", Settings.builder().put("node_limit", 1).put("shared_limit", 5).build(), queueOf(5)),
            Set.of(DiscoveryNodeRole.CLUSTER_MANAGER_ROLE)
        );

        Admission holder = admitOrPark("wg-1");
        assertNotNull(holder.permit.get());
        // No node can own the shared bucket, so node_limit alone decides and its breach parks the request.
        Admission parked = admitOrPark("wg-1");
        assertFalse(parked.completed.get());
        assertEquals(1, queueService.waitingDepth("wg-1"));
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());

        holder.permit.get().close();
        parked.permit.get().close();
    }

    public void testSearchPoolRejectionOfSharedHandOffIsNotCountedAsThrottle() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        stubClusterStateWithGroup(throttledGroup("wg-1", Settings.builder().put("shared_limit", 1).build()));
        // The shared service delivers a search-pool rejection (not its denial marker) when the hand-off is rejected.
        WorkloadGroupSharedThrottleService sharedService = Mockito.mock(WorkloadGroupSharedThrottleService.class);
        Mockito.when(sharedService.hasEligibleOwner()).thenReturn(true);
        OpenSearchRejectedExecutionException poolRejection = new OpenSearchRejectedExecutionException("search pool full");
        Mockito.doAnswer(invocation -> {
            ActionListener<Releasable> listener = invocation.getArgument(4);
            listener.onFailure(poolRejection);
            return null;
        }).when(sharedService).acquireAsync(any(), Mockito.anyInt(), Mockito.anyLong(), Mockito.anyBoolean(), any());
        workloadGroupService.setSharedThrottleService(sharedService);

        WorkloadGroupTask task = throttleTask("wg-1");
        OpenSearchRejectedExecutionException rejection = expectThrows(
            OpenSearchRejectedExecutionException.class,
            () -> acquireThrottlePermitSync(task, () -> false)
        );
        assertSame("the pool rejection must pass through unchanged", poolRejection, rejection);
        assertEquals(
            "a pool rejection is not a throttle breach",
            0,
            mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled()
        );
    }

    public void testMonitorNeverRejectsOnSharedHandOffRejection() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        stubClusterStateWithGroup(
            throttledGroup("wg-1", Settings.builder().put("shared_limit", 1).build(), MutableWorkloadGroupFragment.ResiliencyMode.MONITOR)
        );
        WorkloadGroupSharedThrottleService sharedService = Mockito.mock(WorkloadGroupSharedThrottleService.class);
        Mockito.when(sharedService.hasEligibleOwner()).thenReturn(true);
        AtomicBoolean proceedsOnDenial = new AtomicBoolean();
        Mockito.doAnswer(invocation -> {
            proceedsOnDenial.set(invocation.getArgument(3));
            ActionListener<Releasable> listener = invocation.getArgument(4);
            // The shared service never does this for MONITOR; the caller must still not turn it into a 429.
            listener.onFailure(new OpenSearchRejectedExecutionException("search pool full"));
            return null;
        }).when(sharedService).acquireAsync(any(), Mockito.anyInt(), Mockito.anyLong(), Mockito.anyBoolean(), any());
        workloadGroupService.setSharedThrottleService(sharedService);

        WorkloadGroupTask task = throttleTask("wg-1");
        assertNull("MONITOR never rejects", acquireThrottlePermitSync(task, () -> false));
        assertTrue("MONITOR must ask the shared tier to deliver denials where the search continues", proceedsOnDenial.get());
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalWouldThrottle());
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
    }

    public void testSharedTierUsesTaskPrincipalForBuckets() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("by", "username").put("shared_limit", 1).build();
        stubLocalSharedService(throttledGroup("wg-1", throttling));

        WorkloadGroupTask alice = throttleTask("wg-1");
        alice.setThrottlePrincipal("username|alice");
        Releasable alicePermit = acquireThrottlePermitSync(alice, () -> false);
        assertNotNull(alicePermit);

        WorkloadGroupTask secondAlice = throttleTask("wg-1");
        secondAlice.setThrottlePrincipal("username|alice");
        OpenSearchRejectedExecutionException rejection = expectThrows(
            OpenSearchRejectedExecutionException.class,
            () -> acquireThrottlePermitSync(secondAlice, () -> false)
        );
        assertEquals(
            "Request throttled: workload group [wg-1-name] for username [alice] reached its shared limit of 1 concurrent requests.",
            rejection.getMessage()
        );

        WorkloadGroupTask bob = throttleTask("wg-1");
        bob.setThrottlePrincipal("username|bob");
        Releasable bobPermit = acquireThrottlePermitSync(bob, () -> false);
        assertNotNull(bobPermit);
        bobPermit.close();
        alicePermit.close();
    }

    public void testSharedTierFailsClosedWhenUnavailable() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        // No shared service wired: the shared tier cannot answer, exactly like an unreachable owner.
        stubClusterStateWithGroup(throttledGroup("wg-1", Settings.builder().put("shared_limit", 1).build()));

        WorkloadGroupTask task = throttleTask("wg-1");
        OpenSearchRejectedExecutionException rejection = expectThrows(
            OpenSearchRejectedExecutionException.class,
            () -> acquireThrottlePermitSync(task, () -> false)
        );
        assertEquals(
            "Request throttled: workload group [wg-1-name] could not check its shared limit of 1 concurrent requests "
                + "(cluster-wide throttle unavailable).",
            rejection.getMessage()
        );
        assertFalse(task.isThrottleCounted());
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
    }

    public void testSharedTierUnavailableStillAdmitsWithinNodeLimit() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        stubClusterStateWithGroup(throttledGroup("wg-1", Settings.builder().put("node_limit", 1).put("shared_limit", 1).build()));

        Releasable local = acquireThrottlePermitSync(throttleTask("wg-1"), () -> false);
        assertNotNull("the node tier is unaffected by the shared tier being unavailable", local);
        OpenSearchRejectedExecutionException rejection = expectThrows(
            OpenSearchRejectedExecutionException.class,
            () -> acquireThrottlePermitSync(throttleTask("wg-1"), () -> false)
        );
        assertEquals(
            "Request throttled: workload group [wg-1-name] reached its per-node limit of 1 concurrent requests and could not "
                + "check its shared limit of 1 concurrent requests (cluster-wide throttle unavailable).",
            rejection.getMessage()
        );
        local.close();
    }

    public void testSharedTierUnavailableInMonitorAdmitsAndCountsWouldThrottle() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        stubClusterStateWithGroup(
            throttledGroup("wg-1", Settings.builder().put("shared_limit", 1).build(), MutableWorkloadGroupFragment.ResiliencyMode.MONITOR)
        );

        WorkloadGroupTask task = throttleTask("wg-1");
        assertNull("MONITOR never rejects", acquireThrottlePermitSync(task, () -> false));
        assertTrue(task.isThrottleCounted());
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalWouldThrottle());
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
    }

    public void testUnexpectedSharedTierErrorFailsClosed() {
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        stubClusterStateWithGroup(throttledGroup("wg-1", Settings.builder().put("shared_limit", 1).build()));
        WorkloadGroupSharedThrottleService sharedService = Mockito.mock(WorkloadGroupSharedThrottleService.class);
        Mockito.when(sharedService.hasEligibleOwner()).thenReturn(true);
        Mockito.doAnswer(invocation -> {
            ActionListener<Releasable> listener = invocation.getArgument(4);
            listener.onFailure(new IllegalStateException("boom"));
            return null;
        }).when(sharedService).acquireAsync(any(), Mockito.anyInt(), Mockito.anyLong(), Mockito.anyBoolean(), any());
        workloadGroupService.setSharedThrottleService(sharedService);

        OpenSearchRejectedExecutionException rejection = expectThrows(
            OpenSearchRejectedExecutionException.class,
            () -> acquireThrottlePermitSync(throttleTask("wg-1"), () -> false)
        );
        assertEquals(
            "Request throttled: workload group [wg-1-name] could not check its shared limit of 1 concurrent requests "
                + "(cluster-wide throttle unavailable).",
            rejection.getMessage()
        );
    }

    public void testSharedMonitorDenialAdmitsAndCountsWouldThrottle() {
        // The shared tier retains a request before it asks the owner, so MONITOR takes the path without a queue, even with
        // queueing enabled.
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        mockWorkloadGroupsStateAccessor.addNewWorkloadGroup("wg-1");
        Settings throttling = Settings.builder().put("shared_limit", 1).build();
        WorkloadGroupQueueService queueService = newDirectQueueService();
        stubLocalSharedService(queueingGroup("wg-1", throttling, queueOf(5), MutableWorkloadGroupFragment.ResiliencyMode.MONITOR));

        Releasable permit = acquireThrottlePermitSync(throttleTask("wg-1"), () -> false);
        assertNotNull(permit);
        WorkloadGroupTask second = throttleTask("wg-1");
        assertNull("MONITOR never rejects", acquireThrottlePermitSync(second, () -> false));
        assertTrue(second.isThrottleCounted());
        assertEquals(1, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalWouldThrottle());
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getTotalThrottled());
        assertEquals("never parked", 0, queueService.retainedDepth("wg-1"));
        assertEquals(0, mockWorkloadGroupsStateAccessor.getWorkloadGroupState("wg-1").getQueueRejections());
        permit.close();
    }

    public void testShouldSBPHandle() {
        SearchTask task = createMockTaskWithResourceStats(SearchTask.class, 100, 200, 0, 12);
        WorkloadGroupState workloadGroupState = new WorkloadGroupState();
        Set<WorkloadGroup> activeWorkloadGroups = new HashSet<>();
        mockWorkloadGroupStateMap.put("testId", workloadGroupState);
        mockWorkloadGroupsStateAccessor = new WorkloadGroupsStateAccessor(mockWorkloadGroupStateMap);
        workloadGroupService = new WorkloadGroupService(
            mockCancellationService,
            mockClusterService,
            mockThreadPool,
            mockWorkloadManagementSettings,
            mockNodeDuressTrackers,
            mockWorkloadGroupsStateAccessor,
            activeWorkloadGroups,
            Collections.emptySet()
        );

        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);

        // Default workloadGroupId
        mockThreadPool = new TestThreadPool("workloadGroupServiceTests");
        mockThreadPool.getThreadContext()
            .putHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get());
        // we haven't set the workloadGroupId yet SBP should still track the task for cancellation
        assertTrue(workloadGroupService.shouldSBPHandle(task));
        task.setWorkloadGroupId(mockThreadPool.getThreadContext());
        assertTrue(workloadGroupService.shouldSBPHandle(task));

        mockThreadPool.shutdownNow();

        // invalid workloadGroup task
        mockThreadPool = new TestThreadPool("workloadGroupServiceTests");
        mockThreadPool.getThreadContext().putHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, "testId");
        task.setWorkloadGroupId(mockThreadPool.getThreadContext());
        assertTrue(workloadGroupService.shouldSBPHandle(task));

        // Valid workload group task but wlm not enabled
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.DISABLED);
        activeWorkloadGroups.add(
            new WorkloadGroup(
                "testWorkloadGroup",
                "testId",
                new MutableWorkloadGroupFragment(
                    MutableWorkloadGroupFragment.ResiliencyMode.ENFORCED,
                    Map.of(ResourceType.CPU, 0.10, ResourceType.MEMORY, 0.10)
                ),
                1L
            )
        );
        assertTrue(workloadGroupService.shouldSBPHandle(task));

        mockThreadPool.shutdownNow();

        // test the case when SBP should not track the task
        when(mockWorkloadManagementSettings.getWlmMode()).thenReturn(WlmMode.ENABLED);
        task = new SearchTask(1, "", "test", () -> "", null, null);
        mockThreadPool = new TestThreadPool("workloadGroupServiceTests");
        mockThreadPool.getThreadContext().putHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER, "testId");
        task.setWorkloadGroupId(mockThreadPool.getThreadContext());
        assertFalse(workloadGroupService.shouldSBPHandle(task));
    }

    private static Set<WorkloadGroup> getActiveWorkloadGroups(
        String name,
        String id,
        MutableWorkloadGroupFragment.ResiliencyMode mode,
        Map<ResourceType, Double> resourceLimits
    ) {
        WorkloadGroup testWorkloadGroup = getWorkloadGroup(name, id, mode, resourceLimits);
        Set<WorkloadGroup> activeWorkloadGroups = new HashSet<>() {
            {
                add(testWorkloadGroup);
            }
        };
        return activeWorkloadGroups;
    }

    private static WorkloadGroup getWorkloadGroup(
        String name,
        String id,
        MutableWorkloadGroupFragment.ResiliencyMode mode,
        Map<ResourceType, Double> resourceLimits
    ) {
        WorkloadGroup testWorkloadGroup = new WorkloadGroup(name, id, new MutableWorkloadGroupFragment(mode, resourceLimits), 1L);
        return testWorkloadGroup;
    }

    // This is needed to test the behavior of WorkloadGroupService#doRun method
    static class TestWorkloadGroupCancellationService extends WorkloadGroupTaskCancellationService {
        public TestWorkloadGroupCancellationService(
            WorkloadManagementSettings workloadManagementSettings,
            TaskSelectionStrategy taskSelectionStrategy,
            WorkloadGroupResourceUsageTrackerService resourceUsageTrackerService,
            WorkloadGroupsStateAccessor workloadGroupsStateAccessor,
            Collection<WorkloadGroup> activeWorkloadGroups,
            Collection<WorkloadGroup> deletedWorkloadGroups
        ) {
            super(workloadManagementSettings, taskSelectionStrategy, resourceUsageTrackerService, workloadGroupsStateAccessor);
        }

        @Override
        public void cancelTasks(
            BooleanSupplier isNodeInDuress,
            Collection<WorkloadGroup> activeWorkloadGroups,
            Collection<WorkloadGroup> deletedWorkloadGroups
        ) {

        }
    }
}
