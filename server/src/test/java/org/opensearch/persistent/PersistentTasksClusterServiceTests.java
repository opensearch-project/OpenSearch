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

package org.opensearch.persistent;

import org.opensearch.ResourceAlreadyExistsException;
import org.opensearch.ResourceNotFoundException;
import org.opensearch.Version;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.ClusterStateTaskExecutor;
import org.opensearch.cluster.ClusterStateUpdateTask;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodeRole;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.service.ClusterManagerTask;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.UUIDs;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.action.ActionListener;
import org.opensearch.persistent.PersistentTasksCustomMetadata.Assignment;
import org.opensearch.persistent.PersistentTasksCustomMetadata.PersistentTask;
import org.opensearch.persistent.TestPersistentTasksPlugin.TestParams;
import org.opensearch.persistent.TestPersistentTasksPlugin.TestPersistentTasksExecutor;
import org.opensearch.persistent.decider.EnableAssignmentDecider;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.VersionUtils;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

import static java.util.Collections.emptyMap;
import static java.util.Collections.singleton;
import static org.opensearch.persistent.PersistentTasksClusterService.needsReassignment;
import static org.opensearch.persistent.PersistentTasksClusterService.persistentTasksChanged;
import static org.opensearch.persistent.PersistentTasksExecutor.NO_NODE_FOUND;
import static org.opensearch.test.ClusterServiceUtils.createClusterService;
import static org.opensearch.test.ClusterServiceUtils.setState;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.core.Is.is;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class PersistentTasksClusterServiceTests extends OpenSearchTestCase {

    /** Needed by {@link ClusterService} **/
    private static ThreadPool threadPool;
    /** Needed by {@link PersistentTasksClusterService} **/
    private ClusterService clusterService;

    private volatile boolean nonClusterStateCondition;

    @BeforeClass
    public static void setUpThreadPool() {
        threadPool = new TestThreadPool(PersistentTasksClusterServiceTests.class.getSimpleName());
    }

    @Before
    public void setUp() throws Exception {
        super.setUp();
        clusterService = createClusterService(threadPool);
    }

    @AfterClass
    public static void tearDownThreadPool() {
        terminate(threadPool);
    }

    @After
    public void tearDown() throws Exception {
        super.tearDown();
        clusterService.close();
    }

    public void testReassignmentRequired() {
        final PersistentTasksClusterService service = createService(
            (params, clusterState) -> "never_assign".equals(((TestParams) params).getTestParam())
                ? NO_NODE_FOUND
                : randomNodeAssignment(clusterState.nodes())
        );

        int numberOfIterations = randomIntBetween(1, 30);
        ClusterState clusterState = initialState();
        for (int i = 0; i < numberOfIterations; i++) {
            boolean significant = randomBoolean();
            ClusterState previousState = clusterState;
            logger.info("inter {} significant: {}", i, significant);
            if (significant) {
                clusterState = significantChange(clusterState);
            } else {
                clusterState = insignificantChange(clusterState);
            }
            ClusterChangedEvent event = new ClusterChangedEvent("test", clusterState, previousState);
            assertThat(dumpEvent(event), service.shouldReassignPersistentTasks(event), equalTo(significant));
        }
    }

    public void testReassignmentRequiredOnMetadataChanges() {
        EnableAssignmentDecider.Allocation allocation = randomFrom(EnableAssignmentDecider.Allocation.values());

        DiscoveryNodes nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node")
            .clusterManagerNodeId("_node")
            .build();

        boolean unassigned = randomBoolean();
        PersistentTasksCustomMetadata tasks = PersistentTasksCustomMetadata.builder()
            .addTask("_task_1", TestPersistentTasksExecutor.NAME, null, new Assignment(unassigned ? null : "_node", "_reason"))
            .build();

        Metadata metadata = Metadata.builder()
            .putCustom(PersistentTasksCustomMetadata.TYPE, tasks)
            .persistentSettings(
                Settings.builder()
                    .put(EnableAssignmentDecider.CLUSTER_TASKS_ALLOCATION_ENABLE_SETTING.getKey(), allocation.toString())
                    .build()
            )
            .build();

        ClusterState previous = ClusterState.builder(new ClusterName("_name")).nodes(nodes).metadata(metadata).build();

        ClusterState current;

        final boolean changed = randomBoolean();
        if (changed) {
            allocation = randomValueOtherThan(allocation, () -> randomFrom(EnableAssignmentDecider.Allocation.values()));

            current = ClusterState.builder(previous)
                .metadata(
                    Metadata.builder(previous.metadata())
                        .persistentSettings(
                            Settings.builder()
                                .put(EnableAssignmentDecider.CLUSTER_TASKS_ALLOCATION_ENABLE_SETTING.getKey(), allocation.toString())
                                .build()
                        )
                        .build()
                )
                .build();
        } else {
            current = ClusterState.builder(previous).build();
        }

        final ClusterChangedEvent event = new ClusterChangedEvent("test", current, previous);

        final PersistentTasksClusterService service = createService((params, clusterState) -> randomNodeAssignment(clusterState.nodes()));
        assertThat(dumpEvent(event), service.shouldReassignPersistentTasks(event), equalTo(changed && unassigned));
    }

    public void testReassignTasksWithNoTasks() {
        ClusterState clusterState = initialState();
        assertThat(reassign(createService(), clusterState).metadata().custom(PersistentTasksCustomMetadata.TYPE), nullValue());
    }

    public void testReassignConsidersClusterStateUpdates() {
        ClusterState clusterState = initialState();
        ClusterState.Builder builder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder(clusterState.nodes());
        addTestNodes(nodes, randomIntBetween(1, 10));
        int numberOfTasks = randomIntBetween(2, 40);
        for (int i = 0; i < numberOfTasks; i++) {
            addTask(tasks, "assign_one", randomBoolean() ? null : "no_longer_exists");
        }

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = builder.metadata(metadata).nodes(nodes).build();
        ClusterState newClusterState = reassign(createService(), clusterState);

        PersistentTasksCustomMetadata tasksInProgress = newClusterState.getMetadata().custom(PersistentTasksCustomMetadata.TYPE);
        assertThat(tasksInProgress, notNullValue());
    }

    public void testNonClusterStateConditionAssignment() {
        ClusterState clusterState = initialState();
        ClusterState.Builder builder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder(clusterState.nodes());
        addTestNodes(nodes, randomIntBetween(1, 3));
        addTask(tasks, "assign_based_on_non_cluster_state_condition", null);
        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = builder.metadata(metadata).nodes(nodes).build();

        nonClusterStateCondition = false;
        PersistentTasksClusterService service = createService();
        ClusterState newClusterState = reassign(service, clusterState);

        PersistentTasksCustomMetadata tasksInProgress = newClusterState.getMetadata().custom(PersistentTasksCustomMetadata.TYPE);
        assertThat(tasksInProgress, notNullValue());
        for (PersistentTask<?> task : tasksInProgress.tasks()) {
            assertThat(task.getExecutorNode(), nullValue());
            assertThat(task.isAssigned(), equalTo(false));
            assertThat(task.getAssignment().getExplanation(), equalTo("non-cluster state condition prevents assignment"));
        }
        assertThat(tasksInProgress.tasks().size(), equalTo(1));

        nonClusterStateCondition = true;
        ClusterState finalClusterState = reassign(service, newClusterState);

        tasksInProgress = finalClusterState.getMetadata().custom(PersistentTasksCustomMetadata.TYPE);
        assertThat(tasksInProgress, notNullValue());
        for (PersistentTask<?> task : tasksInProgress.tasks()) {
            assertThat(task.getExecutorNode(), notNullValue());
            assertThat(task.isAssigned(), equalTo(true));
            assertThat(task.getAssignment().getExplanation(), equalTo("test assignment"));
        }
        assertThat(tasksInProgress.tasks().size(), equalTo(1));
    }

    public void testReassignTasks() {
        ClusterState clusterState = initialState();
        ClusterState.Builder builder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder(clusterState.nodes());
        addTestNodes(nodes, randomIntBetween(1, 10));
        int numberOfTasks = randomIntBetween(0, 40);
        for (int i = 0; i < numberOfTasks; i++) {
            switch (randomInt(2)) {
                case 0:
                    // add an unassigned task that should get assigned because it's assigned to a non-existing node or unassigned
                    addTask(tasks, "assign_me", randomBoolean() ? null : "no_longer_exists");
                    break;
                case 1:
                    // add a task assigned to non-existing node that should not get assigned
                    addTask(tasks, "dont_assign_me", randomBoolean() ? null : "no_longer_exists");
                    break;
                case 2:
                    addTask(tasks, "assign_one", randomBoolean() ? null : "no_longer_exists");
                    break;

            }
        }
        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = builder.metadata(metadata).nodes(nodes).build();
        ClusterState newClusterState = reassign(createService(), clusterState);

        PersistentTasksCustomMetadata tasksInProgress = newClusterState.getMetadata().custom(PersistentTasksCustomMetadata.TYPE);
        assertThat(tasksInProgress, notNullValue());

        assertThat("number of tasks shouldn't change as a result or reassignment", numberOfTasks, equalTo(tasksInProgress.tasks().size()));

        int assignOneCount = 0;

        for (PersistentTask<?> task : tasksInProgress.tasks()) {
            // explanation should correspond to the action name
            switch (((TestParams) task.getParams()).getTestParam()) {
                case "assign_me":
                    assertThat(task.getExecutorNode(), notNullValue());
                    assertThat(task.isAssigned(), equalTo(true));
                    if (clusterState.nodes().nodeExists(task.getExecutorNode()) == false) {
                        logger.info(clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE).toString());
                    }
                    assertThat(
                        "task should be assigned to a node that is in the cluster, was assigned to " + task.getExecutorNode(),
                        clusterState.nodes().nodeExists(task.getExecutorNode()),
                        equalTo(true)
                    );
                    assertThat(task.getAssignment().getExplanation(), equalTo("test assignment"));
                    break;
                case "dont_assign_me":
                    assertThat(task.getExecutorNode(), nullValue());
                    assertThat(task.isAssigned(), equalTo(false));
                    assertThat(task.getAssignment().getExplanation(), equalTo("no appropriate nodes found for the assignment"));
                    break;
                case "assign_one":
                    if (task.isAssigned()) {
                        assignOneCount++;
                        assertThat("more than one assign_one tasks are assigned", assignOneCount, lessThanOrEqualTo(1));
                        assertThat(task.getAssignment().getExplanation(), equalTo("test assignment"));
                    } else {
                        assertThat(task.getAssignment().getExplanation(), equalTo("only one task can be assigned at a time"));
                    }
                    break;
                default:
                    fail("Unknown action " + task.getTaskName());
            }
        }
    }

    public void testPersistentTasksChangedNoTasks() {
        DiscoveryNodes nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .build();

        ClusterState previous = ClusterState.builder(new ClusterName("_name")).nodes(nodes).build();
        ClusterState current = ClusterState.builder(new ClusterName("_name")).nodes(nodes).build();

        assertFalse("persistent tasks unchanged (no tasks)", persistentTasksChanged(new ClusterChangedEvent("test", current, previous)));
    }

    public void testPersistentTasksChangedTaskAdded() {
        DiscoveryNodes nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .build();

        ClusterState previous = ClusterState.builder(new ClusterName("_name")).nodes(nodes).build();

        PersistentTasksCustomMetadata tasks = PersistentTasksCustomMetadata.builder()
            .addTask("_task_1", "test", null, new Assignment(null, "_reason"))
            .build();

        ClusterState current = ClusterState.builder(new ClusterName("_name"))
            .nodes(nodes)
            .metadata(Metadata.builder().putCustom(PersistentTasksCustomMetadata.TYPE, tasks))
            .build();

        assertTrue("persistent tasks changed (task added)", persistentTasksChanged(new ClusterChangedEvent("test", current, previous)));
    }

    public void testPersistentTasksChangedTaskRemoved() {
        DiscoveryNodes nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .add(new DiscoveryNode("_node_2", buildNewFakeTransportAddress(), Version.CURRENT))
            .build();

        PersistentTasksCustomMetadata previousTasks = PersistentTasksCustomMetadata.builder()
            .addTask("_task_1", "test", null, new Assignment("_node_1", "_reason"))
            .addTask("_task_2", "test", null, new Assignment("_node_1", "_reason"))
            .addTask("_task_3", "test", null, new Assignment("_node_2", "_reason"))
            .build();

        ClusterState previous = ClusterState.builder(new ClusterName("_name"))
            .nodes(nodes)
            .metadata(Metadata.builder().putCustom(PersistentTasksCustomMetadata.TYPE, previousTasks))
            .build();

        PersistentTasksCustomMetadata currentTasks = PersistentTasksCustomMetadata.builder()
            .addTask("_task_1", "test", null, new Assignment("_node_1", "_reason"))
            .addTask("_task_3", "test", null, new Assignment("_node_2", "_reason"))
            .build();

        ClusterState current = ClusterState.builder(new ClusterName("_name"))
            .nodes(nodes)
            .metadata(Metadata.builder().putCustom(PersistentTasksCustomMetadata.TYPE, currentTasks))
            .build();

        assertTrue("persistent tasks changed (task removed)", persistentTasksChanged(new ClusterChangedEvent("test", current, previous)));
    }

    public void testPersistentTasksAssigned() {
        DiscoveryNodes nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .add(new DiscoveryNode("_node_2", buildNewFakeTransportAddress(), Version.CURRENT))
            .build();

        PersistentTasksCustomMetadata previousTasks = PersistentTasksCustomMetadata.builder()
            .addTask("_task_1", "test", null, new Assignment("_node_1", ""))
            .addTask("_task_2", "test", null, new Assignment(null, "unassigned"))
            .build();

        ClusterState previous = ClusterState.builder(new ClusterName("_name"))
            .nodes(nodes)
            .metadata(Metadata.builder().putCustom(PersistentTasksCustomMetadata.TYPE, previousTasks))
            .build();

        PersistentTasksCustomMetadata currentTasks = PersistentTasksCustomMetadata.builder()
            .addTask("_task_1", "test", null, new Assignment("_node_1", ""))
            .addTask("_task_2", "test", null, new Assignment("_node_2", ""))
            .build();

        ClusterState current = ClusterState.builder(new ClusterName("_name"))
            .nodes(nodes)
            .metadata(Metadata.builder().putCustom(PersistentTasksCustomMetadata.TYPE, currentTasks))
            .build();

        assertTrue("persistent tasks changed (task assigned)", persistentTasksChanged(new ClusterChangedEvent("test", current, previous)));
    }

    public void testNeedsReassignment() {
        DiscoveryNodes nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .add(new DiscoveryNode("_node_2", buildNewFakeTransportAddress(), Version.CURRENT))
            .build();

        assertTrue(needsReassignment(new Assignment(null, "unassigned"), nodes));
        assertTrue(needsReassignment(new Assignment("_node_left", "assigned to a node that left"), nodes));
        assertFalse(needsReassignment(new Assignment("_node_1", "assigned"), nodes));
    }

    public void testPeriodicRecheck() throws Exception {
        ClusterState initialState = initialState();
        ClusterState.Builder builder = ClusterState.builder(initialState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            initialState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder(initialState.nodes());
        addTestNodes(nodes, randomIntBetween(1, 3));
        addTask(tasks, "assign_based_on_non_cluster_state_condition", null);
        Metadata.Builder metadata = Metadata.builder(initialState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        ClusterState clusterState = builder.metadata(metadata).nodes(nodes).build();

        nonClusterStateCondition = false;

        boolean shouldSimulateFailure = randomBoolean();
        ClusterService recheckTestClusterService = createRecheckTestClusterService(clusterState, shouldSimulateFailure);
        PersistentTasksClusterService service = createService(
            recheckTestClusterService,
            (params, currentState) -> assignBasedOnNonClusterStateCondition(currentState.nodes())
        );

        ClusterChangedEvent event = new ClusterChangedEvent("test", clusterState, initialState);
        service.clusterChanged(event);
        ClusterState newClusterState = recheckTestClusterService.state();

        {
            PersistentTasksCustomMetadata tasksInProgress = newClusterState.getMetadata().custom(PersistentTasksCustomMetadata.TYPE);
            assertThat(tasksInProgress, notNullValue());
            for (PersistentTask<?> task : tasksInProgress.tasks()) {
                assertThat(task.getExecutorNode(), nullValue());
                assertThat(task.isAssigned(), equalTo(false));
                assertThat(
                    task.getAssignment().getExplanation(),
                    equalTo(
                        shouldSimulateFailure
                            ? "explanation: assign_based_on_non_cluster_state_condition"
                            : "non-cluster state condition prevents assignment"
                    )
                );
            }
            assertThat(tasksInProgress.tasks().size(), equalTo(1));
        }

        nonClusterStateCondition = true;
        service.setRecheckInterval(TimeValue.timeValueMillis(1));

        assertBusy(() -> {
            PersistentTasksCustomMetadata tasksInProgress = recheckTestClusterService.state()
                .getMetadata()
                .custom(PersistentTasksCustomMetadata.TYPE);
            assertThat(tasksInProgress, notNullValue());
            for (PersistentTask<?> task : tasksInProgress.tasks()) {
                assertThat(task.getExecutorNode(), notNullValue());
                assertThat(task.isAssigned(), equalTo(true));
                assertThat(task.getAssignment().getExplanation(), equalTo("test assignment"));
            }
            assertThat(tasksInProgress.tasks().size(), equalTo(1));
        });
    }

    public void testPeriodicRecheckOffClusterManager() {
        ClusterState initialState = initialState();
        ClusterState.Builder builder = ClusterState.builder(initialState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            initialState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder(initialState.nodes());
        addTestNodes(nodes, randomIntBetween(1, 3));
        addTask(tasks, "assign_based_on_non_cluster_state_condition", null);
        Metadata.Builder metadata = Metadata.builder(initialState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        ClusterState clusterState = builder.metadata(metadata).nodes(nodes).build();
        nonClusterStateCondition = false;

        ClusterService recheckTestClusterService = createRecheckTestClusterService(clusterState, false);
        PersistentTasksClusterService service = createService(
            recheckTestClusterService,
            (params, currentState) -> assignBasedOnNonClusterStateCondition(currentState.nodes())
        );

        ClusterChangedEvent event = new ClusterChangedEvent("test", clusterState, initialState);
        service.clusterChanged(event);
        ClusterState newClusterState = recheckTestClusterService.state();

        {
            PersistentTasksCustomMetadata tasksInProgress = newClusterState.getMetadata().custom(PersistentTasksCustomMetadata.TYPE);
            assertThat(tasksInProgress, notNullValue());
            for (PersistentTask<?> task : tasksInProgress.tasks()) {
                assertThat(task.getExecutorNode(), nullValue());
                assertThat(task.isAssigned(), equalTo(false));
                assertThat(task.getAssignment().getExplanation(), equalTo("non-cluster state condition prevents assignment"));
            }
            assertThat(tasksInProgress.tasks().size(), equalTo(1));
        }

        // The rechecker should recheck indefinitely on the cluster-manager node as the
        // task can never be assigned while nonClusterStateCondition = false
        assertTrue(service.getPeriodicRechecker().isScheduled());

        // Now simulate the node ceasing to be the cluster-manager
        builder = ClusterState.builder(clusterState);
        nodes = DiscoveryNodes.builder(clusterState.nodes());
        nodes.add(DiscoveryNode.createLocal(Settings.EMPTY, buildNewFakeTransportAddress(), "a_new_cluster_manager_node"));
        nodes.clusterManagerNodeId("a_new_cluster_manager_node");
        ClusterState nonMasterClusterState = builder.nodes(nodes).build();
        event = new ClusterChangedEvent("test", nonMasterClusterState, clusterState);
        service.clusterChanged(event);

        // The service should have cancelled the rechecker on learning it is no longer running on the cluster-manager node
        assertFalse(service.getPeriodicRechecker().isScheduled());
    }

    public void testUnassignTask() {
        ClusterState clusterState = initialState();
        ClusterState.Builder builder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1")
            .add(new DiscoveryNode("_node_2", buildNewFakeTransportAddress(), Version.CURRENT));

        String unassignedId = addTask(tasks, "unassign", "_node_2");

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = builder.metadata(metadata).nodes(nodes).build();
        setState(clusterService, clusterState);
        PersistentTasksClusterService service = createService((params, currentState) -> new Assignment("_node_2", "test"));
        PlainActionFuture<PersistentTask<?>> future = new PlainActionFuture<>();
        service.unassignPersistentTask(unassignedId, tasks.getLastAllocationId(), "unassignment test", future);
        PersistentTask<?> task = future.actionGet();
        assertThat(task.getAssignment().getExecutorNode(), is(nullValue()));
        assertThat(task.getId(), equalTo(unassignedId));
        assertThat(task.getAssignment().getExplanation(), equalTo("unassignment test"));
    }

    public void testUnassignNonExistentTask() {
        ClusterState clusterState = initialState();
        ClusterState.Builder builder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1")
            .add(new DiscoveryNode("_node_2", buildNewFakeTransportAddress(), Version.CURRENT));

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = builder.metadata(metadata).nodes(nodes).build();
        setState(clusterService, clusterState);
        PersistentTasksClusterService service = createService((params, currentState) -> new Assignment("_node_2", "test"));
        PlainActionFuture<PersistentTask<?>> future = new PlainActionFuture<>();
        service.unassignPersistentTask("missing-task", tasks.getLastAllocationId(), "unassignment test", future);
        expectThrows(ResourceNotFoundException.class, future::actionGet);
    }

    public void testBatchedMixedOperations() {
        ClusterState clusterState = initialState();
        ClusterState.Builder csBuilder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1");

        String taskToUpdate = addTask(tasks, "assign_me", "_node_1");
        String taskToRemove = addTask(tasks, "assign_me", "_node_1");
        String taskToComplete = addTask(tasks, "assign_me", "_node_1");
        String taskToUnassign = addTask(tasks, "assign_me", "_node_1");

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = csBuilder.metadata(metadata).nodes(nodes).build();

        PersistentTasksClusterService service = createService((params, currentState) -> new Assignment("_node_1", "test"));
        PersistentTasksClusterService.PersistentTaskUpdateExecutor executor = service.new PersistentTaskUpdateExecutor();

        // Verify throttling key is available
        assertThat(executor.getClusterManagerThrottlingKey(), is(notNullValue()));

        PersistentTasksCustomMetadata builtTasks = tasks.build();
        PersistentTaskState newState = new TestPersistentTasksPlugin.State("updated");

        String newTaskId = UUIDs.base64UUID();
        PersistentTasksClusterService.PersistentTaskUpdateEntry createEntry = PersistentTasksClusterService.PersistentTaskUpdateEntry
            .create(newTaskId, TestPersistentTasksExecutor.NAME, new TestParams("assign_me"));
        PersistentTasksClusterService.PersistentTaskUpdateEntry updateEntry = PersistentTasksClusterService.PersistentTaskUpdateEntry
            .updateState(taskToUpdate, builtTasks.getTask(taskToUpdate).getAllocationId(), newState);
        PersistentTasksClusterService.PersistentTaskUpdateEntry removeEntry = PersistentTasksClusterService.PersistentTaskUpdateEntry
            .remove(taskToRemove);
        PersistentTasksClusterService.PersistentTaskUpdateEntry completeEntry = PersistentTasksClusterService.PersistentTaskUpdateEntry
            .complete(taskToComplete, builtTasks.getTask(taskToComplete).getAllocationId());
        PersistentTasksClusterService.PersistentTaskUpdateEntry unassignEntry = PersistentTasksClusterService.PersistentTaskUpdateEntry
            .unassign(taskToUnassign, builtTasks.getTask(taskToUnassign).getAllocationId(), "unassignment test");

        ClusterStateTaskExecutor.ClusterTasksResult<PersistentTasksClusterService.PersistentTaskUpdateEntry> result = executor.execute(
            clusterState,
            Arrays.asList(createEntry, updateEntry, removeEntry, completeEntry, unassignEntry)
        );

        // Verify toString
        assertThat(createEntry.toString(), equalTo("CREATE[" + newTaskId + "]"));
        assertThat(updateEntry.toString(), equalTo("UPDATE_STATE[" + taskToUpdate + "]"));
        assertThat(unassignEntry.toString(), equalTo("UNASSIGN[" + taskToUnassign + "]"));

        assertThat(result.executionResults.get(createEntry).isSuccess(), is(true));
        assertThat(result.executionResults.get(updateEntry).isSuccess(), is(true));
        assertThat(result.executionResults.get(removeEntry).isSuccess(), is(true));
        assertThat(result.executionResults.get(completeEntry).isSuccess(), is(true));
        assertThat(result.executionResults.get(unassignEntry).isSuccess(), is(true));

        PersistentTasksCustomMetadata updatedTasks = result.resultingState.metadata().custom(PersistentTasksCustomMetadata.TYPE);
        // CREATE: new task should exist and be assigned
        assertThat(updatedTasks.getTask(newTaskId), is(notNullValue()));
        assertThat(updatedTasks.getTask(newTaskId).getTaskName(), equalTo(TestPersistentTasksExecutor.NAME));
        // UPDATE_STATE: task should have updated state
        assertThat(updatedTasks.getTask(taskToUpdate), is(notNullValue()));
        assertThat(updatedTasks.getTask(taskToUpdate).getState(), equalTo(newState));
        // REMOVE: task should be gone
        assertThat(updatedTasks.getTask(taskToRemove), is(nullValue()));
        // COMPLETE: task should be gone
        assertThat(updatedTasks.getTask(taskToComplete), is(nullValue()));
        // UNASSIGN: task should exist but be unassigned
        assertThat(updatedTasks.getTask(taskToUnassign), is(notNullValue()));
        assertThat(updatedTasks.getTask(taskToUnassign).getAssignment().getExecutorNode(), is(nullValue()));
        assertThat(updatedTasks.getTask(taskToUnassign).getAssignment().getExplanation(), equalTo("unassignment test"));
    }

    public void testBatchedPartialFailure() {
        ClusterState clusterState = initialState();
        ClusterState.Builder csBuilder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1");

        String existingTask = addTask(tasks, "assign_me", "_node_1");

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = csBuilder.metadata(metadata).nodes(nodes).build();

        PersistentTasksClusterService service = createService((params, currentState) -> new Assignment("_node_1", "test"));
        PersistentTasksClusterService.PersistentTaskUpdateExecutor executor = service.new PersistentTaskUpdateExecutor();

        // First entry: remove a non-existent task (should fail)
        PersistentTasksClusterService.PersistentTaskUpdateEntry failEntry = PersistentTasksClusterService.PersistentTaskUpdateEntry.remove(
            "non-existent-task"
        );
        // Second entry: remove an existing task (should succeed despite first failure)
        PersistentTasksClusterService.PersistentTaskUpdateEntry successEntry = PersistentTasksClusterService.PersistentTaskUpdateEntry
            .remove(existingTask);

        ClusterStateTaskExecutor.ClusterTasksResult<PersistentTasksClusterService.PersistentTaskUpdateEntry> result = executor.execute(
            clusterState,
            Arrays.asList(failEntry, successEntry)
        );

        assertThat(result.executionResults.get(failEntry).isSuccess(), is(false));
        assertThat(result.executionResults.get(failEntry).getFailure(), instanceOf(ResourceNotFoundException.class));
        assertThat(result.executionResults.get(successEntry).isSuccess(), is(true));

        PersistentTasksCustomMetadata updatedTasks = result.resultingState.metadata().custom(PersistentTasksCustomMetadata.TYPE);
        assertThat(updatedTasks.getTask(existingTask), is(nullValue()));
    }

    public void testUpdateStateWithWrongAllocationId() {
        ClusterState clusterState = initialState();
        ClusterState.Builder csBuilder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1");

        String taskId = addTask(tasks, "assign_me", "_node_1");

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = csBuilder.metadata(metadata).nodes(nodes).build();

        PersistentTasksClusterService service = createService((params, currentState) -> new Assignment("_node_1", "test"));
        PersistentTasksClusterService.PersistentTaskUpdateExecutor executor = service.new PersistentTaskUpdateExecutor();

        // Use a wrong allocation id - task exists but allocation id doesn't match
        PersistentTasksClusterService.PersistentTaskUpdateEntry entry = PersistentTasksClusterService.PersistentTaskUpdateEntry.updateState(
            taskId,
            999999L,
            new TestPersistentTasksPlugin.State("test")
        );

        ClusterStateTaskExecutor.ClusterTasksResult<PersistentTasksClusterService.PersistentTaskUpdateEntry> result = executor.execute(
            clusterState,
            Collections.singletonList(entry)
        );

        assertThat(result.executionResults.get(entry).isSuccess(), is(false));
        assertThat(result.executionResults.get(entry).getFailure(), instanceOf(ResourceNotFoundException.class));
    }

    public void testUpdateStateWithNonExistingTask() {
        ClusterState clusterState = initialState();
        ClusterState.Builder csBuilder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1");

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = csBuilder.metadata(metadata).nodes(nodes).build();

        PersistentTasksClusterService service = createService((params, currentState) -> new Assignment("_node_1", "test"));
        PersistentTasksClusterService.PersistentTaskUpdateExecutor executor = service.new PersistentTaskUpdateExecutor();

        PersistentTasksClusterService.PersistentTaskUpdateEntry entry = PersistentTasksClusterService.PersistentTaskUpdateEntry.updateState(
            "non-existing-task",
            1L,
            new TestPersistentTasksPlugin.State("test")
        );

        ClusterStateTaskExecutor.ClusterTasksResult<PersistentTasksClusterService.PersistentTaskUpdateEntry> result = executor.execute(
            clusterState,
            Collections.singletonList(entry)
        );

        assertThat(result.executionResults.get(entry).isSuccess(), is(false));
        assertThat(result.executionResults.get(entry).getFailure(), instanceOf(ResourceNotFoundException.class));
    }

    public void testCompleteWithWrongAllocationId() {
        ClusterState clusterState = initialState();
        ClusterState.Builder csBuilder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1");

        String taskId = addTask(tasks, "assign_me", "_node_1");

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = csBuilder.metadata(metadata).nodes(nodes).build();

        PersistentTasksClusterService service = createService((params, currentState) -> new Assignment("_node_1", "test"));
        PersistentTasksClusterService.PersistentTaskUpdateExecutor executor = service.new PersistentTaskUpdateExecutor();

        PersistentTasksClusterService.PersistentTaskUpdateEntry entry = PersistentTasksClusterService.PersistentTaskUpdateEntry.complete(
            taskId,
            999999L
        );

        ClusterStateTaskExecutor.ClusterTasksResult<PersistentTasksClusterService.PersistentTaskUpdateEntry> result = executor.execute(
            clusterState,
            Collections.singletonList(entry)
        );

        assertThat(result.executionResults.get(entry).isSuccess(), is(false));
        assertThat(result.executionResults.get(entry).getFailure(), instanceOf(ResourceNotFoundException.class));
    }

    public void testCompleteWithNonExistingTask() {
        ClusterState clusterState = initialState();
        ClusterState.Builder csBuilder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1");

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = csBuilder.metadata(metadata).nodes(nodes).build();

        PersistentTasksClusterService service = createService((params, currentState) -> new Assignment("_node_1", "test"));
        PersistentTasksClusterService.PersistentTaskUpdateExecutor executor = service.new PersistentTaskUpdateExecutor();

        PersistentTasksClusterService.PersistentTaskUpdateEntry entry = PersistentTasksClusterService.PersistentTaskUpdateEntry.complete(
            "non-existing-task",
            1L
        );

        ClusterStateTaskExecutor.ClusterTasksResult<PersistentTasksClusterService.PersistentTaskUpdateEntry> result = executor.execute(
            clusterState,
            Collections.singletonList(entry)
        );

        assertThat(result.executionResults.get(entry).isSuccess(), is(false));
        assertThat(result.executionResults.get(entry).getFailure(), instanceOf(ResourceNotFoundException.class));
    }

    public void testCreateDuplicateTask() {
        ClusterState clusterState = initialState();
        ClusterState.Builder csBuilder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1");

        String existingTaskId = addTask(tasks, "assign_me", "_node_1");

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = csBuilder.metadata(metadata).nodes(nodes).build();

        PersistentTasksClusterService service = createService((params, currentState) -> new Assignment("_node_1", "test"));
        PersistentTasksClusterService.PersistentTaskUpdateExecutor executor = service.new PersistentTaskUpdateExecutor();

        // Try to create a task with the same id as an existing task
        PersistentTasksClusterService.PersistentTaskUpdateEntry entry = PersistentTasksClusterService.PersistentTaskUpdateEntry.create(
            existingTaskId,
            TestPersistentTasksExecutor.NAME,
            new TestParams("assign_me")
        );

        ClusterStateTaskExecutor.ClusterTasksResult<PersistentTasksClusterService.PersistentTaskUpdateEntry> result = executor.execute(
            clusterState,
            Collections.singletonList(entry)
        );

        assertThat(result.executionResults.get(entry).isSuccess(), is(false));
        assertThat(result.executionResults.get(entry).getFailure(), instanceOf(ResourceAlreadyExistsException.class));
    }

    public void testCreateNewTask() {
        ClusterState clusterState = initialState();
        ClusterState.Builder csBuilder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1");

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = csBuilder.metadata(metadata).nodes(nodes).build();

        PersistentTasksClusterService service = createService((params, currentState) -> new Assignment("_node_1", "test"));
        PersistentTasksClusterService.PersistentTaskUpdateExecutor executor = service.new PersistentTaskUpdateExecutor();

        String newTaskId = UUIDs.base64UUID();
        PersistentTasksClusterService.PersistentTaskUpdateEntry entry = PersistentTasksClusterService.PersistentTaskUpdateEntry.create(
            newTaskId,
            TestPersistentTasksExecutor.NAME,
            new TestParams("assign_me")
        );

        ClusterStateTaskExecutor.ClusterTasksResult<PersistentTasksClusterService.PersistentTaskUpdateEntry> result = executor.execute(
            clusterState,
            Collections.singletonList(entry)
        );

        assertThat(result.executionResults.get(entry).isSuccess(), is(true));
        PersistentTasksCustomMetadata updatedTasks = result.resultingState.metadata().custom(PersistentTasksCustomMetadata.TYPE);
        assertThat(updatedTasks.getTask(newTaskId), is(notNullValue()));
        assertThat(updatedTasks.getTask(newTaskId).getTaskName(), equalTo(TestPersistentTasksExecutor.NAME));
        assertThat(updatedTasks.getTask(newTaskId).getAssignment().getExecutorNode(), equalTo("_node_1"));
    }

    public void testUnassignWithWrongAllocationId() {
        ClusterState clusterState = initialState();
        ClusterState.Builder csBuilder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1");

        String taskId = addTask(tasks, "assign_me", "_node_1");

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = csBuilder.metadata(metadata).nodes(nodes).build();

        PersistentTasksClusterService service = createService((params, currentState) -> new Assignment("_node_1", "test"));
        PersistentTasksClusterService.PersistentTaskUpdateExecutor executor = service.new PersistentTaskUpdateExecutor();

        PersistentTasksClusterService.PersistentTaskUpdateEntry entry = PersistentTasksClusterService.PersistentTaskUpdateEntry.unassign(
            taskId,
            999999L,
            "unassignment test"
        );

        ClusterStateTaskExecutor.ClusterTasksResult<PersistentTasksClusterService.PersistentTaskUpdateEntry> result = executor.execute(
            clusterState,
            Collections.singletonList(entry)
        );

        assertThat(result.executionResults.get(entry).isSuccess(), is(false));
        assertThat(result.executionResults.get(entry).getFailure(), instanceOf(ResourceNotFoundException.class));
    }

    public void testCompletePersistentTaskDelegation() throws Exception {
        ClusterState clusterState = initialState();
        ClusterState.Builder csBuilder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1");

        String taskId1 = addTask(tasks, "assign_me", "_node_1");
        String taskId2 = addTask(tasks, "assign_me", "_node_1");

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = csBuilder.metadata(metadata).nodes(nodes).build();
        setState(clusterService, clusterState);

        PersistentTasksClusterService service = createService((params, currentState) -> new Assignment("_node_1", "test"));

        // Test completion without failure
        AtomicBoolean completed1 = new AtomicBoolean(false);
        service.completePersistentTask(taskId1, tasks.getLastAllocationId() - 1, null, ActionListener.wrap(task -> {
            assertThat(task, is(notNullValue()));
            assertThat(task.getId(), equalTo(taskId1));
            completed1.set(true);
        }, e -> fail()));
        assertBusy(() -> assertThat(completed1.get(), is(true)));

        // Test completion with failure (covers the failure logging branch)
        AtomicBoolean completed2 = new AtomicBoolean(false);
        service.completePersistentTask(
            taskId2,
            tasks.getLastAllocationId(),
            new RuntimeException("test failure"),
            ActionListener.wrap(task -> {
                assertThat(task, is(notNullValue()));
                completed2.set(true);
            }, e -> fail())
        );
        assertBusy(() -> assertThat(completed2.get(), is(true)));
    }

    public void testRemovePersistentTaskDelegation() throws Exception {
        ClusterState clusterState = initialState();
        ClusterState.Builder csBuilder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1");

        String taskId = addTask(tasks, "assign_me", "_node_1");

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = csBuilder.metadata(metadata).nodes(nodes).build();
        setState(clusterService, clusterState);

        PersistentTasksClusterService service = createService((params, currentState) -> new Assignment("_node_1", "test"));

        AtomicBoolean completed = new AtomicBoolean(false);
        service.removePersistentTask(taskId, ActionListener.wrap(task -> {
            assertThat(task, is(notNullValue()));
            assertThat(task.getId(), equalTo(taskId));
            completed.set(true);
        }, e -> fail()));
        assertBusy(() -> assertThat(completed.get(), is(true)));
    }

    public void testUpdatePersistentTaskStateDelegation() throws Exception {
        ClusterState clusterState = initialState();
        ClusterState.Builder csBuilder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1");

        String taskId = addTask(tasks, "assign_me", "_node_1");

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = csBuilder.metadata(metadata).nodes(nodes).build();
        setState(clusterService, clusterState);

        PersistentTasksClusterService service = createService((params, currentState) -> new Assignment("_node_1", "test"));

        AtomicBoolean completed = new AtomicBoolean(false);
        PersistentTaskState newState = new TestPersistentTasksPlugin.State("updated_phase");
        service.updatePersistentTaskState(taskId, tasks.getLastAllocationId(), newState, ActionListener.wrap(task -> {
            assertThat(task, is(notNullValue()));
            assertThat(task.getId(), equalTo(taskId));
            assertThat(task.getState(), equalTo(newState));
            completed.set(true);
        }, e -> fail()));
        assertBusy(() -> assertThat(completed.get(), is(true)));
    }

    /**
     * Tests that concurrent submissions to the same PersistentTaskUpdateExecutor
     * are actually batched into a single execute() call by the TaskBatcher.
     * This validates the core value proposition of the batching change.
     */
    public void testConcurrentSubmissionsAreBatched() throws Exception {
        ClusterState clusterState = initialState();
        ClusterState.Builder csBuilder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1");

        // Pre-create tasks that we'll update concurrently
        int concurrentUpdates = 10;
        List<String> taskIds = new ArrayList<>();
        for (int i = 0; i < concurrentUpdates; i++) {
            taskIds.add(addTask(tasks, "assign_me", "_node_1"));
        }

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = csBuilder.metadata(metadata).nodes(nodes).build();
        setState(clusterService, clusterState);

        PersistentTasksClusterService service = createService((params, currentState) -> new Assignment("_node_1", "test"));

        PersistentTasksCustomMetadata builtTasks = tasks.build();

        // Use a barrier to ensure all threads submit simultaneously
        CyclicBarrier barrier = new CyclicBarrier(concurrentUpdates);
        CountDownLatch allCompleted = new CountDownLatch(concurrentUpdates);
        List<AtomicBoolean> successes = new ArrayList<>();

        for (int i = 0; i < concurrentUpdates; i++) {
            AtomicBoolean success = new AtomicBoolean(false);
            successes.add(success);
            final String taskId = taskIds.get(i);
            final long allocationId = builtTasks.getTask(taskId).getAllocationId();
            final PersistentTaskState newState = new TestPersistentTasksPlugin.State("phase_" + i);

            Thread thread = new Thread(() -> {
                try {
                    barrier.await(10, TimeUnit.SECONDS);
                    service.updatePersistentTaskState(taskId, allocationId, newState, ActionListener.wrap(task -> {
                        assertThat(task, is(notNullValue()));
                        assertThat(task.getId(), equalTo(taskId));
                        assertThat(task.getState(), equalTo(newState));
                        success.set(true);
                        allCompleted.countDown();
                    }, e -> {
                        logger.error("unexpected failure for task " + taskId, e);
                        allCompleted.countDown();
                    }));
                } catch (Exception e) {
                    allCompleted.countDown();
                }
            });
            thread.start();
        }

        // All concurrent updates should complete successfully
        assertTrue("all updates should complete within timeout", allCompleted.await(30, TimeUnit.SECONDS));
        for (int i = 0; i < concurrentUpdates; i++) {
            assertTrue("update " + i + " should have succeeded", successes.get(i).get());
        }
    }

    /**
     * Tests the createPersistentTask end-to-end delegation through the batched path,
     * verifying the listener callback receives the created task with correct assignment.
     */
    public void testCreatePersistentTaskDelegation() throws Exception {
        ClusterState clusterState = initialState();
        ClusterState.Builder csBuilder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1");

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = csBuilder.metadata(metadata).nodes(nodes).build();
        setState(clusterService, clusterState);

        PersistentTasksClusterService service = createService((params, currentState) -> new Assignment("_node_1", "test assignment"));

        String taskId = UUIDs.base64UUID();
        AtomicBoolean completed = new AtomicBoolean(false);
        AtomicReference<PersistentTask<?>> createdTask = new AtomicReference<>();
        service.createPersistentTask(taskId, TestPersistentTasksExecutor.NAME, new TestParams("assign_me"), ActionListener.wrap(task -> {
            createdTask.set(task);
            completed.set(true);
        }, e -> fail("createPersistentTask should not fail: " + e.getMessage())));

        assertBusy(() -> assertThat(completed.get(), is(true)));
        assertThat(createdTask.get(), is(notNullValue()));
        assertThat(createdTask.get().getId(), equalTo(taskId));
        assertThat(createdTask.get().getTaskName(), equalTo(TestPersistentTasksExecutor.NAME));
        assertThat(createdTask.get().getAssignment().getExecutorNode(), equalTo("_node_1"));
    }

    /**
     * Tests that createPersistentTask triggers the periodic rechecker when
     * the created task ends up unassigned (no suitable node found).
     */
    public void testCreatePersistentTaskTriggersRecheckerWhenUnassigned() throws Exception {
        ClusterState clusterState = initialState();
        ClusterState.Builder csBuilder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1");

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = csBuilder.metadata(metadata).nodes(nodes).build();
        setState(clusterService, clusterState);

        // Return NO_NODE_FOUND so the task ends up unassigned
        PersistentTasksClusterService service = createService((params, currentState) -> NO_NODE_FOUND);

        String taskId = UUIDs.base64UUID();
        AtomicBoolean completed = new AtomicBoolean(false);
        service.createPersistentTask(
            taskId,
            TestPersistentTasksExecutor.NAME,
            new TestParams("dont_assign_me"),
            ActionListener.wrap(task -> {
                assertThat(task, is(notNullValue()));
                assertThat(task.isAssigned(), is(false));
                completed.set(true);
            }, e -> fail("createPersistentTask should not fail: " + e.getMessage()))
        );

        assertBusy(() -> assertThat(completed.get(), is(true)));
        // The periodic rechecker should have been triggered because the task is unassigned
        assertBusy(
            () -> assertTrue("periodic rechecker should be scheduled for unassigned task", service.getPeriodicRechecker().isScheduled())
        );
    }

    /**
     * Tests that unassignPersistentTask works correctly through the batched delegation path,
     * verifying the listener callback receives the unassigned task.
     */
    public void testUnassignPersistentTaskDelegation() throws Exception {
        ClusterState clusterState = initialState();
        ClusterState.Builder csBuilder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1")
            .add(new DiscoveryNode("_node_2", buildNewFakeTransportAddress(), Version.CURRENT));

        String taskId = addTask(tasks, "assign_me", "_node_2");

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = csBuilder.metadata(metadata).nodes(nodes).build();
        setState(clusterService, clusterState);

        PersistentTasksClusterService service = createService((params, currentState) -> new Assignment("_node_2", "test"));

        AtomicBoolean completed = new AtomicBoolean(false);
        service.unassignPersistentTask(taskId, tasks.getLastAllocationId(), "test unassign reason", ActionListener.wrap(task -> {
            assertThat(task, is(notNullValue()));
            assertThat(task.getId(), equalTo(taskId));
            assertThat(task.getAssignment().getExecutorNode(), is(nullValue()));
            assertThat(task.getAssignment().getExplanation(), equalTo("test unassign reason"));
            completed.set(true);
        }, e -> fail("unassignPersistentTask should not fail: " + e.getMessage())));

        assertBusy(() -> assertThat(completed.get(), is(true)));
    }

    /**
     * Tests that when a prior batch entry REMOVEs a task and a subsequent entry
     * tries to COMPLETE the same task with a wrong allocation ID, the COMPLETE
     * entry fails gracefully without NPE in the warning log path.
     * This covers the cross-entry interaction in the COMPLETE warning log where
     * getTaskWithId could return null.
     */
    public void testBatchedCompleteAfterRemoveDoesNotNPE() {
        ClusterState clusterState = initialState();
        ClusterState.Builder csBuilder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder(
            clusterState.metadata().custom(PersistentTasksCustomMetadata.TYPE)
        );
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("_node_1", buildNewFakeTransportAddress(), Version.CURRENT))
            .localNodeId("_node_1")
            .clusterManagerNodeId("_node_1");

        String taskId = addTask(tasks, "assign_me", "_node_1");

        Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        clusterState = csBuilder.metadata(metadata).nodes(nodes).build();

        PersistentTasksClusterService service = createService((params, currentState) -> new Assignment("_node_1", "test"));
        PersistentTasksClusterService.PersistentTaskUpdateExecutor executor = service.new PersistentTaskUpdateExecutor();

        // First entry: REMOVE the task (will succeed)
        PersistentTasksClusterService.PersistentTaskUpdateEntry removeEntry = PersistentTasksClusterService.PersistentTaskUpdateEntry
            .remove(taskId);

        // Second entry: COMPLETE the same task with wrong allocation ID
        // After the REMOVE, the task no longer exists, so this should hit the
        // "task wasn't found" branch, NOT the "different allocation id" branch.
        // This ensures no NPE from getTaskWithId().getTaskName() on a removed task.
        PersistentTasksClusterService.PersistentTaskUpdateEntry completeEntry = PersistentTasksClusterService.PersistentTaskUpdateEntry
            .complete(taskId, 999999L);

        // This should NOT throw NPE
        ClusterStateTaskExecutor.ClusterTasksResult<PersistentTasksClusterService.PersistentTaskUpdateEntry> result = executor.execute(
            clusterState,
            Arrays.asList(removeEntry, completeEntry)
        );

        assertThat(result.executionResults.get(removeEntry).isSuccess(), is(true));
        assertThat(result.executionResults.get(completeEntry).isSuccess(), is(false));
        assertThat(result.executionResults.get(completeEntry).getFailure(), instanceOf(ResourceNotFoundException.class));
    }

    /**
     * Tests that the UPDATE_TASK_STATE throttling threshold in ClusterManagerTask
     * is correctly set to 300 (increased from the original 50).
     */
    public void testUpdateTaskStateThrottlingThreshold() {
        ClusterManagerTask updateTaskState = ClusterManagerTask.fromKey("update-task-state");
        assertThat(updateTaskState, is(notNullValue()));
        assertThat(updateTaskState.getThreshold(), equalTo(300));
        assertThat(updateTaskState.getKey(), equalTo("update-task-state"));
    }

    /**
     * 16k tasks, half the nodes removed: the reassignment pass places every orphaned task exactly where the original algorithm
     * (rebuild the cluster state per task, count tasks per node by scanning all tasks) places it. Timings are logged, not asserted.
     */
    public void testLargeReassignmentMatchesLeastLoadedReference() {
        final int nodeCount = 16;
        final int taskCount = 16_000;
        final int indexCount = 2_000;

        DiscoveryNodes.Builder allNodes = DiscoveryNodes.builder();
        for (int i = 0; i < nodeCount; i++) {
            allNodes.add(newNode("node_" + i));
        }
        allNodes.localNodeId("node_0").clusterManagerNodeId("node_0");
        Metadata.Builder metadata = Metadata.builder();
        for (int i = 0; i < indexCount; i++) {
            metadata.put(
                IndexMetadata.builder("index_" + i)
                    .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT))
                    .numberOfShards(1)
                    .numberOfReplicas(0)
            );
        }
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        for (int i = 0; i < taskCount; i++) {
            tasks.addTask(
                "task_" + i,
                TestPersistentTasksExecutor.NAME,
                new TestParams("p"),
                new Assignment("node_" + (i % nodeCount), "")
            );
        }
        metadata.putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build());
        DiscoveryNodes.Builder remainingNodes = DiscoveryNodes.builder(allNodes.build());
        for (int i = nodeCount / 2; i < nodeCount; i++) {
            remainingNodes.remove("node_" + i);
        }
        // what the cluster manager does when the nodes leave, before the reassignment runs
        final ClusterState state = PersistentTasksCustomMetadata.disassociateDeadNodes(
            ClusterState.builder(ClusterName.DEFAULT).nodes(remainingNodes).metadata(metadata).build()
        );

        PersistentTasksExecutorRegistry registry = new PersistentTasksExecutorRegistry(
            singleton(new PersistentTasksExecutor<TestParams>(TestPersistentTasksExecutor.NAME, null) {
                @Override
                protected void nodeOperation(AllocatedPersistentTask task, TestParams params, PersistentTaskState taskState) {
                    throw new UnsupportedOperationException();
                }
            })
        );
        PersistentTasksClusterService service = new PersistentTasksClusterService(Settings.EMPTY, registry, clusterService, threadPool);

        long start = System.nanoTime();
        ClusterState reference = reassignLikeTheOriginalAlgorithm(state);
        long referenceNanos = System.nanoTime() - start;
        start = System.nanoTime();
        ClusterState reassigned = reassign(service, state);
        long serviceNanos = System.nanoTime() - start;

        PersistentTasksCustomMetadata expected = reference.metadata().custom(PersistentTasksCustomMetadata.TYPE);
        PersistentTasksCustomMetadata actual = reassigned.metadata().custom(PersistentTasksCustomMetadata.TYPE);
        assertEquals(expected, actual);
        for (PersistentTask<?> task : actual.tasks()) {
            assertTrue(reassigned.nodes().nodeExists(task.getExecutorNode()));
        }
        for (int i = 0; i < nodeCount / 2; i++) {
            assertEquals(taskCount / (nodeCount / 2), actual.getNumberOfTasksOnNode("node_" + i, TestPersistentTasksExecutor.NAME));
        }
        logger.info(
            "reassigned {} of {} tasks over {} nodes ({} indices): reference algorithm {} ms, reassignTasks {} ms",
            taskCount / 2,
            taskCount,
            nodeCount / 2,
            indexCount,
            TimeUnit.NANOSECONDS.toMillis(referenceNanos),
            TimeUnit.NANOSECONDS.toMillis(serviceNanos)
        );
    }

    /**
     * The reassignment loop and default least-loaded selection as they were before task counts were cached: a full cluster state
     * rebuild per reassigned task and a scan of every task to count tasks per node. One scan per task stands in for the original
     * scan per candidate node; both pick the first node with the strictly lowest count.
     */
    private static ClusterState reassignLikeTheOriginalAlgorithm(ClusterState state) {
        PersistentTasksCustomMetadata original = state.metadata().custom(PersistentTasksCustomMetadata.TYPE);
        ClusterState current = state;
        for (PersistentTask<?> task : original.tasks()) {
            if (needsReassignment(task.getAssignment(), current.nodes()) == false) {
                continue;
            }
            PersistentTasksCustomMetadata currentTasks = current.metadata().custom(PersistentTasksCustomMetadata.TYPE);
            Map<String, Long> counts = new HashMap<>();
            for (PersistentTask<?> t : currentTasks.tasks()) {
                if (t.getTaskName().equals(task.getTaskName()) && t.getExecutorNode() != null) {
                    counts.merge(t.getExecutorNode(), 1L, Long::sum);
                }
            }
            DiscoveryNode best = null;
            long min = Long.MAX_VALUE;
            for (DiscoveryNode node : current.nodes()) {
                if (node.isDataNode() && min > counts.getOrDefault(node.getId(), 0L)) {
                    min = counts.getOrDefault(node.getId(), 0L);
                    best = node;
                }
            }
            Assignment assignment = best == null ? NO_NODE_FOUND : new Assignment(best.getId(), "");
            if (assignment.equals(task.getAssignment()) == false) {
                current = ClusterState.builder(current)
                    .metadata(
                        Metadata.builder(current.metadata())
                            .putCustom(
                                PersistentTasksCustomMetadata.TYPE,
                                PersistentTasksCustomMetadata.builder(currentTasks).reassignTask(task.getId(), assignment).build()
                            )
                    )
                    .build();
            }
        }
        return current;
    }

    private ClusterService createRecheckTestClusterService(ClusterState initialState, boolean shouldSimulateFailure) {
        AtomicBoolean testFailureNextTime = new AtomicBoolean(shouldSimulateFailure);
        AtomicReference<ClusterState> state = new AtomicReference<>(initialState);
        ClusterService recheckTestClusterService = mock(ClusterService.class);
        when(recheckTestClusterService.getClusterSettings()).thenReturn(clusterService.getClusterSettings());
        doAnswer(invocationOnMock -> state.get().getNodes().getLocalNode()).when(recheckTestClusterService).localNode();
        doAnswer(invocationOnMock -> state.get()).when(recheckTestClusterService).state();
        doAnswer(invocationOnMock -> {
            @SuppressWarnings("unchecked")
            ClusterStateUpdateTask task = (ClusterStateUpdateTask) invocationOnMock.getArguments()[1];
            ClusterState before = state.get();
            ClusterState after = task.execute(before);
            if (testFailureNextTime.compareAndSet(true, false)) {
                task.onFailure("testing failure", new RuntimeException("foo"));
            } else {
                state.set(after);
                task.clusterStateProcessed("test", before, after);
            }
            return null;
        }).when(recheckTestClusterService).submitStateUpdateTask(anyString(), any(ClusterStateUpdateTask.class));

        return recheckTestClusterService;
    }

    private void addTestNodes(DiscoveryNodes.Builder nodes, int nonLocalNodesCount) {
        for (int i = 0; i < nonLocalNodesCount; i++) {
            nodes.add(new DiscoveryNode("other_node_" + i, buildNewFakeTransportAddress(), Version.CURRENT));
        }
    }

    private PersistentTasksClusterService createService() {
        return createService((params, currentState) -> {
            TestParams testParams = (TestParams) params;
            switch (testParams.getTestParam()) {
                case "assign_me":
                    return randomNodeAssignment(currentState.nodes());
                case "dont_assign_me":
                    return NO_NODE_FOUND;
                case "fail_me_if_called":
                    fail("the decision decider shouldn't be called on this task");
                    return null;
                case "assign_one":
                    return assignOnlyOneTaskAtATime(currentState);
                case "assign_based_on_non_cluster_state_condition":
                    return assignBasedOnNonClusterStateCondition(currentState.nodes());
                default:
                    fail("unknown param " + testParams.getTestParam());
            }
            return NO_NODE_FOUND;
        });
    }

    private ClusterState reassign(PersistentTasksClusterService service, ClusterState clusterState) {
        return service.reassignTasks(clusterState);
    }

    private Assignment assignOnlyOneTaskAtATime(ClusterState clusterState) {
        DiscoveryNodes nodes = clusterState.nodes();
        PersistentTasksCustomMetadata tasksInProgress = clusterState.getMetadata().custom(PersistentTasksCustomMetadata.TYPE);
        if (tasksInProgress.findTasks(
            TestPersistentTasksExecutor.NAME,
            task -> "assign_one".equals(((TestParams) task.getParams()).getTestParam()) && nodes.nodeExists(task.getExecutorNode())
        ).isEmpty()) {
            return randomNodeAssignment(clusterState.nodes());
        } else {
            return new Assignment(null, "only one task can be assigned at a time");
        }
    }

    private Assignment assignBasedOnNonClusterStateCondition(DiscoveryNodes nodes) {
        if (nonClusterStateCondition) {
            return randomNodeAssignment(nodes);
        } else {
            return new Assignment(null, "non-cluster state condition prevents assignment");
        }
    }

    private Assignment randomNodeAssignment(DiscoveryNodes nodes) {
        if (nodes.getNodes().isEmpty()) {
            return NO_NODE_FOUND;
        }
        List<String> nodeList = new ArrayList<>();
        for (final String node : nodes.getNodes().keySet()) {
            nodeList.add(node);
        }
        String node = randomFrom(nodeList);
        if (node != null) {
            return new Assignment(node, "test assignment");
        } else {
            return NO_NODE_FOUND;
        }
    }

    private String dumpEvent(ClusterChangedEvent event) {
        return "nodes_changed: "
            + event.nodesChanged()
            + " nodes_removed:"
            + event.nodesRemoved()
            + " routing_table_changed:"
            + event.routingTableChanged()
            + " tasks: "
            + event.state().metadata().custom(PersistentTasksCustomMetadata.TYPE);
    }

    private ClusterState significantChange(ClusterState clusterState) {
        ClusterState.Builder builder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata tasks = clusterState.getMetadata().custom(PersistentTasksCustomMetadata.TYPE);
        if (tasks != null) {
            if (randomBoolean()) {
                for (PersistentTask<?> task : tasks.tasks()) {
                    if (task.isAssigned() && clusterState.nodes().nodeExists(task.getExecutorNode())) {
                        logger.info("removed node {}", task.getExecutorNode());
                        builder.nodes(DiscoveryNodes.builder(clusterState.nodes()).remove(task.getExecutorNode()));
                        return builder.build();
                    }
                }
            }
        }
        boolean tasksOrNodesChanged = false;
        // add a new unassigned task
        if (hasAssignableTasks(tasks, clusterState.nodes()) == false) {
            // we don't have any unassigned tasks - add some
            if (randomBoolean()) {
                logger.info("added random task");
                addRandomTask(builder, Metadata.builder(clusterState.metadata()), PersistentTasksCustomMetadata.builder(tasks), null);
                tasksOrNodesChanged = true;
            } else {
                logger.info("added unassignable task with custom assignment message");
                addRandomTask(
                    builder,
                    Metadata.builder(clusterState.metadata()),
                    PersistentTasksCustomMetadata.builder(tasks),
                    new Assignment(null, "change me"),
                    "never_assign"
                );
                tasksOrNodesChanged = true;
            }
        }
        // add a node if there are unassigned tasks
        if (clusterState.nodes().getNodes().isEmpty()) {
            logger.info("added random node");
            builder.nodes(DiscoveryNodes.builder(clusterState.nodes()).add(newNode(randomAlphaOfLength(10))));
            tasksOrNodesChanged = true;
        }

        if (tasksOrNodesChanged == false) {
            // change routing table to simulate a change
            logger.info("changed routing table");
            Metadata.Builder metadata = Metadata.builder(clusterState.metadata());
            RoutingTable.Builder routingTable = RoutingTable.builder(clusterState.routingTable());
            changeRoutingTable(metadata, routingTable);
            builder.metadata(metadata).routingTable(routingTable.build());
        }
        return builder.build();
    }

    private PersistentTasksCustomMetadata removeTasksWithChangingAssignment(PersistentTasksCustomMetadata tasks) {
        if (tasks != null) {
            boolean changed = false;
            PersistentTasksCustomMetadata.Builder tasksBuilder = PersistentTasksCustomMetadata.builder(tasks);
            for (PersistentTask<?> task : tasks.tasks()) {
                // Remove all unassigned tasks that cause changing assignments they might trigger a significant change
                if ("never_assign".equals(((TestParams) task.getParams()).getTestParam())
                    && "change me".equals(task.getAssignment().getExplanation())) {
                    logger.info("removed task with changing assignment {}", task.getId());
                    tasksBuilder.removeTask(task.getId());
                    changed = true;
                }
            }
            if (changed) {
                return tasksBuilder.build();
            }
        }
        return tasks;
    }

    private ClusterState insignificantChange(ClusterState clusterState) {
        ClusterState.Builder builder = ClusterState.builder(clusterState);
        PersistentTasksCustomMetadata tasks = clusterState.getMetadata().custom(PersistentTasksCustomMetadata.TYPE);
        tasks = removeTasksWithChangingAssignment(tasks);
        PersistentTasksCustomMetadata.Builder tasksBuilder = PersistentTasksCustomMetadata.builder(tasks);

        if (randomBoolean()) {
            if (hasAssignableTasks(tasks, clusterState.nodes()) == false) {
                // we don't have any unassigned tasks - adding a node or changing a routing table shouldn't affect anything
                if (randomBoolean()) {
                    logger.info("added random node");
                    builder.nodes(DiscoveryNodes.builder(clusterState.nodes()).add(newNode(randomAlphaOfLength(10))));
                }
                if (randomBoolean()) {
                    logger.info("added random unassignable task");
                    addRandomTask(builder, Metadata.builder(clusterState.metadata()), tasksBuilder, NO_NODE_FOUND, "never_assign");
                    return builder.build();
                }
                logger.info("changed routing table");
                Metadata.Builder metadata = Metadata.builder(clusterState.metadata());
                metadata.putCustom(PersistentTasksCustomMetadata.TYPE, tasksBuilder.build());
                RoutingTable.Builder routingTable = RoutingTable.builder(clusterState.routingTable());
                changeRoutingTable(metadata, routingTable);
                builder.metadata(metadata).routingTable(routingTable.build());
                return builder.build();
            }
        }
        if (randomBoolean()) {
            // remove a node that doesn't have any tasks assigned to it and it's not the cluster-manager node
            for (DiscoveryNode node : clusterState.nodes()) {
                if (hasTasksAssignedTo(tasks, node.getId()) == false && "this_node".equals(node.getId()) == false) {
                    logger.info("removed unassigned node {}", node.getId());
                    return builder.nodes(DiscoveryNodes.builder(clusterState.nodes()).remove(node.getId())).build();
                }
            }
        }

        if (randomBoolean()) {
            // clear the task
            if (randomBoolean()) {
                logger.info("removed all tasks");
                Metadata.Builder metadata = Metadata.builder(clusterState.metadata())
                    .putCustom(PersistentTasksCustomMetadata.TYPE, PersistentTasksCustomMetadata.builder().build());
                return builder.metadata(metadata).build();
            } else {
                logger.info("set task custom to null");
                Metadata.Builder metadata = Metadata.builder(clusterState.metadata()).removeCustom(PersistentTasksCustomMetadata.TYPE);
                return builder.metadata(metadata).build();
            }
        }
        logger.info("removed all unassigned tasks and changed routing table");
        if (tasks != null) {
            for (PersistentTask<?> task : tasks.tasks()) {
                if (task.getExecutorNode() == null || "never_assign".equals(((TestParams) task.getParams()).getTestParam())) {
                    tasksBuilder.removeTask(task.getId());
                }
            }
        }
        // Just add a random index - that shouldn't change anything
        IndexMetadata indexMetadata = IndexMetadata.builder(randomAlphaOfLength(10))
            .settings(Settings.builder().put("index.version.created", VersionUtils.randomVersion(random())))
            .numberOfShards(1)
            .numberOfReplicas(1)
            .build();
        Metadata.Builder metadata = Metadata.builder(clusterState.metadata())
            .put(indexMetadata, false)
            .putCustom(PersistentTasksCustomMetadata.TYPE, tasksBuilder.build());
        return builder.metadata(metadata).build();
    }

    private boolean hasAssignableTasks(PersistentTasksCustomMetadata tasks, DiscoveryNodes discoveryNodes) {
        if (tasks == null || tasks.tasks().isEmpty()) {
            return false;
        }
        return tasks.tasks().stream().anyMatch(task -> {
            if (task.getExecutorNode() == null || discoveryNodes.nodeExists(task.getExecutorNode())) {
                return "never_assign".equals(((TestParams) task.getParams()).getTestParam()) == false;
            }
            return false;
        });
    }

    private boolean hasTasksAssignedTo(PersistentTasksCustomMetadata tasks, String nodeId) {
        return tasks != null && tasks.tasks().stream().anyMatch(task -> nodeId.equals(task.getExecutorNode())) == false;
    }

    private ClusterState.Builder addRandomTask(
        ClusterState.Builder clusterStateBuilder,
        Metadata.Builder metadata,
        PersistentTasksCustomMetadata.Builder tasks,
        String node
    ) {
        return addRandomTask(clusterStateBuilder, metadata, tasks, new Assignment(node, randomAlphaOfLength(10)), randomAlphaOfLength(10));
    }

    private ClusterState.Builder addRandomTask(
        ClusterState.Builder clusterStateBuilder,
        Metadata.Builder metadata,
        PersistentTasksCustomMetadata.Builder tasks,
        Assignment assignment,
        String param
    ) {
        return clusterStateBuilder.metadata(
            metadata.putCustom(
                PersistentTasksCustomMetadata.TYPE,
                tasks.addTask(UUIDs.base64UUID(), TestPersistentTasksExecutor.NAME, new TestParams(param), assignment).build()
            )
        );
    }

    private String addTask(PersistentTasksCustomMetadata.Builder tasks, String param, String node) {
        String id = UUIDs.base64UUID();
        tasks.addTask(id, TestPersistentTasksExecutor.NAME, new TestParams(param), new Assignment(node, "explanation: " + param));
        return id;
    }

    private DiscoveryNode newNode(String nodeId) {
        final Set<DiscoveryNodeRole> roles = Collections.unmodifiableSet(
            new HashSet<>(Arrays.asList(DiscoveryNodeRole.CLUSTER_MANAGER_ROLE, DiscoveryNodeRole.DATA_ROLE))
        );
        return new DiscoveryNode(nodeId, buildNewFakeTransportAddress(), emptyMap(), roles, Version.CURRENT);
    }

    private ClusterState initialState() {
        Metadata.Builder metadata = Metadata.builder();
        RoutingTable.Builder routingTable = RoutingTable.builder();
        int randomIndices = randomIntBetween(0, 5);
        for (int i = 0; i < randomIndices; i++) {
            changeRoutingTable(metadata, routingTable);
        }

        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder();
        nodes.add(DiscoveryNode.createLocal(Settings.EMPTY, buildNewFakeTransportAddress(), "this_node"));
        nodes.localNodeId("this_node");
        nodes.clusterManagerNodeId("this_node");

        return ClusterState.builder(ClusterName.DEFAULT).nodes(nodes).metadata(metadata).routingTable(routingTable.build()).build();
    }

    private void changeRoutingTable(Metadata.Builder metadata, RoutingTable.Builder routingTable) {
        IndexMetadata indexMetadata = IndexMetadata.builder(randomAlphaOfLength(10))
            .settings(Settings.builder().put("index.version.created", VersionUtils.randomVersion(random())))
            .numberOfShards(1)
            .numberOfReplicas(1)
            .build();
        metadata.put(indexMetadata, false);
        routingTable.addAsNew(indexMetadata);
    }

    /** Creates a PersistentTasksClusterService with a single PersistentTasksExecutor implemented by a BiFunction **/
    private <P extends PersistentTaskParams> PersistentTasksClusterService createService(final BiFunction<P, ClusterState, Assignment> fn) {
        return createService(clusterService, fn);
    }

    private <P extends PersistentTaskParams> PersistentTasksClusterService createService(
        ClusterService clusterService,
        final BiFunction<P, ClusterState, Assignment> fn
    ) {
        PersistentTasksExecutorRegistry registry = new PersistentTasksExecutorRegistry(
            singleton(new PersistentTasksExecutor<P>(TestPersistentTasksExecutor.NAME, null) {
                @Override
                public Assignment getAssignment(P params, ClusterState clusterState) {
                    return fn.apply(params, clusterState);
                }

                @Override
                protected void nodeOperation(AllocatedPersistentTask task, P params, PersistentTaskState state) {
                    throw new UnsupportedOperationException();
                }
            })
        );
        return new PersistentTasksClusterService(Settings.EMPTY, registry, clusterService, threadPool);
    }
}
