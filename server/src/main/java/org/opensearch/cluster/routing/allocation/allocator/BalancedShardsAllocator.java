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
 *     http://www.apache.org/licenses/LICENSE-2.0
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

package org.opensearch.cluster.routing.allocation.allocator;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.util.IntroSorter;
import org.opensearch.cluster.routing.RerouteService;
import org.opensearch.cluster.routing.RoutingNode;
import org.opensearch.cluster.routing.RoutingNodes;
import org.opensearch.cluster.routing.ShardMovementStrategy;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.UnassignedInfo;
import org.opensearch.cluster.routing.UnassignedInfo.AllocationStatus;
import org.opensearch.cluster.routing.allocation.AllocateUnassignedDecision;
import org.opensearch.cluster.routing.allocation.AllocationConstraints;
import org.opensearch.cluster.routing.allocation.ConstraintTypes;
import org.opensearch.cluster.routing.allocation.MoveDecision;
import org.opensearch.cluster.routing.allocation.RebalanceConstraints;
import org.opensearch.cluster.routing.allocation.RebalanceParameter;
import org.opensearch.cluster.routing.allocation.RoutingAllocation;
import org.opensearch.cluster.routing.allocation.ShardAllocationDecision;
import org.opensearch.common.Priority;
import org.opensearch.common.inject.Inject;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Setting.Property;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.action.ActionListener;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.opensearch.cluster.routing.allocation.ConstraintTypes.CLUSTER_PRIMARY_SHARD_BALANCE_CONSTRAINT_ID;
import static org.opensearch.cluster.routing.allocation.ConstraintTypes.CLUSTER_PRIMARY_SHARD_REBALANCE_CONSTRAINT_ID;
import static org.opensearch.cluster.routing.allocation.ConstraintTypes.INDEX_PRIMARY_SHARD_BALANCE_CONSTRAINT_ID;
import static org.opensearch.cluster.routing.allocation.ConstraintTypes.INDEX_SHARD_PER_NODE_BREACH_CONSTRAINT_ID;

/**
 * The {@link BalancedShardsAllocator} re-balances the nodes allocations
 * within a cluster based on a {@link WeightFunction}. The clusters balance is defined by four parameters which can be set
 * in the cluster update API that allows changes in real-time:
 * <ul><li><code>cluster.routing.allocation.balance.shard</code> - The <b>shard balance</b> defines the weight factor
 * for shards allocated on a {@link RoutingNode}</li>
 * <li><code>cluster.routing.allocation.balance.index</code> - The <b>index balance</b> defines a factor to the number
 * of {@link org.opensearch.cluster.routing.ShardRouting}s per index allocated on a specific node</li>
 * <li><code>cluster.routing.allocation.balance.threshold</code> - A <b>threshold</b> to set the minimal optimization
 * value of operations that should be performed</li>
 * <li><code>cluster.routing.allocation.balance.prefer_primary</code> - Defines whether primary shard balance is desired</li>
 * <li><code>cluster.routing.allocation.balance.disk_usage</code> - The <b>disk-usage balance</b> defines the weight
 * factor for the bytes held by the shards allocated on a node, relative to the per-node average. Defaults to
 * {@code 0.0f} (disabled). See {@link #DISK_USAGE_BALANCE_FACTOR_SETTING}.</li>
 * <li><code>cluster.routing.allocation.balance.mode</code> - Whether the shard and index terms are shard-count
 * deviations ({@code count}, the default) or deviations relative to their averages ({@code ratio}). See
 * {@link #BALANCE_MODE_SETTING}.</li>
 * </ul>
 * <p>
 * These parameters are combined in a {@link WeightFunction} that allows calculation of node weights which
 * are used to re-balance shards based on global as well as per-index factors.
 *
 * @opensearch.internal
 */
public class BalancedShardsAllocator implements ShardsAllocator {

    private static final Logger logger = LogManager.getLogger(BalancedShardsAllocator.class);
    public static final TimeValue MIN_ALLOCATOR_TIMEOUT = TimeValue.timeValueSeconds(20);

    public static final Setting<Float> INDEX_BALANCE_FACTOR_SETTING = Setting.floatSetting(
        "cluster.routing.allocation.balance.index",
        0.55f,
        0.0f,
        Float.MAX_VALUE,
        new BalanceFactorValidator("cluster.routing.allocation.balance.index"),
        Property.Dynamic,
        Property.NodeScope
    );
    public static final Setting<Float> SHARD_BALANCE_FACTOR_SETTING = Setting.floatSetting(
        "cluster.routing.allocation.balance.shard",
        0.45f,
        0.0f,
        Float.MAX_VALUE,
        new BalanceFactorValidator("cluster.routing.allocation.balance.shard"),
        Property.Dynamic,
        Property.NodeScope
    );
    /**
     * Balance factor for the disk-usage term of the weight function. The default of {@code 0.0f} disables
     * byte bookkeeping and preserves the historical weight and rebalance behavior in {@code count} mode.
     *
     * <p>The three balance factors are normalized by their sum, so only their proportions matter. With a non-zero
     * factor, each node's weight gains
     * {@code disk_usage / (index + shard + disk_usage) * (nodeBytes - avgBytes) / avgBytes}, where
     * {@code nodeBytes} is the sum of the sizes of the shards the balancer has placed on the node and
     * {@code avgBytes} is their average per node. The term is zero when the average is zero.
     *
     * <p>Shard sizes are taken from the cluster info. A copy without a reported size uses the expected size
     * recorded on its routing entry (set for relocations and restores), a replica otherwise uses the size of its
     * primary, and a shard for which none of these is known counts as zero bytes.
     *
     * <p>See {@link #BALANCE_MODE_SETTING} for the scales of the terms and how the threshold applies.
     */
    public static final Setting<Float> DISK_USAGE_BALANCE_FACTOR_SETTING = Setting.floatSetting(
        "cluster.routing.allocation.balance.disk_usage",
        0.0f,
        0.0f,
        Float.MAX_VALUE,
        new BalanceFactorValidator("cluster.routing.allocation.balance.disk_usage"),
        Property.Dynamic,
        Property.NodeScope
    );

    /**
     * Selects the scale of the shard and index terms of the weight function. With {@code theta_x} denoting a
     * balance factor divided by the sum of the three balance factors:
     *
     * <ul>
     *   <li>{@link BalanceMode#COUNT} (default): shard-count deviations,
     *       {@code theta_shard * (n.numShards - avg) + theta_index * (n.numShards(i) - avg(i))}. With
     *       {@link #DISK_USAGE_BALANCE_FACTOR_SETTING} at its default of zero this is the historical weight
     *       function, evaluated with the historical arithmetic.</li>
     *   <li>{@link BalanceMode#RATIO}: deviations relative to the average,
     *       {@code theta_shard * (n.numShards - avg) / avg + theta_index * (n.numShards(i) - avg(i)) / avg(i)}.
     *       A term whose average is zero contributes zero.</li>
     * </ul>
     *
     * In both modes the disk-usage term, when enabled, is {@code theta_disk * (n.bytes - avgBytes) / avgBytes}, so
     * in {@code ratio} mode all three terms are relative deviations and the factors can be weighed against each
     * other directly.
     *
     * <p>{@link #THRESHOLD_SETTING} is compared with the weight difference between two nodes, with a tolerance of
     * {@code 0.001}. In {@code count} mode with zero disk weight, the difference must also exceed {@code 1.0}.
     * With {@code ratio} mode or a non-zero disk weight, a relocation instead needs to reduce the absolute
     * difference between the nodes' weights. Thresholds below {@code 1.0} can then allow beneficial moves.
     *
     * <p>One shard produces a larger relative deviation for an index with fewer shards.
     */
    public static final Setting<BalanceMode> BALANCE_MODE_SETTING = new Setting<>(
        "cluster.routing.allocation.balance.mode",
        BalanceMode.COUNT.toString(),
        BalanceMode::parse,
        Property.Dynamic,
        Property.NodeScope
    );

    /**
     * Move primary shards first from node for shard movement when shards can not stay on node anymore. {@link LocalShardsBalancer#moveShards()}
     */
    public static final Setting<Boolean> SHARD_MOVE_PRIMARY_FIRST_SETTING = Setting.boolSetting(
        "cluster.routing.allocation.move.primary_first",
        false,
        Property.Dynamic,
        Property.NodeScope,
        Property.Deprecated
    );

    /**
     * Decides order in which to move shards from node when shards can not stay on node anymore. {@link LocalShardsBalancer#moveShards()}
     * Encapsulates behavior of above SHARD_MOVE_PRIMARY_FIRST_SETTING.
     */
    public static final Setting<ShardMovementStrategy> SHARD_MOVEMENT_STRATEGY_SETTING = new Setting<ShardMovementStrategy>(
        "cluster.routing.allocation.shard_movement_strategy",
        ShardMovementStrategy.NO_PREFERENCE.toString(),
        ShardMovementStrategy::parse,
        Property.Dynamic,
        Property.NodeScope
    );

    public static final Setting<Float> THRESHOLD_SETTING = Setting.floatSetting(
        "cluster.routing.allocation.balance.threshold",
        1.0f,
        0.0f,
        Property.Dynamic,
        Property.NodeScope
    );

    public static final Setting<Long> PRIMARY_CONSTRAINT_THRESHOLD_SETTING = Setting.longSetting(
        "cluster.routing.allocation.primary_constraint.threshold",
        10,
        0,
        Property.Dynamic,
        Property.NodeScope
    );

    /**
     * This setting governs whether primary shards balance is desired during allocation. This is used by {@link ConstraintTypes#isPerIndexPrimaryShardsPerNodeBreached()}
     * and {@link ConstraintTypes#isPrimaryShardsPerNodeBreached} which is used during unassigned shard allocation
     * {@link LocalShardsBalancer#allocateUnassigned()} and shard re-balance/relocation to a different node via {@link LocalShardsBalancer#balance()} .
     */

    public static final Setting<Boolean> PREFER_PRIMARY_SHARD_BALANCE = Setting.boolSetting(
        "cluster.routing.allocation.balance.prefer_primary",
        false,
        Property.Dynamic,
        Property.NodeScope
    );

    public static final Setting<Boolean> PREFER_PRIMARY_SHARD_REBALANCE = Setting.boolSetting(
        "cluster.routing.allocation.rebalance.primary.enable",
        false,
        Property.Dynamic,
        Property.NodeScope
    );

    public static final Setting<Boolean> IGNORE_THROTTLE_FOR_REMOTE_RESTORE = Setting.boolSetting(
        "cluster.routing.allocation.remote_primary.ignore_throttle",
        true,
        Property.Dynamic,
        Property.NodeScope
    );

    public static final Setting<Float> PRIMARY_SHARD_REBALANCE_BUFFER = Setting.floatSetting(
        "cluster.routing.allocation.rebalance.primary.buffer",
        0.10f,
        0.0f,
        Property.Dynamic,
        Property.NodeScope
    );

    public static final Setting<Boolean> CLUSTER_ALLOCATION_FILTER_AWARE_BALANCE = Setting.boolSetting(
        "cluster.routing.allocation.balance.cluster_allocation_filter_aware.enable",
        true,
        Property.Dynamic,
        Property.NodeScope
    );

    public static final Setting<TimeValue> ALLOCATOR_TIMEOUT_SETTING = Setting.timeSetting(
        "cluster.routing.allocation.balanced_shards_allocator.allocator_timeout",
        TimeValue.MINUS_ONE,
        TimeValue.MINUS_ONE,
        timeValue -> {
            if (timeValue.compareTo(MIN_ALLOCATOR_TIMEOUT) < 0 && timeValue.compareTo(TimeValue.MINUS_ONE) != 0) {
                throw new IllegalArgumentException(
                    "Setting ["
                        + "cluster.routing.allocation.balanced_shards_allocator.allocator_timeout"
                        + "] should be more than 20s or -1ms to disable timeout"
                );
            }
        },
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Adjusts the priority of the followup reroute task when current round times out. NORMAL is right for reasonable clusters,
     * but for a cluster in a messed up state which is starving NORMAL priority tasks, it might be necessary to raise this higher
     * to allocate shards.
     */
    public static final Setting<Priority> FOLLOW_UP_REROUTE_PRIORITY_SETTING = new Setting<>(
        "cluster.routing.allocation.balanced_shards_allocator.schedule_reroute.priority",
        Priority.NORMAL.toString(),
        BalancedShardsAllocator::parseReroutePriority,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    private static Priority parseReroutePriority(String priorityString) {
        final Priority priority = Priority.valueOf(priorityString.toUpperCase(Locale.ROOT));
        switch (priority) {
            case NORMAL:
            case HIGH:
            case URGENT:
                return priority;
        }
        throw new IllegalArgumentException(
            "priority [" + priority + "] not supported for [" + FOLLOW_UP_REROUTE_PRIORITY_SETTING.getKey() + "]"
        );
    }

    private volatile boolean movePrimaryFirst;
    private volatile ShardMovementStrategy shardMovementStrategy;

    private volatile boolean preferPrimaryShardBalance;
    private volatile boolean preferPrimaryShardRebalance;
    private volatile boolean clusterAllocationFilterAwareBalanceEnabled;
    private volatile float preferPrimaryShardRebalanceBuffer;
    private volatile float indexBalanceFactor;
    private volatile float shardBalanceFactor;
    private volatile float diskUsageBalanceFactor;
    private volatile BalanceMode balanceMode;
    private volatile WeightFunction weightFunction;
    private volatile float threshold;
    private volatile long primaryConstraintThreshold;

    private volatile boolean ignoreThrottleInRestore;
    private volatile TimeValue allocatorTimeout;
    private volatile Priority followUpRerouteTaskPriority;
    private long startTime;
    private RerouteService rerouteService;

    public BalancedShardsAllocator(Settings settings) {
        this(settings, new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS));
    }

    @Inject
    public BalancedShardsAllocator(Settings settings, ClusterSettings clusterSettings) {
        setPreferPrimaryShardRebalanceBuffer(PRIMARY_SHARD_REBALANCE_BUFFER.get(settings));
        setIgnoreThrottleInRestore(IGNORE_THROTTLE_FOR_REMOTE_RESTORE.get(settings));
        updateBalanceWeights(settings);
        setThreshold(THRESHOLD_SETTING.get(settings));
        setPrimaryConstraintThresholdSetting(PRIMARY_CONSTRAINT_THRESHOLD_SETTING.get(settings));
        setPreferPrimaryShardBalance(PREFER_PRIMARY_SHARD_BALANCE.get(settings));
        setPreferPrimaryShardRebalance(PREFER_PRIMARY_SHARD_REBALANCE.get(settings));
        setClusterAllocationFilterAwareBalanceEnabled(CLUSTER_ALLOCATION_FILTER_AWARE_BALANCE.get(settings));
        setShardMovementStrategy(SHARD_MOVEMENT_STRATEGY_SETTING.get(settings));
        setAllocatorTimeout(ALLOCATOR_TIMEOUT_SETTING.get(settings));
        setFollowUpRerouteTaskPriority(FOLLOW_UP_REROUTE_PRIORITY_SETTING.get(settings));
        clusterSettings.addSettingsUpdateConsumer(PREFER_PRIMARY_SHARD_BALANCE, this::setPreferPrimaryShardBalance);
        clusterSettings.addSettingsUpdateConsumer(SHARD_MOVE_PRIMARY_FIRST_SETTING, this::setMovePrimaryFirst);
        clusterSettings.addSettingsUpdateConsumer(SHARD_MOVEMENT_STRATEGY_SETTING, this::setShardMovementStrategy);
        // Validate each changed key before applying the complete update in the grouped consumer.
        clusterSettings.addSettingsUpdateConsumer(INDEX_BALANCE_FACTOR_SETTING, value -> {});
        clusterSettings.addSettingsUpdateConsumer(SHARD_BALANCE_FACTOR_SETTING, value -> {});
        clusterSettings.addSettingsUpdateConsumer(DISK_USAGE_BALANCE_FACTOR_SETTING, value -> {});
        clusterSettings.addSettingsUpdateConsumer(BALANCE_MODE_SETTING, value -> {});
        clusterSettings.addSettingsUpdateConsumer(
            this::updateBalanceWeights,
            List.of(INDEX_BALANCE_FACTOR_SETTING, SHARD_BALANCE_FACTOR_SETTING, DISK_USAGE_BALANCE_FACTOR_SETTING, BALANCE_MODE_SETTING)
        );
        clusterSettings.addSettingsUpdateConsumer(PRIMARY_SHARD_REBALANCE_BUFFER, this::updatePreferPrimaryShardBalanceBuffer);
        clusterSettings.addSettingsUpdateConsumer(PREFER_PRIMARY_SHARD_REBALANCE, this::setPreferPrimaryShardRebalance);
        clusterSettings.addSettingsUpdateConsumer(
            CLUSTER_ALLOCATION_FILTER_AWARE_BALANCE,
            this::setClusterAllocationFilterAwareBalanceEnabled
        );
        clusterSettings.addSettingsUpdateConsumer(THRESHOLD_SETTING, this::setThreshold);
        clusterSettings.addSettingsUpdateConsumer(PRIMARY_CONSTRAINT_THRESHOLD_SETTING, this::setPrimaryConstraintThresholdSetting);
        clusterSettings.addSettingsUpdateConsumer(IGNORE_THROTTLE_FOR_REMOTE_RESTORE, this::setIgnoreThrottleInRestore);
        clusterSettings.addSettingsUpdateConsumer(ALLOCATOR_TIMEOUT_SETTING, this::setAllocatorTimeout);
        clusterSettings.addSettingsUpdateConsumer(FOLLOW_UP_REROUTE_PRIORITY_SETTING, this::setFollowUpRerouteTaskPriority);
    }

    @Override
    public void setRerouteService(RerouteService rerouteService) {
        assert this.rerouteService == null : "RerouteService is already set";
        this.rerouteService = rerouteService;
    }

    /**
     * Changes in deprecated setting SHARD_MOVE_PRIMARY_FIRST_SETTING affect value of its replacement setting SHARD_MOVEMENT_STRATEGY_SETTING.
     */
    private void setMovePrimaryFirst(boolean movePrimaryFirst) {
        this.movePrimaryFirst = movePrimaryFirst;
        setShardMovementStrategy(this.shardMovementStrategy);
    }

    private void setIgnoreThrottleInRestore(boolean ignoreThrottleInRestore) {
        this.ignoreThrottleInRestore = ignoreThrottleInRestore;
    }

    /**
     * Sets the correct Shard movement strategy to use.
     * If users are still using deprecated setting `move_primary_first`, we want behavior to remain unchanged.
     * In the event of changing ShardMovementStrategy setting from default setting NO_PREFERENCE to either PRIMARY_FIRST or REPLICA_FIRST, we want that
     * to have priority over values set in move_primary_first setting.
     */
    private void setShardMovementStrategy(ShardMovementStrategy shardMovementStrategy) {
        this.shardMovementStrategy = shardMovementStrategy;
        if (shardMovementStrategy == ShardMovementStrategy.NO_PREFERENCE && this.movePrimaryFirst) {
            this.shardMovementStrategy = ShardMovementStrategy.PRIMARY_FIRST;
        }
    }

    private void setPreferPrimaryShardRebalanceBuffer(float preferPrimaryShardRebalanceBuffer) {
        this.preferPrimaryShardRebalanceBuffer = preferPrimaryShardRebalanceBuffer;
    }

    /**
     * Applies an update to any of the balance factors or the balance mode as a single step.
     *
     * @param balanceSettings the effective values of those settings after the update; absent keys take their defaults
     */
    private void updateBalanceWeights(Settings balanceSettings) {
        this.indexBalanceFactor = INDEX_BALANCE_FACTOR_SETTING.get(balanceSettings);
        this.shardBalanceFactor = SHARD_BALANCE_FACTOR_SETTING.get(balanceSettings);
        this.diskUsageBalanceFactor = DISK_USAGE_BALANCE_FACTOR_SETTING.get(balanceSettings);
        this.balanceMode = BALANCE_MODE_SETTING.get(balanceSettings);
        updateWeightFunction();
    }

    private void updatePreferPrimaryShardBalanceBuffer(float preferPrimaryShardBalanceBuffer) {
        this.preferPrimaryShardRebalanceBuffer = preferPrimaryShardBalanceBuffer;
        updateWeightFunction();
    }

    private void updateWeightFunction() {
        weightFunction = new WeightFunction(
            this.indexBalanceFactor,
            this.shardBalanceFactor,
            this.diskUsageBalanceFactor,
            this.preferPrimaryShardRebalanceBuffer,
            this.primaryConstraintThreshold,
            this.preferPrimaryShardBalance,
            this.preferPrimaryShardRebalance,
            this.balanceMode == BalanceMode.RATIO
        );
    }

    /**
     * When primary shards balance is desired, enable primary shard balancing constraints
     * @param preferPrimaryShardBalance boolean to prefer balancing by primary shard
     */
    private void setPreferPrimaryShardBalance(boolean preferPrimaryShardBalance) {
        this.preferPrimaryShardBalance = preferPrimaryShardBalance;
        this.weightFunction.updateAllocationConstraint(INDEX_PRIMARY_SHARD_BALANCE_CONSTRAINT_ID, preferPrimaryShardBalance);
        this.weightFunction.updateAllocationConstraint(CLUSTER_PRIMARY_SHARD_BALANCE_CONSTRAINT_ID, preferPrimaryShardBalance);
        this.weightFunction.updateRebalanceConstraint(INDEX_PRIMARY_SHARD_BALANCE_CONSTRAINT_ID, preferPrimaryShardBalance);
    }

    private void setPreferPrimaryShardRebalance(boolean preferPrimaryShardRebalance) {
        this.preferPrimaryShardRebalance = preferPrimaryShardRebalance;
        this.weightFunction.updateRebalanceConstraint(CLUSTER_PRIMARY_SHARD_REBALANCE_CONSTRAINT_ID, preferPrimaryShardRebalance);
    }

    private void setClusterAllocationFilterAwareBalanceEnabled(boolean clusterAllocationFilterAwareBalanceEnabled) {
        this.clusterAllocationFilterAwareBalanceEnabled = clusterAllocationFilterAwareBalanceEnabled;
    }

    private void setThreshold(float threshold) {
        this.threshold = threshold;
    }

    private void setPrimaryConstraintThresholdSetting(long threshold) {
        this.primaryConstraintThreshold = threshold;
        this.weightFunction.updatePrimaryConstraintThreshold(threshold);
    }

    private void setAllocatorTimeout(TimeValue allocatorTimeout) {
        this.allocatorTimeout = allocatorTimeout;
    }

    private void setFollowUpRerouteTaskPriority(Priority followUpRerouteTaskPriority) {
        this.followUpRerouteTaskPriority = followUpRerouteTaskPriority;
    }

    protected boolean allocatorTimedOut() {
        if (allocatorTimeout.equals(TimeValue.MINUS_ONE)) {
            if (logger.isTraceEnabled()) {
                logger.trace("Allocator timeout is disabled. Will not short circuit allocator tasks");
            }
            return false;
        }
        return System.nanoTime() - this.startTime > allocatorTimeout.nanos();
    }

    @Override
    public void allocate(RoutingAllocation allocation) {
        if (allocation.routingNodes().size() == 0) {
            failAllocationOfNewPrimaries(allocation);
            return;
        }
        final ShardsBalancer localShardsBalancer = new LocalShardsBalancer(
            logger,
            allocation,
            shardMovementStrategy,
            weightFunction,
            threshold,
            preferPrimaryShardBalance,
            preferPrimaryShardRebalance,
            clusterAllocationFilterAwareBalanceEnabled,
            ignoreThrottleInRestore,
            this::allocatorTimedOut
        );
        this.startTime = System.nanoTime();
        localShardsBalancer.allocateUnassigned();
        localShardsBalancer.moveShards();
        localShardsBalancer.balance();
        scheduleRerouteIfAllocatorTimedOut();

        final ShardsBalancer remoteShardsBalancer = new RemoteShardsBalancer(logger, allocation);
        remoteShardsBalancer.allocateUnassigned();
        remoteShardsBalancer.moveShards();
        remoteShardsBalancer.balance();

    }

    @Override
    public ShardAllocationDecision decideShardAllocation(final ShardRouting shard, final RoutingAllocation allocation) {
        ShardsBalancer localShardsBalancer = new LocalShardsBalancer(
            logger,
            allocation,
            shardMovementStrategy,
            weightFunction,
            threshold,
            preferPrimaryShardBalance,
            preferPrimaryShardRebalance,
            clusterAllocationFilterAwareBalanceEnabled,
            ignoreThrottleInRestore,
            () -> false // as we don't need to check if timed out or not while just understanding ShardAllocationDecision
        );
        AllocateUnassignedDecision allocateUnassignedDecision = AllocateUnassignedDecision.NOT_TAKEN;
        MoveDecision moveDecision = MoveDecision.NOT_TAKEN;
        if (shard.unassigned()) {
            allocateUnassignedDecision = localShardsBalancer.decideAllocateUnassigned(shard);
        } else {
            moveDecision = localShardsBalancer.decideMove(shard);
            if (moveDecision.isDecisionTaken() && moveDecision.canRemain()) {
                MoveDecision rebalanceDecision = localShardsBalancer.decideRebalance(shard);
                moveDecision = rebalanceDecision.withRemainDecision(moveDecision.getCanRemainDecision());
            }
        }
        return new ShardAllocationDecision(allocateUnassignedDecision, moveDecision);
    }

    private void failAllocationOfNewPrimaries(RoutingAllocation allocation) {
        RoutingNodes routingNodes = allocation.routingNodes();
        assert routingNodes.size() == 0 : routingNodes;
        final RoutingNodes.UnassignedShards.UnassignedIterator unassignedIterator = routingNodes.unassigned().iterator();
        while (unassignedIterator.hasNext()) {
            final ShardRouting shardRouting = unassignedIterator.next();
            final UnassignedInfo unassignedInfo = shardRouting.unassignedInfo();
            if (shardRouting.primary() && unassignedInfo.getLastAllocationStatus() == AllocationStatus.NO_ATTEMPT) {
                unassignedIterator.updateUnassigned(
                    new UnassignedInfo(
                        unassignedInfo.getReason(),
                        unassignedInfo.getMessage(),
                        unassignedInfo.getFailure(),
                        unassignedInfo.getNumFailedAllocations(),
                        unassignedInfo.getUnassignedTimeInNanos(),
                        unassignedInfo.getUnassignedTimeInMillis(),
                        unassignedInfo.isDelayed(),
                        AllocationStatus.DECIDERS_NO,
                        unassignedInfo.getFailedNodeIds()
                    ),
                    shardRouting.recoverySource(),
                    allocation.changes()
                );
            }
        }
    }

    private void scheduleRerouteIfAllocatorTimedOut() {
        if (allocatorTimedOut()) {
            if (rerouteService == null) {
                logger.info("RerouteService not set to schedule reroute after allocator time out");
                return;
            }
            rerouteService.reroute(
                "reroute after balanced shards allocator timed out",
                followUpRerouteTaskPriority,
                ActionListener.wrap(
                    r -> logger.trace("reroute after balanced shards allocator timed out completed"),
                    e -> logger.debug("reroute after balanced shards allocator timed out failed", e)
                )
            );
        }
    }

    /**
     * Returns the currently configured delta threshold
     */
    public float getThreshold() {
        return threshold;
    }

    /**
     * Returns the index related weight factor.
     */
    public float getIndexBalance() {
        return weightFunction.indexBalance;
    }

    /**
     * Returns the shard related weight factor.
     */
    public float getShardBalance() {
        return weightFunction.shardBalance;
    }

    /**
     * Returns the disk-usage related weight factor.
     */
    public float getDiskUsageBalance() {
        return weightFunction.diskUsageBalance;
    }

    /**
     * Returns preferPrimaryShardBalance.
     */
    public boolean getPreferPrimaryBalance() {
        return preferPrimaryShardBalance;
    }

    /**
     * Validator shared by {@link #INDEX_BALANCE_FACTOR_SETTING}, {@link #SHARD_BALANCE_FACTOR_SETTING} and
     * {@link #DISK_USAGE_BALANCE_FACTOR_SETTING}. Each factor must be a number, and the three factors together must
     * satisfy {@link #validateBalanceFactors}, the same rule {@link WeightFunction} enforces when it is constructed.
     *
     * @opensearch.internal
     */
    static final class BalanceFactorValidator implements Setting.Validator<Float> {

        private final String key;

        BalanceFactorValidator(String key) {
            this.key = key;
        }

        @Override
        public void validate(Float value) {
            // the range check of a float setting lets NaN through because every comparison with NaN is false
            if (Float.isFinite(value) == false) {
                throw new IllegalArgumentException("Illegal value for [" + key + "]: must be a finite number but was [" + value + "]");
            }
        }

        @Override
        public void validate(final Float value, final Map<Setting<?>, Object> settings) {
            validateBalanceFactors(
                factor(INDEX_BALANCE_FACTOR_SETTING, value, settings),
                factor(SHARD_BALANCE_FACTOR_SETTING, value, settings),
                factor(DISK_USAGE_BALANCE_FACTOR_SETTING, value, settings)
            );
        }

        private float factor(Setting<Float> setting, Float value, Map<Setting<?>, Object> settings) {
            return setting.getKey().equals(key) ? value : (Float) settings.get(setting);
        }

        @Override
        public Iterator<Setting<?>> settings() {
            final List<Setting<?>> otherFactors = new ArrayList<>(3);
            otherFactors.add(INDEX_BALANCE_FACTOR_SETTING);
            otherFactors.add(SHARD_BALANCE_FACTOR_SETTING);
            otherFactors.add(DISK_USAGE_BALANCE_FACTOR_SETTING);
            otherFactors.removeIf(setting -> setting.getKey().equals(key));
            return otherFactors.iterator();
        }
    }

    /**
     * Rejects balance factors the weight function cannot normalize: each factor must be finite and non-negative and
     * at least one of them must be positive. The sum is taken in {@code double} so that factors near
     * {@link Float#MAX_VALUE}, which the settings allow, cannot overflow it.
     */
    static void validateBalanceFactors(float indexBalance, float shardBalance, float diskUsageBalance) {
        final double sum = (double) indexBalance + shardBalance + diskUsageBalance;
        // every comparison with NaN is false, so phrasing the checks positively rejects NaN factors as well
        final boolean nonNegative = indexBalance >= 0.0f && shardBalance >= 0.0f && diskUsageBalance >= 0.0f;
        final boolean positiveFiniteSum = sum > 0.0 && Double.isFinite(sum);
        if (nonNegative == false || positiveFiniteSum == false) {
            throw new IllegalArgumentException(
                "Balance factors ["
                    + INDEX_BALANCE_FACTOR_SETTING.getKey()
                    + "], ["
                    + SHARD_BALANCE_FACTOR_SETTING.getKey()
                    + "] and ["
                    + DISK_USAGE_BALANCE_FACTOR_SETTING.getKey()
                    + "] must be finite, non-negative and must sum to a value greater than zero but were ["
                    + indexBalance
                    + "], ["
                    + shardBalance
                    + "] and ["
                    + diskUsageBalance
                    + "]"
            );
        }
    }

    /**
     * This class is the primary weight function used to create balanced over nodes and shards in the cluster.
     * Currently this function has 3 properties:
     * <ul>
     * <li><code>index balance</code> - balance property over shards per index</li>
     * <li><code>shard balance</code> - balance property over shards per cluster</li>
     * <li><code>disk-usage balance</code> - balance property over the bytes held by the shards on a node</li>
     * </ul>
     * <p>
     * Each of these properties are expressed as factor such that the properties factor defines the relative
     * importance of the property for the weight function. For example if the weight function should calculate
     * the weights only based on a global (shard) balance the index balance can be set to {@code 0.0} and will
     * in turn have no effect on the distribution.
     * </p>
     * The factors are normalized by their sum, <code>theta<sub>x</sub> = xBalance / (indexBalance + shardBalance +
     * diskUsageBalance)</code>, and the weight is calculated based on the following formula:
     * <ul>
     * <li>
     * <code>weight<sub>index</sub>(node, index) = theta<sub>index</sub> * (node.numShards(index) - avgShardsPerNode(index))</code>
     * </li>
     * <li>
     * <code>weight<sub>node</sub>(node, index) = theta<sub>shard</sub> * (node.numShards() - avgShardsPerNode)</code>
     * </li>
     * <li>
     * <code>weight<sub>disk</sub>(node) = theta<sub>disk</sub> * (node.diskUsageInBytes() - avgDiskUsage) / avgDiskUsage</code>
     * (omitted when {@code diskUsageBalance} is zero, and {@code 0} when {@code avgDiskUsage} is zero)
     * </li>
     * </ul>
     * <code>weight(node, index) = weight<sub>index</sub>(node, index) + weight<sub>node</sub>(node, index) + weight<sub>disk</sub>(node)</code>
     * <p>
     * In {@link BalanceMode#RATIO} the index and node terms are additionally divided by their respective average
     * (and are {@code 0} when that average is zero), which makes all three terms relative deviations. See
     * {@link #BALANCE_MODE_SETTING} and {@link #DISK_USAGE_BALANCE_FACTOR_SETTING}.
     * <p>
     * package-private for testing
     */
    static class WeightFunction {

        private final float indexBalance;
        private final float shardBalance;
        private final float diskUsageBalance;
        private final float theta0;
        private final float theta1;
        private final float theta2;
        private final boolean ratioMode;
        private long primaryConstraintThreshold;
        private AllocationConstraints constraints;
        private RebalanceConstraints rebalanceConstraints;

        WeightFunction(
            float indexBalance,
            float shardBalance,
            float diskUsageBalance,
            float preferPrimaryBalanceBuffer,
            long primaryConstraintThreshold,
            boolean preferPrimaryShardBalance,
            boolean preferPrimaryShardRebalance,
            boolean ratioMode
        ) {
            validateBalanceFactors(indexBalance, shardBalance, diskUsageBalance);
            final float sum = indexBalance + shardBalance + diskUsageBalance;
            if (Float.isFinite(sum)) {
                // the historical arithmetic; adding a zero disk-usage factor leaves the sum bit-for-bit unchanged
                theta0 = shardBalance / sum;
                theta1 = indexBalance / sum;
                theta2 = diskUsageBalance / sum;
            } else {
                // the factors are individually valid but their float sum overflowed, which would turn every theta into zero
                final double exactSum = (double) indexBalance + shardBalance + diskUsageBalance;
                theta0 = (float) (shardBalance / exactSum);
                theta1 = (float) (indexBalance / exactSum);
                theta2 = (float) (diskUsageBalance / exactSum);
            }
            this.indexBalance = indexBalance;
            this.shardBalance = shardBalance;
            this.diskUsageBalance = diskUsageBalance;
            this.ratioMode = ratioMode;
            this.primaryConstraintThreshold = primaryConstraintThreshold;
            RebalanceParameter rebalanceParameter = new RebalanceParameter(preferPrimaryBalanceBuffer);
            this.constraints = new AllocationConstraints();
            this.rebalanceConstraints = new RebalanceConstraints(rebalanceParameter);
            // Enable index shard per node breach constraint
            updateAllocationConstraint(INDEX_SHARD_PER_NODE_BREACH_CONSTRAINT_ID, true);
            updateAllocationConstraint(INDEX_PRIMARY_SHARD_BALANCE_CONSTRAINT_ID, preferPrimaryShardBalance);
            updateAllocationConstraint(CLUSTER_PRIMARY_SHARD_BALANCE_CONSTRAINT_ID, preferPrimaryShardBalance);
            updateRebalanceConstraint(INDEX_PRIMARY_SHARD_BALANCE_CONSTRAINT_ID, preferPrimaryShardBalance);
            updateRebalanceConstraint(CLUSTER_PRIMARY_SHARD_REBALANCE_CONSTRAINT_ID, preferPrimaryShardRebalance);
        }

        public float weightWithAllocationConstraints(ShardsBalancer balancer, ModelNode node, String index) {
            float balancerWeight = weight(balancer, node, index);
            return balancerWeight + constraints.weight(balancer, node, index, primaryConstraintThreshold);
        }

        /**
         * Returns {@code true} if the disk-usage term is enabled. {@link LocalShardsBalancer} looks up and tracks
         * shard sizes only in that case, so the default costs nothing.
         */
        boolean tracksDiskUsage() {
            return theta2 > 0.0f;
        }

        /**
         * Returns {@code true} if the effect of relocating a shard on the weights of the two nodes involved has to
         * be computed for that shard, which is the case in {@link BalanceMode#RATIO} and whenever the disk-usage
         * term is enabled. Otherwise every relocation shifts both weights by exactly {@code 1.0} and the balancer
         * keeps the historical fixed-step checks.
         */
        boolean usesRelocationSpecificWeights() {
            return ratioMode || tracksDiskUsage();
        }

        public float weightWithRebalanceConstraints(ShardsBalancer balancer, ModelNode node, String index) {
            float balancerWeight = weight(balancer, node, index);
            return balancerWeight + rebalanceConstraints.weight(balancer, node, index, primaryConstraintThreshold);
        }

        /**
         * Computes the balance weight for a single (node, index) pair as described on {@link WeightFunction}.
         * <p>
         * In {@link BalanceMode#COUNT} the shard and index terms use the historical single-precision arithmetic, so
         * with the disk-usage term disabled the result is bit-for-bit what it was before the term and the mode were
         * introduced, and no disk-usage average is requested from the balancer.
         */
        float weight(ShardsBalancer balancer, ModelNode node, String index) {
            final float avgShards = balancer.avgShardsPerNode();
            final float avgIndexShards = balancer.avgShardsPerNode(index);
            final float weightShard = node.numShards() - avgShards;
            final float weightIndex = node.numShards(index) - avgIndexShards;
            if (ratioMode == false) {
                final float countWeight = theta0 * weightShard + theta1 * weightIndex;
                if (theta2 == 0.0f) {
                    return countWeight;
                }
                return (float) (countWeight + theta2 * relativeDiskUsage(balancer, node));
            }
            double weight = theta0 * relativeTo(weightShard, avgShards) + theta1 * relativeTo(weightIndex, avgIndexShards);
            if (theta2 != 0.0f) {
                weight += theta2 * relativeDiskUsage(balancer, node);
            }
            return (float) weight;
        }

        /**
         * Returns {@code deviation / average}, or zero if nothing is allocated on that axis: there is nothing to
         * balance, and the division would not be defined.
         */
        private static double relativeTo(float deviation, float average) {
            return average > 0.0f ? (double) deviation / average : 0.0;
        }

        /**
         * Returns {@code (nodeBytes - avgBytes) / avgBytes}, or zero if no bytes are tracked.
         * <p>
         * Byte counts are subtracted as integers and only the final ratio is computed in floating point. Converting
         * both operands first would round each of them and then cancel their leading digits, losing real
         * differences: with a single-precision average, differences below a megabyte already disappear at about ten
         * terabytes per node. The whole bytes of the average are therefore subtracted exactly, and the sub-byte
         * remainder that integer division drops from the average is applied afterwards.
         */
        private static double relativeDiskUsage(ShardsBalancer balancer, ModelNode node) {
            final long avgWholeBytes = balancer.avgDiskUsageInBytesPerNode();
            final double avgFractionalBytes = balancer.avgDiskUsageFractionalBytesPerNode();
            final double avgBytes = avgWholeBytes + avgFractionalBytes;
            if ((avgBytes > 0.0) == false) {
                return 0.0;
            }
            final long wholeBytesAboveAvg = node.diskUsageInBytes() - avgWholeBytes;
            return (wholeBytesAboveAvg - avgFractionalBytes) / avgBytes;
        }

        void updateAllocationConstraint(String constraint, boolean enable) {
            this.constraints.updateAllocationConstraint(constraint, enable);
        }

        void updateRebalanceConstraint(String constraint, boolean add) {
            this.rebalanceConstraints.updateRebalanceConstraint(constraint, add);
        }

        void updatePrimaryConstraintThreshold(long primaryConstraintThreshold) {
            this.primaryConstraintThreshold = primaryConstraintThreshold;
        }
    }

    /**
     * A model node.
     *
     * @opensearch.internal
     */
    public static class ModelNode implements Iterable<ModelIndex> {
        private final Map<String, ModelIndex> indices = new HashMap<>();
        private int numShards = 0;
        private int numPrimaryShards = 0;
        private long diskUsageInBytes = 0L;
        /**
         * The size each shard was added with, for the shards added with a non-zero size. {@link #removeShardAndGetSize} takes
         * the size from here instead of looking it up again, so a shard always leaves the node with exactly the
         * bytes it arrived with. Stays {@code null} while disk usage is not tracked.
         */
        private Map<ShardRouting, Long> shardSizesInBytes;
        private final RoutingNode routingNode;

        ModelNode(RoutingNode routingNode) {
            this.routingNode = routingNode;
        }

        public ModelIndex getIndex(String indexId) {
            return indices.get(indexId);
        }

        public String getNodeId() {
            return routingNode.nodeId();
        }

        public RoutingNode getRoutingNode() {
            return routingNode;
        }

        public int numShards() {
            return numShards;
        }

        public int numShards(String idx) {
            ModelIndex index = indices.get(idx);
            return index == null ? 0 : index.numShards();
        }

        public int numPrimaryShards(String idx) {
            ModelIndex index = indices.get(idx);
            return index == null ? 0 : index.numPrimaryShards();
        }

        public int numPrimaryShards() {
            return numPrimaryShards;
        }

        /**
         * Returns the sum of the sizes the shards on this node were {@link #addShard(ShardRouting, long) added} with.
         */
        public long diskUsageInBytes() {
            return diskUsageInBytes;
        }

        public int highestPrimary(String index) {
            ModelIndex idx = indices.get(index);
            if (idx != null) {
                return idx.highestPrimary();
            }
            return -1;
        }

        public void addShard(ShardRouting shard) {
            addShard(shard, 0L);
        }

        /**
         * Adds a shard that occupies the given number of bytes. Callers that do not balance by disk usage pass zero,
         * in which case nothing is recorded for the shard.
         */
        public void addShard(ShardRouting shard, long shardSizeInBytes) {
            assert shardSizeInBytes >= 0L : "negative size [" + shardSizeInBytes + "] for " + shard;
            ModelIndex index = indices.get(shard.getIndexName());
            if (index == null) {
                index = new ModelIndex(shard.getIndexName());
                indices.put(index.getIndexId(), index);
            }
            index.addShard(shard);
            if (shard.primary()) {
                numPrimaryShards++;
            }

            if (shardSizeInBytes > 0L) {
                if (shardSizesInBytes == null) {
                    shardSizesInBytes = new HashMap<>();
                }
                shardSizesInBytes.put(shard, shardSizeInBytes);
                diskUsageInBytes += shardSizeInBytes;
            }
            numShards++;
        }

        public void removeShard(ShardRouting shard) {
            removeShardAndGetSize(shard);
        }

        /** Removes a shard and returns the number of bytes it was added with. */
        long removeShardAndGetSize(ShardRouting shard) {
            ModelIndex index = indices.get(shard.getIndexName());
            if (index != null) {
                index.removeShard(shard);
                if (index.numShards() == 0) {
                    indices.remove(shard.getIndexName());
                }
            }

            if (shard.primary()) {
                numPrimaryShards--;
            }

            final Long shardSizeInBytes = shardSizesInBytes == null ? null : shardSizesInBytes.remove(shard);
            if (shardSizeInBytes != null) {
                diskUsageInBytes -= shardSizeInBytes;
            }
            numShards--;
            return shardSizeInBytes == null ? 0L : shardSizeInBytes;
        }

        @Override
        public String toString() {
            StringBuilder sb = new StringBuilder();
            sb.append("Node(").append(routingNode.nodeId()).append(")");
            return sb.toString();
        }

        @Override
        public Iterator<ModelIndex> iterator() {
            return indices.values().iterator();
        }

        public boolean containsShard(ShardRouting shard) {
            ModelIndex index = getIndex(shard.getIndexName());
            return index == null ? false : index.containsShard(shard);
        }
    }

    /**
     *  A {@link Balancer} used by the {@link BalancedShardsAllocator} to perform allocation operations
     * @deprecated As of 2.4.0, replaced by {@link LocalShardsBalancer}
     *
     * @opensearch.internal
     */
    @Deprecated
    public static class Balancer extends LocalShardsBalancer {
        public Balancer(
            Logger logger,
            RoutingAllocation allocation,
            ShardMovementStrategy shardMovementStrategy,
            BalancedShardsAllocator.WeightFunction weight,
            float threshold,
            boolean preferPrimaryBalance
        ) {
            super(logger, allocation, shardMovementStrategy, weight, threshold, preferPrimaryBalance, false, false, false, () -> false);
        }
    }

    /**
     * A model index.
     *
     * @opensearch.internal
     */
    static final class ModelIndex implements Iterable<ShardRouting> {
        private final String id;
        private final Set<ShardRouting> shards = new HashSet<>(4); // expect few shards of same index to be allocated on same node
        private final Set<ShardRouting> primaryShards = new HashSet<>();
        private int highestPrimary = -1;

        ModelIndex(String id) {
            this.id = id;
        }

        public int numPrimaryShards() {
            return primaryShards.size();
        }

        public int highestPrimary() {
            if (highestPrimary == -1) {
                int maxId = -1;
                for (ShardRouting shard : shards) {
                    if (shard.primary()) {
                        maxId = Math.max(maxId, shard.id());
                    }
                }
                return highestPrimary = maxId;
            }
            return highestPrimary;
        }

        public String getIndexId() {
            return id;
        }

        public int numShards() {
            return shards.size();
        }

        @Override
        public Iterator<ShardRouting> iterator() {
            return shards.iterator();
        }

        public void removeShard(ShardRouting shard) {
            highestPrimary = -1;
            assert shards.contains(shard) : "Shard not allocated on current node: " + shard;
            if (shard.primary()) {
                assert primaryShards.contains(shard) : "Primary shard not allocated on current node: " + shard;
                primaryShards.remove(shard);
            }
            shards.remove(shard);
        }

        public void addShard(ShardRouting shard) {
            highestPrimary = -1;
            assert shards.contains(shard) == false : "Shard already allocated on current node: " + shard;
            if (shard.primary()) {
                assert primaryShards.contains(shard) == false : "Primary shard already allocated on current node: " + shard;
                primaryShards.add(shard);
            }
            shards.add(shard);
        }

        public boolean containsShard(ShardRouting shard) {
            return shards.contains(shard);
        }
    }

    /**
     * A node sorter.
     *
     * @opensearch.internal
     */
    static final class NodeSorter extends IntroSorter {

        final ModelNode[] modelNodes;
        /* the nodes weights with respect to the current weight function / index */
        final float[] weights;
        private final WeightFunction function;
        private String index;
        private final ShardsBalancer balancer;
        private float pivotWeight;

        NodeSorter(ModelNode[] modelNodes, WeightFunction function, ShardsBalancer balancer) {
            this.function = function;
            this.balancer = balancer;
            this.modelNodes = modelNodes;
            weights = new float[modelNodes.length];
        }

        /**
         * Resets the sorter, recalculates the weights per node and sorts the
         * nodes by weight, with minimal weight first.
         */
        public void reset(String index, int from, int to) {
            this.index = index;
            for (int i = from; i < to; i++) {
                weights[i] = weight(modelNodes[i]);
            }
            sort(from, to);
        }

        public void reset(String index) {
            reset(index, 0, modelNodes.length);
        }

        public float weight(ModelNode node) {
            return function.weightWithRebalanceConstraints(balancer, node, index);
        }

        @Override
        protected void swap(int i, int j) {
            final ModelNode tmpNode = modelNodes[i];
            modelNodes[i] = modelNodes[j];
            modelNodes[j] = tmpNode;
            final float tmpWeight = weights[i];
            weights[i] = weights[j];
            weights[j] = tmpWeight;
        }

        @Override
        protected int compare(int i, int j) {
            return Float.compare(weights[i], weights[j]);
        }

        @Override
        protected void setPivot(int i) {
            pivotWeight = weights[i];
        }

        @Override
        protected int comparePivot(int j) {
            return Float.compare(pivotWeight, weights[j]);
        }

        public float delta() {
            return weights[weights.length - 1] - weights[0];
        }
    }
}
