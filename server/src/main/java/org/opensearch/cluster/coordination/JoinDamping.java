/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.coordination;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.LongSupplier;

/**
 * Stops a node that keeps being removed from the cluster from monopolising the cluster-manager by rejoining immediately. The elected
 * cluster-manager remembers when each node was recently removed and refuses joins from a node that was removed more than
 * {@link #REMOVAL_THRESHOLD_SETTING} times within {@link #WINDOW_SETTING}, until its oldest counted removal ages out of the window.
 * Cluster-manager-eligible nodes are never refused, so damping cannot delay quorum recovery.
 * <p>
 * Only the last {@code removal_threshold + 1} removal times are kept per node, so a node that is accepted again usually still has
 * {@code removal_threshold} removals inside the window, and its next removal damps it again straight away. Each further cycle
 * therefore costs the node a longer absence; this escalation is intended.
 * <p>
 * The history lives only on the elected cluster-manager and is dropped when it stops being leader. If a flapping node also
 * destabilises the cluster-manager, the new leader starts counting from zero.
 *
 * @opensearch.internal
 */
public class JoinDamping {

    private static final Logger logger = LogManager.getLogger(JoinDamping.class);

    private static final String SETTINGS_PREFIX = "cluster.coordination.join_damping.*";

    public static final Setting<Boolean> ENABLED_SETTING = Setting.boolSetting(
        "cluster.coordination.join_damping.enabled",
        false,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final Setting<Integer> REMOVAL_THRESHOLD_SETTING = Setting.intSetting(
        "cluster.coordination.join_damping.removal_threshold",
        5,
        1,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final Setting<TimeValue> WINDOW_SETTING = Setting.timeSetting(
        "cluster.coordination.join_damping.window",
        TimeValue.timeValueMinutes(5),
        TimeValue.timeValueSeconds(1),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    private final LongSupplier relativeTimeMillis;

    private boolean enabled;
    private int removalThreshold;
    private long windowMillis;

    // Most recent removal times per node id, oldest first, at most removalThreshold + 1 entries each.
    private final Map<String, Deque<Long>> removalTimesByNodeId = new HashMap<>();

    public JoinDamping(Settings settings, ClusterSettings clusterSettings, LongSupplier relativeTimeMillis) {
        this.relativeTimeMillis = relativeTimeMillis;
        this.enabled = ENABLED_SETTING.get(settings);
        this.removalThreshold = REMOVAL_THRESHOLD_SETTING.get(settings);
        this.windowMillis = WINDOW_SETTING.get(settings).millis();
        clusterSettings.addSettingsUpdateConsumer(ENABLED_SETTING, this::setEnabled);
        clusterSettings.addSettingsUpdateConsumer(REMOVAL_THRESHOLD_SETTING, this::setRemovalThreshold);
        clusterSettings.addSettingsUpdateConsumer(WINDOW_SETTING, this::setWindow);
    }

    private synchronized void setEnabled(boolean enabled) {
        this.enabled = enabled;
        if (enabled == false) {
            removalTimesByNodeId.clear();
        }
    }

    private synchronized void setRemovalThreshold(int removalThreshold) {
        this.removalThreshold = removalThreshold;
    }

    private synchronized void setWindow(TimeValue window) {
        this.windowMillis = window.millis();
    }

    /**
     * Records that the elected cluster-manager has removed {@code node} from the cluster state.
     */
    public synchronized void onNodeRemoved(DiscoveryNode node) {
        if (enabled == false || node.isClusterManagerNode()) {
            return;
        }
        final long now = relativeTimeMillis.getAsLong();
        final Deque<Long> removalTimes = removalTimesByNodeId.computeIfAbsent(node.getId(), k -> new ArrayDeque<>());
        pruneExpired(removalTimes, now);
        final boolean wasDamped = removalTimes.size() > removalThreshold;
        removalTimes.addLast(now);
        while (removalTimes.size() > removalThreshold + 1) {
            removalTimes.removeFirst();
        }
        if (wasDamped == false && removalTimes.size() > removalThreshold) {
            logger.warn(
                "node [{}] was removed from the cluster [{}] times within [{}]; refusing its joins for up to [{}] (see [{}])",
                node,
                removalTimes.size(),
                TimeValue.timeValueMillis(windowMillis),
                TimeValue.timeValueMillis(removalTimes.peekFirst() + windowMillis - now),
                SETTINGS_PREFIX
            );
        }
    }

    /**
     * Returns the reason to refuse a join from {@code node}, or empty if the join may proceed.
     */
    public synchronized Optional<String> getJoinRefusalReason(DiscoveryNode node) {
        if (enabled == false || node.isClusterManagerNode()) {
            return Optional.empty();
        }
        final Deque<Long> removalTimes = removalTimesByNodeId.get(node.getId());
        if (removalTimes == null) {
            return Optional.empty();
        }
        final long now = relativeTimeMillis.getAsLong();
        pruneExpired(removalTimes, now);
        if (removalTimes.isEmpty()) {
            removalTimesByNodeId.remove(node.getId());
            return Optional.empty();
        }
        if (removalTimes.size() <= removalThreshold) {
            return Optional.empty();
        }
        return Optional.of(
            "node ["
                + node
                + "] was removed from the cluster ["
                + removalTimes.size()
                + "] times within ["
                + TimeValue.timeValueMillis(windowMillis)
                + "]; join refused for another ["
                + TimeValue.timeValueMillis(removalTimes.peekFirst() + windowMillis - now)
                + "] (see ["
                + SETTINGS_PREFIX
                + "])"
        );
    }

    /**
     * Forgets all removals. Called when this node stops being the elected cluster-manager.
     */
    public synchronized void clear() {
        removalTimesByNodeId.clear();
    }

    private void pruneExpired(Deque<Long> removalTimes, long now) {
        while (removalTimes.isEmpty() == false && now - removalTimes.peekFirst() >= windowMillis) {
            removalTimes.removeFirst();
        }
    }
}
