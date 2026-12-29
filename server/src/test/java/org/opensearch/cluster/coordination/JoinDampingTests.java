/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.coordination;

import org.opensearch.Version;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodeRole;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Collections;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.containsString;

public class JoinDampingTests extends OpenSearchTestCase {

    private final AtomicLong nowMillis = new AtomicLong(randomLongBetween(0, 1_000_000));

    private ClusterSettings clusterSettings;

    private JoinDamping createJoinDamping(Settings settings) {
        clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        return new JoinDamping(settings, clusterSettings, nowMillis::get);
    }

    private static Settings enabled(int removalThreshold, String window) {
        return Settings.builder()
            .put(JoinDamping.ENABLED_SETTING.getKey(), true)
            .put(JoinDamping.REMOVAL_THRESHOLD_SETTING.getKey(), removalThreshold)
            .put(JoinDamping.WINDOW_SETTING.getKey(), window)
            .build();
    }

    private static DiscoveryNode node(String id, Set<DiscoveryNodeRole> roles) {
        return new DiscoveryNode(id, buildNewFakeTransportAddress(), Collections.emptyMap(), roles, Version.CURRENT);
    }

    private static DiscoveryNode dataNode(String id) {
        return node(id, Set.of(DiscoveryNodeRole.DATA_ROLE));
    }

    public void testDisabledByDefault() {
        final JoinDamping joinDamping = createJoinDamping(Settings.EMPTY);
        final DiscoveryNode node = dataNode("data");
        for (int i = 0; i < 20; i++) {
            joinDamping.onNodeRemoved(node);
        }
        assertTrue(joinDamping.getJoinRefusalReason(node).isEmpty());
    }

    public void testRefusesOnlyAfterMoreThanThresholdRemovals() {
        final JoinDamping joinDamping = createJoinDamping(enabled(3, "5m"));
        final DiscoveryNode node = dataNode("data");
        for (int i = 0; i < 3; i++) {
            joinDamping.onNodeRemoved(node);
            nowMillis.addAndGet(1000);
            assertTrue(joinDamping.getJoinRefusalReason(node).isEmpty());
        }
        joinDamping.onNodeRemoved(node);
        assertThat(joinDamping.getJoinRefusalReason(node).orElseThrow(), containsString("removed from the cluster [4] times"));
        assertTrue(joinDamping.getJoinRefusalReason(dataNode("other")).isEmpty());
    }

    public void testAcceptsAgainOnceOldestRemovalLeavesWindow() {
        final JoinDamping joinDamping = createJoinDamping(enabled(2, "5m"));
        final DiscoveryNode node = dataNode("data");
        final long firstRemoval = nowMillis.get();
        for (int i = 0; i < 3; i++) {
            joinDamping.onNodeRemoved(node);
            nowMillis.addAndGet(1000);
        }
        assertTrue(joinDamping.getJoinRefusalReason(node).isPresent());

        nowMillis.set(firstRemoval + 5 * 60 * 1000 - 1);
        assertTrue(joinDamping.getJoinRefusalReason(node).isPresent());

        nowMillis.set(firstRemoval + 5 * 60 * 1000);
        assertTrue(joinDamping.getJoinRefusalReason(node).isEmpty());
    }

    public void testReadmittedNodeIsDampedAgainByItsNextRemoval() {
        final JoinDamping joinDamping = createJoinDamping(enabled(2, "5m"));
        final DiscoveryNode node = dataNode("data");
        final long firstRemoval = nowMillis.get();
        for (int i = 0; i < 3; i++) {
            joinDamping.onNodeRemoved(node);
            nowMillis.addAndGet(60 * 1000);
        }
        nowMillis.set(firstRemoval + 5 * 60 * 1000);
        assertTrue(joinDamping.getJoinRefusalReason(node).isEmpty());

        joinDamping.onNodeRemoved(node);
        final String reason = joinDamping.getJoinRefusalReason(node).orElseThrow();
        assertThat(reason, containsString("removed from the cluster [3] times"));
        assertThat("refused until the second removal leaves the window", reason, containsString("join refused for another [1m]"));
    }

    public void testTracksNodeAcrossRestartsById() {
        final JoinDamping joinDamping = createJoinDamping(enabled(1, "5m"));
        final DiscoveryNode beforeRestart = dataNode("data");
        final DiscoveryNode afterRestart = new DiscoveryNode(
            beforeRestart.getName(),
            beforeRestart.getId(),
            buildNewFakeTransportAddress(),
            Collections.emptyMap(),
            beforeRestart.getRoles(),
            Version.CURRENT
        );
        assertNotEquals(beforeRestart.getEphemeralId(), afterRestart.getEphemeralId());
        joinDamping.onNodeRemoved(beforeRestart);
        joinDamping.onNodeRemoved(beforeRestart);
        assertTrue(joinDamping.getJoinRefusalReason(afterRestart).isPresent());
    }

    public void testNeverRefusesClusterManagerEligibleNodes() {
        final JoinDamping joinDamping = createJoinDamping(enabled(1, "5m"));
        final DiscoveryNode clusterManager = node("cm", Set.of(DiscoveryNodeRole.CLUSTER_MANAGER_ROLE, DiscoveryNodeRole.DATA_ROLE));
        for (int i = 0; i < 10; i++) {
            joinDamping.onNodeRemoved(clusterManager);
        }
        assertTrue(joinDamping.getJoinRefusalReason(clusterManager).isEmpty());
    }

    public void testClearForgetsHistory() {
        final JoinDamping joinDamping = createJoinDamping(enabled(1, "5m"));
        final DiscoveryNode node = dataNode("data");
        joinDamping.onNodeRemoved(node);
        joinDamping.onNodeRemoved(node);
        assertTrue(joinDamping.getJoinRefusalReason(node).isPresent());
        joinDamping.clear();
        assertTrue(joinDamping.getJoinRefusalReason(node).isEmpty());
    }

    public void testDynamicSettings() {
        final JoinDamping joinDamping = createJoinDamping(enabled(5, "5m"));
        final DiscoveryNode node = dataNode("data");
        for (int i = 0; i < 3; i++) {
            joinDamping.onNodeRemoved(node);
        }
        assertTrue(joinDamping.getJoinRefusalReason(node).isEmpty());

        clusterSettings.applySettings(enabled(2, "5m"));
        assertTrue(joinDamping.getJoinRefusalReason(node).isPresent());

        clusterSettings.applySettings(enabled(2, "1s"));
        nowMillis.addAndGet(1000);
        assertTrue(joinDamping.getJoinRefusalReason(node).isEmpty());

        joinDamping.onNodeRemoved(node);
        joinDamping.onNodeRemoved(node);
        joinDamping.onNodeRemoved(node);
        clusterSettings.applySettings(Settings.builder().put(JoinDamping.ENABLED_SETTING.getKey(), false).build());
        assertTrue(joinDamping.getJoinRefusalReason(node).isEmpty());
        clusterSettings.applySettings(enabled(2, "1s"));
        assertTrue("disabling forgets the history", joinDamping.getJoinRefusalReason(node).isEmpty());
    }
}
