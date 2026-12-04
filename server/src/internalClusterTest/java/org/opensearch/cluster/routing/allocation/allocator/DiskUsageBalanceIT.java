/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation.allocator;

import org.opensearch.action.admin.cluster.settings.ClusterUpdateSettingsRequestBuilder;
import org.opensearch.cluster.ClusterInfoService;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.MockInternalClusterInfoService;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.routing.RoutingNode;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.env.Environment;
import org.opensearch.monitor.fs.FsInfo;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.opensearch.cluster.routing.allocation.DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_DISK_THRESHOLD_ENABLED_SETTING;
import static org.opensearch.cluster.routing.allocation.DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_REROUTE_INTERVAL_SETTING;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
public class DiskUsageBalanceIT extends OpenSearchIntegTestCase {

    private static final long GB = 1024L * 1024L * 1024L;
    private static final long TB = 1024L * GB;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return Collections.singletonList(MockInternalClusterInfoService.TestPlugin.class);
    }

    @Override
    public Settings indexSettings() {
        return Settings.builder().put(super.indexSettings()).putNull(IndexMetadata.SETTING_DATA_PATH).build();
    }

    private static FsInfo.Path setDiskUsage(FsInfo.Path original, long totalBytes, long freeBytes) {
        return new FsInfo.Path(original.getPath(), original.getMount(), totalBytes, freeBytes, freeBytes);
    }

    public void testDynamicDiskUsageBalanceSettingsValidation() throws Exception {
        startSinglePathDataNode();

        assertAcked(updateBalanceFactorSettings(0.0f, 0.0f, 1.0f));
        expectThrows(IllegalArgumentException.class, () -> updateBalanceFactorSettings(0.0f, 0.0f, 0.0f).get());
        expectThrows(IllegalArgumentException.class, () -> updateBalanceFactorSettings(0.55f, 0.45f, -0.5f).get());
    }

    private void startSinglePathDataNode() {
        internalCluster().startNode(Settings.builder().put(Environment.PATH_DATA_SETTING.getKey(), createTempDir()));
    }

    private ClusterUpdateSettingsRequestBuilder updateBalanceFactorSettings(
        float indexBalance,
        float shardBalance,
        float diskUsageBalance
    ) {
        return updateTransientSettings(
            Settings.builder()
                .put(BalancedShardsAllocator.INDEX_BALANCE_FACTOR_SETTING.getKey(), indexBalance)
                .put(BalancedShardsAllocator.SHARD_BALANCE_FACTOR_SETTING.getKey(), shardBalance)
                .put(BalancedShardsAllocator.DISK_USAGE_BALANCE_FACTOR_SETTING.getKey(), diskUsageBalance)
        );
    }

    private ClusterUpdateSettingsRequestBuilder updateTransientSettings(Settings.Builder settings) {
        return client().admin().cluster().prepareUpdateSettings().setTransientSettings(settings);
    }

    public void testRebalancesDiskSkewedShardsWhenDiskUsageBalanceEnabled() throws Exception {
        for (int i = 0; i < 3; i++) {
            startSinglePathDataNode();
        }
        final List<String> nodeIds = new ArrayList<>();
        for (RoutingNode node : client().admin().cluster().prepareState().get().getState().getRoutingNodes()) {
            nodeIds.add(node.nodeId());
        }

        final MockInternalClusterInfoService clusterInfoService = configureMockClusterInfo();
        assertAcked(
            updateTransientSettings(
                Settings.builder()
                    .put(CLUSTER_ROUTING_ALLOCATION_DISK_THRESHOLD_ENABLED_SETTING.getKey(), false)
                    .put(CLUSTER_ROUTING_ALLOCATION_REROUTE_INTERVAL_SETTING.getKey(), "0ms")
                    .put("cluster.routing.allocation.cluster_concurrent_rebalance", 10)
            )
        );
        assertAcked(updateBalanceFactorSettings(0.0f, 1.0f, 0.0f));
        createSkewedHeavyAndLightIndices(nodeIds);
        clusterInfoService.refresh();
        ensureGreen("heavy", "light");

        // With disk_usage=0.0f and equal shard counts (3 per node), disk skew stays unchanged at 297 GB.
        final long spreadBefore = computeSpread(nodeDiskAndHeavyCounts());
        assertThat(spreadBefore, equalTo(297L * GB));

        // Dynamically enable disk-usage-aware balancing.
        assertAcked(updateBalanceFactorSettings(0.0f, 0.5f, 1.0f));
        clusterInfoService.refresh();

        assertBusy(() -> {
            final Map<String, long[]> stats = nodeDiskAndHeavyCounts();
            final long spreadAfter = computeSpread(stats);
            assertThat(spreadAfter, lessThan(spreadBefore));
            assertThat(spreadAfter, lessThanOrEqualTo(3L * GB));
            for (String nodeId : nodeIds) {
                assertThat(stats.get(nodeId)[1], equalTo(1L));
            }
        });
        ensureGreen("heavy", "light");
    }

    private MockInternalClusterInfoService configureMockClusterInfo() {
        final MockInternalClusterInfoService clusterInfoService = (MockInternalClusterInfoService) internalCluster()
            .getCurrentClusterManagerNodeInstance(ClusterInfoService.class);
        clusterInfoService.setUpdateFrequency(TimeValue.timeValueMillis(200));
        clusterInfoService.setDiskUsageFunctionAndRefresh((node, fsInfoPath) -> setDiskUsage(fsInfoPath, 10L * TB, 8L * TB));
        clusterInfoService.setShardSizeFunctionAndRefresh(
            shardRouting -> shardRouting.getIndexName().equals("heavy") ? 100L * GB : 1L * GB
        );
        return clusterInfoService;
    }

    private void createSkewedHeavyAndLightIndices(List<String> nodeIds) {
        final String excludeIdKey = IndexMetadata.INDEX_ROUTING_EXCLUDE_GROUP_SETTING.getConcreteSettingForNamespace("_id").getKey();
        // Place all 3 heavy shards (300 GB) on node0 and 6 light shards (6 GB) across node1 and node2 (3 shards/node).
        final String[][] specs = new String[][] {
            { "heavy", "3", nodeIds.get(1) + "," + nodeIds.get(2) },
            { "light", "6", nodeIds.get(0) } };
        for (String[] spec : specs) {
            assertAcked(
                prepareCreate(spec[0]).setSettings(
                    Settings.builder()
                        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.parseInt(spec[1]))
                        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                        .put(excludeIdKey, spec[2])
                )
            );
        }
        ensureGreen("heavy", "light");
        assertAcked(
            client().admin().indices().prepareUpdateSettings("heavy", "light").setSettings(Settings.builder().putNull(excludeIdKey))
        );
    }

    private static long computeSpread(Map<String, long[]> stats) {
        long maxBytes = Long.MIN_VALUE;
        long minBytes = Long.MAX_VALUE;
        for (long[] pair : stats.values()) {
            maxBytes = Math.max(maxBytes, pair[0]);
            minBytes = Math.min(minBytes, pair[0]);
        }
        return maxBytes - minBytes;
    }

    private Map<String, long[]> nodeDiskAndHeavyCounts() {
        final ClusterState state = client().admin().cluster().prepareState().get().getState();
        final Map<String, long[]> stats = new HashMap<>();
        for (RoutingNode node : state.getRoutingNodes()) {
            long bytes = 0L;
            long heavyCount = 0L;
            for (ShardRouting shard : node) {
                if (shard.getIndexName().equals("heavy")) {
                    bytes += 100L * GB;
                    heavyCount++;
                } else {
                    bytes += 1L * GB;
                }
            }
            stats.put(node.nodeId(), new long[] { bytes, heavyCount });
        }
        return stats;
    }
}
