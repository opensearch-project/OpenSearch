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

package org.opensearch.action.admin.indices.shrink;

import org.apache.lucene.index.IndexWriter;
import org.opensearch.Version;
import org.opensearch.action.admin.indices.create.CreateIndexAction;
import org.opensearch.action.admin.indices.create.CreateIndexClusterStateUpdateRequest;
import org.opensearch.action.admin.indices.stats.CommonStats;
import org.opensearch.action.admin.indices.stats.IndexStats;
import org.opensearch.action.admin.indices.stats.IndicesStatsAction;
import org.opensearch.action.admin.indices.stats.IndicesStatsRequest;
import org.opensearch.action.admin.indices.stats.IndicesStatsRequestBuilder;
import org.opensearch.action.admin.indices.stats.IndicesStatsResponse;
import org.opensearch.action.admin.indices.stats.ShardStats;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.ActiveShardCount;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.ClusterInfo;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.DiskUsage;
import org.opensearch.cluster.EmptyClusterInfoService;
import org.opensearch.cluster.OpenSearchAllocationTestCase;
import org.opensearch.cluster.ack.CreateIndexClusterStateUpdateResponse;
import org.opensearch.cluster.block.ClusterBlocks;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.metadata.MetadataCreateIndexService;
import org.opensearch.cluster.metadata.ResolvedIndices;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodeRole;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.cluster.routing.allocation.AllocationService;
import org.opensearch.cluster.routing.allocation.DiskThresholdSettings;
import org.opensearch.cluster.routing.allocation.allocator.BalancedShardsAllocator;
import org.opensearch.cluster.routing.allocation.decider.AllocationDeciders;
import org.opensearch.cluster.routing.allocation.decider.MaxRetryAllocationDecider;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.shard.DocsStats;
import org.opensearch.index.shard.ShardPath;
import org.opensearch.index.store.StoreStats;
import org.opensearch.node.remotestore.RemoteStoreNodeService;
import org.opensearch.snapshots.EmptySnapshotsInfoService;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.gateway.TestGatewayAllocator;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;
import org.opensearch.transport.client.AdminClient;
import org.opensearch.transport.client.Client;
import org.opensearch.transport.client.IndicesAdminClient;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static java.util.Collections.emptyMap;
import static org.opensearch.cluster.metadata.IndexMetadata.SETTING_REMOTE_STORE_ENABLED;
import static org.opensearch.cluster.routing.ShardRoutingState.INITIALIZING;
import static org.opensearch.cluster.routing.ShardRoutingState.RELOCATING;
import static org.opensearch.cluster.routing.ShardRoutingState.STARTED;
import static org.opensearch.cluster.routing.ShardRoutingState.UNASSIGNED;
import static org.opensearch.common.util.FeatureFlags.REMOTE_STORE_MIGRATION_EXPERIMENTAL;
import static org.opensearch.node.remotestore.RemoteStoreNodeService.CompatibilityMode;
import static org.opensearch.node.remotestore.RemoteStoreNodeService.MIGRATION_DIRECTION_SETTING;
import static org.opensearch.node.remotestore.RemoteStoreNodeService.REMOTE_STORE_COMPATIBILITY_MODE_SETTING;
import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class TransportResizeActionTests extends OpenSearchTestCase {

    private ClusterState createClusterState(String name, int numShards, int numReplicas, Settings settings) {
        return createClusterState(name, numShards, numReplicas, numShards, settings);
    }

    private ClusterState createClusterState(String name, int numShards, int numReplicas, int numRoutingShards, Settings settings) {
        Metadata.Builder metaBuilder = Metadata.builder();
        IndexMetadata indexMetadata = IndexMetadata.builder(name)
            .settings(settings(Version.CURRENT).put(settings))
            .numberOfShards(numShards)
            .numberOfReplicas(numReplicas)
            .setRoutingNumShards(numRoutingShards)
            .build();
        metaBuilder.put(indexMetadata, false);
        Metadata metadata = metaBuilder.build();
        RoutingTable.Builder routingTableBuilder = RoutingTable.builder();
        routingTableBuilder.addAsNew(metadata.index(name));

        RoutingTable routingTable = routingTableBuilder.build();
        ClusterState clusterState = ClusterState.builder(ClusterName.CLUSTER_NAME_SETTING.getDefault(Settings.EMPTY))
            .metadata(metadata)
            .routingTable(routingTable)
            .blocks(ClusterBlocks.builder().addBlocks(indexMetadata))
            .build();
        return clusterState;
    }

    private ClusterSettings createClusterSettings(
        CompatibilityMode compatibilityMode,
        RemoteStoreNodeService.Direction migrationDirection
    ) {
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        clusterSettings.applySettings(
            (Settings.builder()
                .put(REMOTE_STORE_COMPATIBILITY_MODE_SETTING.getKey(), compatibilityMode)
                .put(MIGRATION_DIRECTION_SETTING.getKey(), migrationDirection)).build()
        );
        return clusterSettings;
    }

    public void testSplitFailsWhenParentPrimaryNodeCannotAccommodateAdditionalBytes() {
        Settings diskSettings = Settings.builder()
            .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_DISK_THRESHOLD_ENABLED_SETTING.getKey(), true)
            .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_LOW_DISK_WATERMARK_SETTING.getKey(), "85%")
            .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_HIGH_DISK_WATERMARK_SETTING.getKey(), "90%")
            .build();
        final Map<String, DiskUsage> usages = new HashMap<>();
        usages.put("node1", new DiskUsage("node1", "node1", "/dev/null", 100, 15));
        ClusterInfo clusterInfo = new ClusterInfo(usages, usages, Map.of(), Map.of(), Map.of(), Map.of(), Map.of());

        TransportResizeAction action = newTransportResizeAction(diskSettings, clusterInfo);
        ClusterState state = ClusterState.builder(
            createClusterState("source", 1, 0, Settings.builder().put("index.blocks.write", true).build())
        ).nodes(DiscoveryNodes.builder().add(newNode("node1")).add(newNode("node2"))).build();
        ResizeRequest resizeRequest = new ResizeRequest("target", "source");
        resizeRequest.setResizeType(ResizeType.SPLIT);
        resizeRequest.getTargetIndexRequest().settings(Settings.builder().put("index.number_of_shards", 2).build());

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> action.validateSplitDiskSpace(resizeRequest, state, "source", createIndexStats("source", 6, "node1"))
        );
        assertThat(exception.getMessage(), containsString("does not have enough free disk space"));
        assertThat(exception.getMessage(), containsString("high watermark"));
    }

    public void testSplitAllowsSingleDataNodeByDefault() {
        Settings diskSettings = Settings.builder()
            .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_DISK_THRESHOLD_ENABLED_SETTING.getKey(), true)
            .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_LOW_DISK_WATERMARK_SETTING.getKey(), "85%")
            .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_HIGH_DISK_WATERMARK_SETTING.getKey(), "90%")
            .build();
        final Map<String, DiskUsage> usages = new HashMap<>();
        usages.put("node1", new DiskUsage("node1", "node1", "/dev/null", 100, 1));
        ClusterInfo clusterInfo = new ClusterInfo(usages, usages, Map.of(), Map.of(), Map.of(), Map.of(), Map.of());

        TransportResizeAction action = newTransportResizeAction(diskSettings, clusterInfo);
        ClusterState state = ClusterState.builder(
            createClusterState("source", 1, 0, Settings.builder().put("index.blocks.write", true).build())
        ).nodes(DiscoveryNodes.builder().add(newNode("node1"))).build();
        ResizeRequest resizeRequest = new ResizeRequest("target", "source");
        resizeRequest.setResizeType(ResizeType.SPLIT);
        resizeRequest.getTargetIndexRequest().settings(Settings.builder().put("index.number_of_shards", 2).build());

        action.validateSplitDiskSpace(resizeRequest, state, "source", createIndexStats("source", 6, "node1"));
    }

    public void testSplitAllowsUnknownDiskInfo() {
        TransportResizeAction action = newTransportResizeAction(Settings.EMPTY, ClusterInfo.EMPTY);
        ClusterState state = ClusterState.builder(
            createClusterState("source", 1, 0, Settings.builder().put("index.blocks.write", true).build())
        ).nodes(DiscoveryNodes.builder().add(newNode("node1")).add(newNode("node2"))).build();
        ResizeRequest resizeRequest = new ResizeRequest("target", "source");
        resizeRequest.setResizeType(ResizeType.SPLIT);
        resizeRequest.getTargetIndexRequest().settings(Settings.builder().put("index.number_of_shards", 2).build());

        action.validateSplitDiskSpace(resizeRequest, state, "source", createIndexStats("source", 6, "node1"));
    }

    public void testSplitRejectsLowWatermark() {
        assertSplitRejected(Settings.EMPTY, diskInfo(12), splitState(1), createIndexStats("source", 1, "node1"), "low watermark");
    }

    public void testSplitAllowsExactPercentageWatermarks() {
        TransportResizeAction action = newTransportResizeAction(Settings.EMPTY, diskInfo(15));
        ResizeRequest request = splitRequest();
        action.validateSplitDiskSpace(request, splitState(1), "source", createIndexStats("source", 5, "node1"));
        // The estimate is one copy of each source primary, independent of the split factor.
        request.getTargetIndexRequest().settings(Settings.builder().put("index.number_of_shards", 4));
        action.validateSplitDiskSpace(request, splitState(1), "source", createIndexStats("source", 5, "node1"));
    }

    public void testSplitChecksByteWatermarks() {
        Settings settings = Settings.builder()
            .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_LOW_DISK_WATERMARK_SETTING.getKey(), "15b")
            .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_HIGH_DISK_WATERMARK_SETTING.getKey(), "10b")
            .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_DISK_FLOOD_STAGE_WATERMARK_SETTING.getKey(), "5b")
            .build();
        assertSplitRejected(settings, diskInfo(14), splitState(1), createIndexStats("source", 1, "node1"), "low watermark");
        assertSplitRejected(settings, diskInfo(15), splitState(1), createIndexStats("source", 6, "node1"), "high watermark");
        newTransportResizeAction(settings, diskInfo(15)).validateSplitDiskSpace(
            splitRequest(),
            splitState(1),
            "source",
            createIndexStats("source", 5, "node1")
        );
    }

    public void testSplitIncludesReservedSpace() {
        ClusterInfo info = diskInfo(20, new ClusterInfo.ReservedSpace.Builder().add(new ShardId("other", "uuid", 0), 5).build());
        assertSplitRejected(Settings.EMPTY, info, splitState(1), createIndexStats("source", 6, "node1"), "high watermark");
    }

    public void testSplitIncludesUnreservedIncomingRelocations() {
        ShardRouting incoming = TestShardRouting.newShardRouting("incoming", 0, "node2", "node1", true, RELOCATING);
        ClusterState state = withShard(splitState(1), incoming);
        // The incoming shard has no data-path or reservation stats yet.
        ClusterInfo info = relocationInfo(20, ClusterInfo.ReservedSpace.EMPTY, incoming.getTargetRelocatingShard(), 5, null);
        assertSplitRejected(Settings.EMPTY, info, state, createIndexStats("source", 6, "node1"), "high watermark");
    }

    public void testSplitDoesNotCountReservedRelocationsTwice() {
        ShardRouting incoming = TestShardRouting.newShardRouting("incoming", 0, "node2", "node1", true, RELOCATING);
        ClusterInfo.ReservedSpace reserved = new ClusterInfo.ReservedSpace.Builder().add(incoming.shardId(), 5).build();
        ClusterInfo info = relocationInfo(20, reserved, incoming.getTargetRelocatingShard(), 5, "/dev/null");
        newTransportResizeAction(Settings.EMPTY, info).validateSplitDiskSpace(
            splitRequest(),
            withShard(splitState(1), incoming),
            "source",
            createIndexStats("source", 5, "node1")
        );
    }

    public void testSplitIgnoresIncomingRelocationsOnOtherPaths() {
        ShardRouting incoming = TestShardRouting.newShardRouting("incoming", 0, "node2", "node1", true, RELOCATING);
        ClusterInfo info = relocationInfo(15, ClusterInfo.ReservedSpace.EMPTY, incoming.getTargetRelocatingShard(), 50, "/other/path");
        newTransportResizeAction(Settings.EMPTY, info).validateSplitDiskSpace(
            splitRequest(),
            withShard(splitState(1), incoming),
            "source",
            createIndexStats("source", 5, "node1")
        );
    }

    public void testSplitDoesNotCreditOutgoingRelocations() {
        ShardRouting outgoing = TestShardRouting.newShardRouting("outgoing", 0, "node1", "node2", true, RELOCATING);
        ClusterInfo info = relocationInfo(15, ClusterInfo.ReservedSpace.EMPTY, outgoing, 50, "/dev/null");
        assertSplitRejected(
            Settings.EMPTY,
            info,
            withShard(splitState(1), outgoing),
            createIndexStats("source", 6, "node1"),
            "high watermark"
        );
    }

    public void testSplitIgnoresNonRelocatingInitializingShards() {
        ShardRouting initializing = TestShardRouting.newShardRouting("initializing", 0, "node1", true, INITIALIZING);
        ClusterInfo info = relocationInfo(15, ClusterInfo.ReservedSpace.EMPTY, initializing, 50, "/dev/null");
        newTransportResizeAction(Settings.EMPTY, info).validateSplitDiskSpace(
            splitRequest(),
            withShard(splitState(1), initializing),
            "source",
            createIndexStats("source", 5, "node1")
        );
    }

    public void testSplitHonorsDisabledRelocationAccounting() {
        Settings settings = Settings.builder()
            .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_INCLUDE_RELOCATIONS_SETTING.getKey(), false)
            .build();
        ShardRouting incoming = TestShardRouting.newShardRouting("incoming", 0, "node2", "node1", true, RELOCATING);
        ClusterInfo info = relocationInfo(
            15,
            new ClusterInfo.ReservedSpace.Builder().add(new ShardId("other", "uuid", 0), 50).build(),
            incoming.getTargetRelocatingShard(),
            50,
            null
        );
        newTransportResizeAction(settings, info).validateSplitDiskSpace(
            splitRequest(),
            withShard(splitState(1), incoming),
            "source",
            createIndexStats("source", 5, "node1")
        );
        assertWarnings(
            "[cluster.routing.allocation.disk.include_relocations] setting was deprecated in OpenSearch and "
                + "will be removed in a future release! See the breaking changes documentation for the next major version."
        );
    }

    public void testSplitUsesAverageWhenNodeUsageIsMissing() {
        Map<String, DiskUsage> usages = Map.of("node2", new DiskUsage("node2", "node2", "/dev/null", 100, 15));
        ClusterInfo info = new ClusterInfo(usages, usages, Map.of(), Map.of(), Map.of(), Map.of(), Map.of());
        assertSplitRejected(Settings.EMPTY, info, splitState(1), createIndexStats("source", 6, "node1"), "node [node1]");
    }

    public void testSplitAggregatesPrimariesOnSameNode() {
        IndexStats stats = indexStats(
            shardStats(new ShardId("source", "uuid", 0), "node1", true, 6),
            shardStats(new ShardId("source", "uuid", 1), "node1", true, 6)
        );
        assertSplitRejected(Settings.EMPTY, diskInfo(20), splitState(2), stats, "high watermark");
    }

    public void testSplitChecksEachPrimaryNodeSeparately() {
        Map<String, DiskUsage> usages = Map.of(
            "node1",
            new DiskUsage("node1", "node1", "/dev/null", 100, 50),
            "node2",
            new DiskUsage("node2", "node2", "/dev/null", 100, 15)
        );
        IndexStats stats = indexStats(
            shardStats(new ShardId("source", "uuid", 0), "node1", true, 6),
            shardStats(new ShardId("source", "uuid", 1), "node2", true, 6)
        );
        assertSplitRejected(
            Settings.EMPTY,
            new ClusterInfo(usages, usages, Map.of(), Map.of(), Map.of(), Map.of(), Map.of()),
            splitState(2),
            stats,
            "node [node2]"
        );
    }

    public void testSplitIgnoresReplicas() {
        IndexStats stats = indexStats(
            shardStats(new ShardId("source", "uuid", 0), "node1", true, 5),
            shardStats(new ShardId("source", "uuid", 0), "node2", false, 50)
        );
        newTransportResizeAction(Settings.EMPTY, diskInfo(15)).validateSplitDiskSpace(splitRequest(), splitState(1), "source", stats);
    }

    public void testSplitSkipsUnavailableStats() {
        ClusterState state = splitState(1);
        TransportResizeAction action = newTransportResizeAction(Settings.EMPTY, diskInfo(1));
        action.validateSplitDiskSpace(splitRequest(), state, "source", null);
        action.validateSplitDiskSpace(splitRequest(), state, "source", createIndexStats("source", 6, "departed-node"));
        action.validateSplitDiskSpace(
            splitRequest(),
            state,
            "source",
            indexStats(shardStats(new ShardId("source", "uuid", 0), null, true, 6))
        );
        action.validateSplitDiskSpace(
            splitRequest(),
            state,
            "source",
            indexStats(shardStats(new ShardId("source", "uuid", 0), "node1", true, -1))
        );
        newTransportResizeAction(Settings.EMPTY, null).validateSplitDiskSpace(
            splitRequest(),
            state,
            "source",
            createIndexStats("source", 6, "node1")
        );
    }

    public void testSplitHonorsSingleNodeOptIn() {
        Settings settings = Settings.builder().put(DiskThresholdSettings.ENABLE_FOR_SINGLE_DATA_NODE.getKey(), true).build();
        ClusterState state = ClusterState.builder(splitState(1)).nodes(DiscoveryNodes.builder().add(newNode("node1"))).build();
        assertSplitRejected(settings, diskInfo(15), state, createIndexStats("source", 6, "node1"), "high watermark");
    }

    public void testSplitHonorsDynamicDiskSettings() {
        ClusterSettings settings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        TransportResizeAction action = newTransportResizeAction(
            Settings.EMPTY,
            diskInfo(15),
            settings,
            mock(MetadataCreateIndexService.class),
            mock(Client.class)
        );
        settings.applySettings(
            Settings.builder().put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_DISK_THRESHOLD_ENABLED_SETTING.getKey(), false).build()
        );
        action.validateSplitDiskSpace(splitRequest(), splitState(1), "source", createIndexStats("source", 6, "node1"));
        settings.applySettings(Settings.EMPTY);
        expectThrows(
            IllegalArgumentException.class,
            () -> action.validateSplitDiskSpace(splitRequest(), splitState(1), "source", createIndexStats("source", 6, "node1"))
        );
        settings.applySettings(
            Settings.builder().put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_HIGH_DISK_WATERMARK_SETTING.getKey(), "92%").build()
        );
        action.validateSplitDiskSpace(splitRequest(), splitState(1), "source", createIndexStats("source", 6, "node1"));
    }

    public void testSplitRejectsHugeSizesWithoutWrapping() {
        assertSplitRejected(
            Settings.EMPTY,
            diskInfo(15),
            splitState(1),
            createIndexStats("source", Long.MAX_VALUE, "node1"),
            "high watermark"
        );
        ShardRouting incoming = TestShardRouting.newShardRouting("incoming", 0, "node2", "node1", true, RELOCATING);
        ClusterInfo info = relocationInfo(
            15,
            new ClusterInfo.ReservedSpace.Builder().add(new ShardId("other", "uuid", 0), Long.MAX_VALUE).build(),
            incoming.getTargetRelocatingShard(),
            Long.MAX_VALUE,
            null
        );
        assertSplitRejected(
            Settings.EMPTY,
            info,
            withShard(splitState(1), incoming),
            createIndexStats("source", 6, "node1"),
            "low watermark"
        );
    }

    public void testSplitRejectsBeforeCreatingTarget() {
        assertResizeDiskValidation(ResizeType.SPLIT, 15, true);
    }

    public void testSplitCreatesTargetWithSufficientSpace() {
        assertResizeDiskValidation(ResizeType.SPLIT, 16, false);
    }

    public void testShrinkSkipsSplitDiskValidation() {
        assertResizeDiskValidation(ResizeType.SHRINK, 1, false);
    }

    public void testCloneSkipsSplitDiskValidation() {
        assertResizeDiskValidation(ResizeType.CLONE, 1, false);
    }

    public void testErrorCondition() {
        ClusterState state = createClusterState(
            "source",
            randomIntBetween(2, 42),
            randomIntBetween(0, 10),
            Settings.builder().put("index.blocks.write", true).build()
        );
        ClusterSettings clusterSettings = createClusterSettings(CompatibilityMode.STRICT, RemoteStoreNodeService.Direction.NONE);
        assertTrue(
            expectThrows(
                IllegalStateException.class,
                () -> TransportResizeAction.prepareCreateIndexRequest(
                    new ResizeRequest("target", "source"),
                    state,
                    (i) -> new DocsStats.Builder().count(Integer.MAX_VALUE)
                        .deleted(between(1, 1000))
                        .totalSizeInBytes(between(1, 100))
                        .build(),
                    new StoreStats.Builder().sizeInBytes(between(1, 10000)).reservedSize(between(1, 10000)).build(),
                    clusterSettings,
                    "source",
                    "target"
                )
            ).getMessage().startsWith("Can't merge index with more than [2147483519] docs - too many documents in shards ")
        );

        assertTrue(expectThrows(IllegalStateException.class, () -> {
            ResizeRequest req = new ResizeRequest("target", "source");
            req.getTargetIndexRequest().settings(Settings.builder().put("index.number_of_shards", 4));
            ClusterState clusterState = createClusterState("source", 8, 1, Settings.builder().put("index.blocks.write", true).build());
            TransportResizeAction.prepareCreateIndexRequest(
                req,
                clusterState,
                (i) -> i == 2 || i == 3
                    ? new DocsStats.Builder().count(Integer.MAX_VALUE / 2)
                        .deleted(between(1, 1000))
                        .totalSizeInBytes(between(1, 10000))
                        .build()
                    : null,
                new StoreStats.Builder().sizeInBytes(between(1, 10000)).reservedSize(between(1, 10000)).build(),
                clusterSettings,
                "source",
                "target"
            );
        }).getMessage().startsWith("Can't merge index with more than [2147483519] docs - too many documents in shards "));

        IllegalArgumentException softDeletesError = expectThrows(IllegalArgumentException.class, () -> {
            ResizeRequest req = new ResizeRequest("target", "source");
            req.getTargetIndexRequest().settings(Settings.builder().put("index.soft_deletes.enabled", false));
            ClusterState clusterState = createClusterState(
                "source",
                8,
                1,
                Settings.builder().put("index.blocks.write", true).put("index.soft_deletes.enabled", true).build()
            );
            TransportResizeAction.prepareCreateIndexRequest(
                req,
                clusterState,
                (i) -> new DocsStats.Builder().count(between(10, 1000)).deleted(between(1, 10)).totalSizeInBytes(between(1, 10000)).build(),
                new StoreStats.Builder().sizeInBytes(between(1, 10000)).reservedSize(between(1, 10000)).build(),
                clusterSettings,
                "source",
                "target"
            );
        });
        assertThat(softDeletesError.getMessage(), equalTo("Can't disable [index.soft_deletes.enabled] setting on resize"));

        // create one that won't fail
        ClusterState clusterState = ClusterState.builder(
            createClusterState("source", randomIntBetween(2, 10), 0, Settings.builder().put("index.blocks.write", true).build())
        ).nodes(DiscoveryNodes.builder().add(newNode("node1"))).build();
        AllocationService service = new AllocationService(
            new AllocationDeciders(Collections.singleton(new MaxRetryAllocationDecider())),
            new TestGatewayAllocator(),
            new BalancedShardsAllocator(Settings.EMPTY),
            EmptyClusterInfoService.INSTANCE,
            EmptySnapshotsInfoService.INSTANCE
        );

        RoutingTable routingTable = service.reroute(clusterState, "reroute").routingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable).build();
        // now we start the shard
        routingTable = OpenSearchAllocationTestCase.startInitializingShardsAndReroute(service, clusterState, "source").routingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable).build();

        TransportResizeAction.prepareCreateIndexRequest(
            new ResizeRequest("target", "source"),
            clusterState,
            (i) -> new DocsStats.Builder().count(between(1, 1000)).deleted(between(1, 1000)).totalSizeInBytes(between(0, 10000)).build(),
            new StoreStats.Builder().sizeInBytes(between(1, 10000)).reservedSize(between(1, 10000)).build(),
            clusterSettings,
            "source",
            "target"
        );
    }

    public void testPassNumRoutingShards() {
        ClusterState clusterState = ClusterState.builder(
            createClusterState("source", 1, 0, Settings.builder().put("index.blocks.write", true).build())
        ).nodes(DiscoveryNodes.builder().add(newNode("node1"))).build();
        AllocationService service = new AllocationService(
            new AllocationDeciders(Collections.singleton(new MaxRetryAllocationDecider())),
            new TestGatewayAllocator(),
            new BalancedShardsAllocator(Settings.EMPTY),
            EmptyClusterInfoService.INSTANCE,
            EmptySnapshotsInfoService.INSTANCE
        );
        ClusterSettings clusterSettings = createClusterSettings(CompatibilityMode.STRICT, RemoteStoreNodeService.Direction.NONE);
        RoutingTable routingTable = service.reroute(clusterState, "reroute").routingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable).build();
        // now we start the shard
        routingTable = OpenSearchAllocationTestCase.startInitializingShardsAndReroute(service, clusterState, "source").routingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable).build();

        ResizeRequest resizeRequest = new ResizeRequest("target", "source");
        resizeRequest.setResizeType(ResizeType.SPLIT);
        resizeRequest.getTargetIndexRequest().settings(Settings.builder().put("index.number_of_shards", 2).build());
        TransportResizeAction.prepareCreateIndexRequest(
            resizeRequest,
            clusterState,
            null,
            new StoreStats.Builder().sizeInBytes(between(1, 10000)).reservedSize(between(1, 10000)).build(),
            clusterSettings,
            "source",
            "target"
        );

        resizeRequest.getTargetIndexRequest()
            .settings(
                Settings.builder().put("index.number_of_routing_shards", randomIntBetween(2, 10)).put("index.number_of_shards", 2).build()
            );
        TransportResizeAction.prepareCreateIndexRequest(
            resizeRequest,
            clusterState,
            null,
            new StoreStats.Builder().sizeInBytes(between(1, 10000)).reservedSize(between(1, 10000)).build(),
            clusterSettings,
            "source",
            "target"
        );
    }

    public void testPassNumRoutingShardsAndFail() {
        int numShards = randomIntBetween(2, 100);
        ClusterState clusterState = ClusterState.builder(
            createClusterState("source", numShards, 0, numShards * 4, Settings.builder().put("index.blocks.write", true).build())
        ).nodes(DiscoveryNodes.builder().add(newNode("node1"))).build();
        AllocationService service = new AllocationService(
            new AllocationDeciders(Collections.singleton(new MaxRetryAllocationDecider())),
            new TestGatewayAllocator(),
            new BalancedShardsAllocator(Settings.EMPTY),
            EmptyClusterInfoService.INSTANCE,
            EmptySnapshotsInfoService.INSTANCE
        );

        ClusterSettings clusterSettings = createClusterSettings(CompatibilityMode.STRICT, RemoteStoreNodeService.Direction.NONE);
        RoutingTable routingTable = service.reroute(clusterState, "reroute").routingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable).build();
        // now we start the shard
        routingTable = OpenSearchAllocationTestCase.startInitializingShardsAndReroute(service, clusterState, "source").routingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable).build();

        ResizeRequest resizeRequest = new ResizeRequest("target", "source");
        resizeRequest.setResizeType(ResizeType.SPLIT);
        resizeRequest.getTargetIndexRequest().settings(Settings.builder().put("index.number_of_shards", numShards * 2).build());
        TransportResizeAction.prepareCreateIndexRequest(
            resizeRequest,
            clusterState,
            null,
            new StoreStats.Builder().sizeInBytes(between(1, 10000)).reservedSize(between(1, 10000)).build(),
            clusterSettings,
            "source",
            "target"
        );

        resizeRequest.getTargetIndexRequest()
            .settings(
                Settings.builder().put("index.number_of_shards", numShards * 2).put("index.number_of_routing_shards", numShards * 2).build()
            );
        ClusterState finalState = clusterState;
        IllegalArgumentException iae = expectThrows(
            IllegalArgumentException.class,
            () -> TransportResizeAction.prepareCreateIndexRequest(
                resizeRequest,
                finalState,
                null,
                new StoreStats.Builder().sizeInBytes(between(1, 10000)).reservedSize(between(1, 10000)).build(),
                clusterSettings,
                "source",
                "target"
            )
        );
        assertEquals("cannot provide index.number_of_routing_shards on resize", iae.getMessage());
    }

    public void testShrinkIndexSettings() {
        String indexName = randomAlphaOfLength(10);
        // create one that won't fail
        ClusterState clusterState = ClusterState.builder(
            createClusterState(indexName, randomIntBetween(2, 10), 0, Settings.builder().put("index.blocks.write", true).build())
        ).nodes(DiscoveryNodes.builder().add(newNode("node1"))).build();
        AllocationService service = new AllocationService(
            new AllocationDeciders(Collections.singleton(new MaxRetryAllocationDecider())),
            new TestGatewayAllocator(),
            new BalancedShardsAllocator(Settings.EMPTY),
            EmptyClusterInfoService.INSTANCE,
            EmptySnapshotsInfoService.INSTANCE
        );

        ClusterSettings clusterSettings = createClusterSettings(CompatibilityMode.STRICT, RemoteStoreNodeService.Direction.NONE);
        RoutingTable routingTable = service.reroute(clusterState, "reroute").routingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable).build();
        // now we start the shard
        routingTable = OpenSearchAllocationTestCase.startInitializingShardsAndReroute(service, clusterState, indexName).routingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable).build();
        int numSourceShards = clusterState.metadata().index(indexName).getNumberOfShards();
        DocsStats stats = new DocsStats.Builder().count(between(0, (IndexWriter.MAX_DOCS) / numSourceShards))
            .deleted(between(1, 1000))
            .totalSizeInBytes(between(1, 10000))
            .build();
        ResizeRequest target = new ResizeRequest("target", indexName);
        final ActiveShardCount activeShardCount = randomBoolean() ? ActiveShardCount.ALL : ActiveShardCount.ONE;
        target.setWaitForActiveShards(activeShardCount);
        CreateIndexClusterStateUpdateRequest request = TransportResizeAction.prepareCreateIndexRequest(
            target,
            clusterState,
            (i) -> stats,
            new StoreStats.Builder().sizeInBytes(between(1, 10000)).reservedSize(between(1, 10000)).build(),
            clusterSettings,
            indexName,
            "target"
        );
        assertNotNull(request.recoverFrom());
        assertEquals(indexName, request.recoverFrom().getName());
        assertEquals("1", request.settings().get("index.number_of_shards"));
        assertEquals("shrink_index", request.cause());
        assertEquals(request.waitForActiveShards(), activeShardCount);
    }

    public void testShrinkWithMaxShardSize() {
        String indexName = randomAlphaOfLength(10);
        // create one that won't fail
        ClusterState clusterState = ClusterState.builder(
            createClusterState(indexName, 10, 0, Settings.builder().put("index.blocks.write", true).build())
        ).nodes(DiscoveryNodes.builder().add(newNode("node1"))).build();

        AllocationService service = new AllocationService(
            new AllocationDeciders(Collections.singleton(new MaxRetryAllocationDecider())),
            new TestGatewayAllocator(),
            new BalancedShardsAllocator(Settings.EMPTY),
            EmptyClusterInfoService.INSTANCE,
            EmptySnapshotsInfoService.INSTANCE
        );

        ClusterSettings clusterSettings = createClusterSettings(CompatibilityMode.STRICT, RemoteStoreNodeService.Direction.NONE);
        RoutingTable routingTable = service.reroute(clusterState, "reroute").routingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable).build();
        // now we start the shard
        routingTable = OpenSearchAllocationTestCase.startInitializingShardsAndReroute(service, clusterState, indexName).routingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable).build();
        int numSourceShards = clusterState.metadata().index(indexName).getNumberOfShards();
        DocsStats stats = new DocsStats.Builder().count(between(0, (IndexWriter.MAX_DOCS) / numSourceShards))
            .deleted(between(1, 1000))
            .totalSizeInBytes(between(1, 10000))
            .build();

        // target index's shards number must be the lowest factor of the source index's shards number
        int expectedShardsNum = 5;
        ResizeRequest resizeRequest = new ResizeRequest("target", indexName);
        resizeRequest.setMaxShardSize(new ByteSizeValue(25));
        // clear index settings
        resizeRequest.getTargetIndexRequest().settings(Settings.builder().build());
        resizeRequest.setWaitForActiveShards(expectedShardsNum);
        CreateIndexClusterStateUpdateRequest request = TransportResizeAction.prepareCreateIndexRequest(
            resizeRequest,
            clusterState,
            (i) -> stats,
            new StoreStats.Builder().sizeInBytes(100).reservedSize(between(1, 10000)).build(),
            clusterSettings,
            indexName,
            "target"
        );
        assertNotNull(request.recoverFrom());
        assertEquals(indexName, request.recoverFrom().getName());
        assertEquals(String.valueOf(expectedShardsNum), request.settings().get("index.number_of_shards"));
        assertEquals("shrink_index", request.cause());
        assertEquals(request.waitForActiveShards(), ActiveShardCount.from(expectedShardsNum));

        // if max_shard_size is greater than whole of the source primary shards' storage,
        // then the target index will only have one primary shard.
        expectedShardsNum = 1;
        resizeRequest.setMaxShardSize(new ByteSizeValue(1000));
        // clear index settings
        resizeRequest.getTargetIndexRequest().settings(Settings.builder().build());
        resizeRequest.setWaitForActiveShards(expectedShardsNum);
        request = TransportResizeAction.prepareCreateIndexRequest(
            resizeRequest,
            clusterState,
            (i) -> stats,
            new StoreStats.Builder().sizeInBytes(100).reservedSize(between(1, 10000)).build(),
            clusterSettings,
            indexName,
            "target"
        );
        assertNotNull(request.recoverFrom());
        assertEquals(indexName, request.recoverFrom().getName());
        assertEquals(String.valueOf(expectedShardsNum), request.settings().get("index.number_of_shards"));
        assertEquals("shrink_index", request.cause());
        assertEquals(request.waitForActiveShards(), ActiveShardCount.from(expectedShardsNum));

        // if max_shard_size is less than the primary shard's storage of the source index,
        // then the target index's shards number will be equal to the source index's.
        expectedShardsNum = numSourceShards;
        resizeRequest.setMaxShardSize(new ByteSizeValue(1));
        // clear index settings
        resizeRequest.getTargetIndexRequest().settings(Settings.builder().build());
        resizeRequest.setWaitForActiveShards(expectedShardsNum);
        request = TransportResizeAction.prepareCreateIndexRequest(
            resizeRequest,
            clusterState,
            (i) -> stats,
            new StoreStats.Builder().sizeInBytes(100).reservedSize(between(1, 10000)).build(),
            clusterSettings,
            indexName,
            "target"
        );
        assertNotNull(request.recoverFrom());
        assertEquals(indexName, request.recoverFrom().getName());
        assertEquals(String.valueOf(expectedShardsNum), request.settings().get("index.number_of_shards"));
        assertEquals("shrink_index", request.cause());
        assertEquals(request.waitForActiveShards(), ActiveShardCount.from(expectedShardsNum));
    }

    public void testCalculateTargetIndexShardsNum() {
        String indexName = randomAlphaOfLength(10);
        ClusterState clusterState = ClusterState.builder(
            createClusterState(indexName, randomIntBetween(2, 10), 0, Settings.builder().put("index.blocks.write", true).build())
        ).nodes(DiscoveryNodes.builder().add(newNode("node1"))).build();
        IndexMetadata indexMetadata = clusterState.metadata().index(indexName);

        assertEquals(
            TransportResizeAction.calculateTargetIndexShardsNum(
                null,
                new StoreStats.Builder().sizeInBytes(100).reservedSize(between(1, 10000)).build(),
                indexMetadata
            ),
            1
        );
        assertEquals(
            TransportResizeAction.calculateTargetIndexShardsNum(
                new ByteSizeValue(0),
                new StoreStats.Builder().sizeInBytes(100).reservedSize(between(1, 10000)).build(),
                indexMetadata
            ),
            1
        );
        assertEquals(TransportResizeAction.calculateTargetIndexShardsNum(new ByteSizeValue(1), null, indexMetadata), 1);
        assertEquals(
            TransportResizeAction.calculateTargetIndexShardsNum(
                new ByteSizeValue(1),
                new StoreStats.Builder().sizeInBytes(0).reservedSize(0).build(),
                indexMetadata
            ),
            1
        );
        assertEquals(
            TransportResizeAction.calculateTargetIndexShardsNum(
                new ByteSizeValue(1000),
                new StoreStats.Builder().sizeInBytes(100).reservedSize(between(1, 10000)).build(),
                indexMetadata
            ),
            1
        );
        assertEquals(
            TransportResizeAction.calculateTargetIndexShardsNum(
                new ByteSizeValue(1),
                new StoreStats.Builder().sizeInBytes(100).reservedSize(between(1, 10000)).build(),
                indexMetadata
            ),
            indexMetadata.getNumberOfShards()
        );

        clusterState = ClusterState.builder(
            createClusterState(indexName, 10, 0, Settings.builder().put("index.blocks.write", true).build())
        ).nodes(DiscoveryNodes.builder().add(newNode("node1"))).build();
        indexMetadata = clusterState.metadata().index(indexName);
        assertEquals(
            TransportResizeAction.calculateTargetIndexShardsNum(
                new ByteSizeValue(10),
                new StoreStats.Builder().sizeInBytes(100).reservedSize(between(1, 10000)).build(),
                indexMetadata
            ),
            10
        );
        assertEquals(
            TransportResizeAction.calculateTargetIndexShardsNum(
                new ByteSizeValue(12),
                new StoreStats.Builder().sizeInBytes(100).reservedSize(between(1, 10000)).build(),
                indexMetadata
            ),
            indexMetadata.getNumberOfShards()
        );
        assertEquals(
            TransportResizeAction.calculateTargetIndexShardsNum(
                new ByteSizeValue(20),
                new StoreStats.Builder().sizeInBytes(100).reservedSize(between(1, 10000)).build(),
                indexMetadata
            ),
            5
        );
        assertEquals(
            TransportResizeAction.calculateTargetIndexShardsNum(
                new ByteSizeValue(50),
                new StoreStats.Builder().sizeInBytes(100).reservedSize(between(1, 10000)).build(),
                indexMetadata
            ),
            2
        );
    }

    public void testIndexBlocks() {
        String indexName = randomAlphaOfLength(10);
        // create one that won't fail
        ClusterState clusterState = ClusterState.builder(
            createClusterState(indexName, 10, 0, 40, Settings.builder().put("index.blocks.read_only", true).build())
        ).nodes(DiscoveryNodes.builder().add(newNode("node1"))).build();

        ClusterSettings clusterSettings = createClusterSettings(CompatibilityMode.STRICT, RemoteStoreNodeService.Direction.NONE);
        // Target index will be blocked by [index.blocks.read_only=true] copied from the source index
        ResizeRequest resizeRequest = new ResizeRequest("target", indexName);
        ResizeType resizeType;
        switch (randomIntBetween(0, 2)) {
            case 0:
                resizeType = ResizeType.SHRINK;
                break;
            case 1:
                resizeType = ResizeType.SPLIT;
                break;
            default:
                resizeType = ResizeType.CLONE;
        }
        resizeRequest.setResizeType(resizeType);
        resizeRequest.getTargetIndexRequest().settings(Settings.builder().put("index.number_of_shards", randomIntBetween(1, 100)).build());
        ClusterState finalState = clusterState;
        IllegalArgumentException iae = expectThrows(
            IllegalArgumentException.class,
            () -> TransportResizeAction.prepareCreateIndexRequest(
                resizeRequest,
                finalState,
                null,
                new StoreStats.Builder().sizeInBytes(between(1, 10000)).reservedSize(between(1, 10000)).build(),
                clusterSettings,
                indexName,
                "target"
            )
        );
        assertEquals(
            "target index [target] will be blocked by [index.blocks.read_only=true] which is copied from the source index ["
                + indexName
                + "], this will disable metadata writes and cause the shards to be unassigned",
            iae.getMessage()
        );

        // Overwrites the source index's settings index.blocks.read_only, so resize won't fail
        AllocationService service = new AllocationService(
            new AllocationDeciders(Collections.singleton(new MaxRetryAllocationDecider())),
            new TestGatewayAllocator(),
            new BalancedShardsAllocator(Settings.EMPTY),
            EmptyClusterInfoService.INSTANCE,
            EmptySnapshotsInfoService.INSTANCE
        );
        RoutingTable routingTable = service.reroute(clusterState, "reroute").routingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable).build();
        // now we start the shard
        routingTable = OpenSearchAllocationTestCase.startInitializingShardsAndReroute(service, clusterState, indexName).routingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable).build();
        int numSourceShards = clusterState.metadata().index(indexName).getNumberOfShards();
        DocsStats stats = new DocsStats.Builder().count(between(0, (IndexWriter.MAX_DOCS) / numSourceShards))
            .deleted(between(1, 1000))
            .totalSizeInBytes(between(1, 10000))
            .build();

        int expectedShardsNum;
        String cause;
        switch (resizeType) {
            case SHRINK:
                expectedShardsNum = 5;
                cause = "shrink_index";
                break;
            case SPLIT:
                expectedShardsNum = 20;
                cause = "split_index";
                break;
            default:
                expectedShardsNum = 10;
                cause = "clone_index";
        }
        resizeRequest.getTargetIndexRequest()
            .settings(Settings.builder().put("index.number_of_shards", expectedShardsNum).put("index.blocks.read_only", false).build());
        final ActiveShardCount activeShardCount = randomBoolean() ? ActiveShardCount.ALL : ActiveShardCount.ONE;
        resizeRequest.setWaitForActiveShards(activeShardCount);
        CreateIndexClusterStateUpdateRequest request = TransportResizeAction.prepareCreateIndexRequest(
            resizeRequest,
            clusterState,
            (i) -> stats,
            new StoreStats.Builder().sizeInBytes(100).reservedSize(between(1, 10000)).build(),
            clusterSettings,
            indexName,
            "target"
        );
        assertNotNull(request.recoverFrom());
        assertEquals(indexName, request.recoverFrom().getName());
        assertEquals(String.valueOf(expectedShardsNum), request.settings().get("index.number_of_shards"));
        assertEquals(cause, request.cause());
        assertEquals(request.waitForActiveShards(), activeShardCount);
    }

    @LockFeatureFlag(REMOTE_STORE_MIGRATION_EXPERIMENTAL)
    public void testResizeFailuresDuringMigration() {
        // We will keep all other settings correct for resize request,
        // So we only need to test for the failures due to cluster setting validation while migration
        boolean isRemoteStoreEnabled = randomBoolean();
        CompatibilityMode compatibilityMode = randomFrom(CompatibilityMode.values());
        RemoteStoreNodeService.Direction migrationDirection = randomFrom(RemoteStoreNodeService.Direction.values());
        // If not mixed mode, then migration direction is NONE.
        if (!compatibilityMode.equals(CompatibilityMode.MIXED)) {
            migrationDirection = RemoteStoreNodeService.Direction.NONE;
        }
        ClusterSettings clusterSettings = createClusterSettings(compatibilityMode, migrationDirection);

        ClusterState clusterState = ClusterState.builder(
            createClusterState(
                "source",
                10,
                0,
                40,
                Settings.builder().put("index.blocks.write", true).put(SETTING_REMOTE_STORE_ENABLED, isRemoteStoreEnabled).build()
            )
        ).nodes(DiscoveryNodes.builder().add(newNode("node1"))).build();
        AllocationService service = new AllocationService(
            new AllocationDeciders(Collections.singleton(new MaxRetryAllocationDecider())),
            new TestGatewayAllocator(),
            new BalancedShardsAllocator(Settings.EMPTY),
            EmptyClusterInfoService.INSTANCE,
            EmptySnapshotsInfoService.INSTANCE
        );

        RoutingTable routingTable = service.reroute(clusterState, "reroute").routingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable).build();
        // now we start the shard
        routingTable = OpenSearchAllocationTestCase.startInitializingShardsAndReroute(service, clusterState, "source").routingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable).build();
        DocsStats stats = new DocsStats.Builder().count(between(0, (IndexWriter.MAX_DOCS) / 10))
            .deleted(between(1, 1000))
            .totalSizeInBytes(between(1, 10000))
            .build();
        ResizeRequest resizeRequest = new ResizeRequest("target", "source");
        ResizeType resizeType;
        int expectedShardsNum;
        String cause;
        switch (randomIntBetween(0, 2)) {
            case 0:
                resizeType = ResizeType.SHRINK;
                expectedShardsNum = 5;
                cause = "shrink_index";
                break;
            case 1:
                resizeType = ResizeType.SPLIT;
                expectedShardsNum = 20;
                cause = "split_index";
                break;
            default:
                resizeType = ResizeType.CLONE;
                expectedShardsNum = 10;
                cause = "clone_index";
        }
        resizeRequest.setResizeType(resizeType);
        resizeRequest.getTargetIndexRequest()
            .settings(Settings.builder().put("index.number_of_shards", expectedShardsNum).put("index.blocks.read_only", false).build());
        final ActiveShardCount activeShardCount = randomBoolean() ? ActiveShardCount.ALL : ActiveShardCount.ONE;
        resizeRequest.setWaitForActiveShards(activeShardCount);

        if (compatibilityMode == CompatibilityMode.MIXED) {
            if ((migrationDirection == RemoteStoreNodeService.Direction.REMOTE_STORE && isRemoteStoreEnabled == false)
                || migrationDirection == RemoteStoreNodeService.Direction.DOCREP && isRemoteStoreEnabled == true) {
                ClusterState finalState = clusterState;
                IllegalStateException ise = expectThrows(
                    IllegalStateException.class,
                    () -> TransportResizeAction.prepareCreateIndexRequest(
                        resizeRequest,
                        finalState,
                        (i) -> stats,
                        new StoreStats.Builder().sizeInBytes(between(1, 10000)).reservedSize(between(1, 10000)).build(),
                        clusterSettings,
                        "source",
                        "target"
                    )
                );
                assertEquals(
                    ise.getMessage(),
                    "Index "
                        + resizeType
                        + " is not allowed as remote migration mode is mixed"
                        + " and index is remote store "
                        + (isRemoteStoreEnabled ? "enabled" : "disabled")
                );
            } else {
                CreateIndexClusterStateUpdateRequest request = TransportResizeAction.prepareCreateIndexRequest(
                    resizeRequest,
                    clusterState,
                    (i) -> stats,
                    new StoreStats.Builder().sizeInBytes(100).reservedSize(between(1, 10000)).build(),
                    clusterSettings,
                    "source",
                    "target"
                );
                assertNotNull(request.recoverFrom());
                assertEquals("source", request.recoverFrom().getName());
                assertEquals(String.valueOf(expectedShardsNum), request.settings().get("index.number_of_shards"));
                assertEquals(cause, request.cause());
                assertEquals(request.waitForActiveShards(), activeShardCount);
            }
        } else {
            CreateIndexClusterStateUpdateRequest request = TransportResizeAction.prepareCreateIndexRequest(
                resizeRequest,
                clusterState,
                (i) -> stats,
                new StoreStats.Builder().sizeInBytes(100).reservedSize(between(1, 10000)).build(),
                clusterSettings,
                "source",
                "target"
            );
            assertNotNull(request.recoverFrom());
            assertEquals("source", request.recoverFrom().getName());
            assertEquals(String.valueOf(expectedShardsNum), request.settings().get("index.number_of_shards"));
            assertEquals(cause, request.cause());
            assertEquals(request.waitForActiveShards(), activeShardCount);
        }
    }

    public void testResolveIndices() {
        TransportResizeAction action = newTransportResizeAction(Settings.EMPTY, ClusterInfo.EMPTY);

        ResolvedIndices resolvedIndices = action.resolveIndices(new ResizeRequest("target-index", "source-index"));
        assertEquals(
            ResolvedIndices.of("source-index").withLocalSubActions(CreateIndexAction.INSTANCE, ResolvedIndices.Local.of("target-index")),
            resolvedIndices
        );
    }

    private TransportResizeAction newTransportResizeAction(Settings settings, ClusterInfo clusterInfo) {
        return newTransportResizeAction(
            settings,
            clusterInfo,
            new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
            mock(MetadataCreateIndexService.class),
            mock(Client.class)
        );
    }

    private TransportResizeAction newTransportResizeAction(
        Settings settings,
        ClusterInfo clusterInfo,
        ClusterSettings clusterSettings,
        MetadataCreateIndexService createIndexService,
        Client client
    ) {
        ClusterService clusterService = mock(ClusterService.class);
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        ThreadPool threadPool = mock(ThreadPool.class);
        when(clusterService.getSettings()).thenReturn(settings);
        when(clusterService.getClusterSettings()).thenReturn(clusterSettings);
        when(threadPool.getThreadContext()).thenReturn(threadContext);

        return new TransportResizeAction(
            mock(TransportService.class),
            clusterService,
            threadPool,
            createIndexService,
            mock(ActionFilters.class),
            new IndexNameExpressionResolver(new ThreadContext(Settings.EMPTY)),
            () -> clusterInfo,
            client
        );
    }

    private IndexStats createIndexStats(String indexName, long primaryStoreSize, String nodeId) {
        return indexStats(shardStats(new ShardId(indexName, "uuid", 0), nodeId, true, primaryStoreSize));
    }

    private IndexStats indexStats(ShardStats... shards) {
        return new IndexStats(shards[0].getShardRouting().getIndexName(), "uuid", shards);
    }

    private ShardStats shardStats(ShardId shardId, String nodeId, boolean primary, long storeSize) {
        final CommonStats commonStats = new CommonStats();
        if (storeSize >= 0L) {
            commonStats.store = new StoreStats.Builder().sizeInBytes(storeSize).reservedSize(0).build();
        }
        final Path shardPath = createTempDir().resolve("indices")
            .resolve(shardId.getIndex().getUUID())
            .resolve(Integer.toString(shardId.id()));
        return new ShardStats.Builder().shardRouting(
            TestShardRouting.newShardRouting(shardId, nodeId, primary, nodeId == null ? UNASSIGNED : STARTED)
        ).shardPath(new ShardPath(false, shardPath, shardPath, shardId)).commonStats(commonStats).build();
    }

    private ResizeRequest splitRequest() {
        ResizeRequest request = new ResizeRequest("target", "source");
        request.setResizeType(ResizeType.SPLIT);
        request.getTargetIndexRequest().settings(Settings.builder().put("index.number_of_shards", 2));
        return request;
    }

    private ClusterState splitState(int shards) {
        return ClusterState.builder(createClusterState("source", shards, 0, 4, Settings.builder().put("index.blocks.write", true).build()))
            .nodes(DiscoveryNodes.builder().add(newNode("node1")).add(newNode("node2")))
            .build();
    }

    private ClusterState withShard(ClusterState state, ShardRouting shard) {
        IndexMetadata metadata = IndexMetadata.builder(shard.getIndexName())
            .settings(settings(Version.CURRENT))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        return ClusterState.builder(state)
            .metadata(Metadata.builder(state.metadata()).put(metadata, false))
            .routingTable(RoutingTable.builder(state.routingTable()).add(IndexRoutingTable.builder(shard.index()).addShard(shard)).build())
            .build();
    }

    private ClusterInfo diskInfo(long freeBytes) {
        return diskInfo(freeBytes, ClusterInfo.ReservedSpace.EMPTY);
    }

    private ClusterInfo diskInfo(long freeBytes, ClusterInfo.ReservedSpace reserved) {
        Map<String, DiskUsage> usages = Map.of("node1", new DiskUsage("node1", "node1", "/dev/null", 100, freeBytes));
        return new ClusterInfo(
            usages,
            usages,
            Map.of(),
            Map.of(),
            Map.of(new ClusterInfo.NodeAndPath("node1", "/dev/null"), reserved),
            Map.of(),
            Map.of()
        );
    }

    private ClusterInfo relocationInfo(long freeBytes, ClusterInfo.ReservedSpace reserved, ShardRouting shard, long size, String path) {
        Map<String, DiskUsage> usages = diskInfo(freeBytes).getNodeMostAvailableDiskUsages();
        return new ClusterInfo(
            usages,
            usages,
            Map.of(shard.shardId() + "[p]", size),
            path == null ? Map.of() : Map.of(shard, path),
            Map.of(new ClusterInfo.NodeAndPath("node1", "/dev/null"), reserved),
            Map.of(),
            Map.of()
        );
    }

    private void assertSplitRejected(Settings settings, ClusterInfo info, ClusterState state, IndexStats stats, String reason) {
        TransportResizeAction action = newTransportResizeAction(settings, info);
        IllegalArgumentException failure = expectThrows(
            IllegalArgumentException.class,
            () -> action.validateSplitDiskSpace(splitRequest(), state, "source", stats)
        );
        assertThat(failure.getMessage(), containsString("cannot split index [source]"));
        assertThat(failure.getMessage(), containsString(reason));
    }

    private void assertResizeDiskValidation(ResizeType type, long freeBytes, boolean reject) {
        Client client = mock(Client.class);
        AdminClient admin = mock(AdminClient.class);
        IndicesAdminClient indices = mock(IndicesAdminClient.class);
        when(client.admin()).thenReturn(admin);
        when(admin.indices()).thenReturn(indices);
        when(indices.prepareStats("source")).thenReturn(new IndicesStatsRequestBuilder(client, IndicesStatsAction.INSTANCE));
        IndicesStatsResponse stats = new IndicesStatsResponse(createIndexStats("source", 6, "node1").getShards(), 1, 1, 0, null);
        doAnswer(invocation -> {
            invocation.<ActionListener<IndicesStatsResponse>>getArgument(2).onResponse(stats);
            return null;
        }).when(client).execute(eq(IndicesStatsAction.INSTANCE), any(IndicesStatsRequest.class), any());

        MetadataCreateIndexService createIndexService = mock(MetadataCreateIndexService.class);
        doAnswer(invocation -> {
            invocation.<ActionListener<CreateIndexClusterStateUpdateResponse>>getArgument(1)
                .onResponse(new CreateIndexClusterStateUpdateResponse(true, true));
            return null;
        }).when(createIndexService).createIndex(any(), any());
        TransportResizeAction action = newTransportResizeAction(
            Settings.EMPTY,
            diskInfo(freeBytes),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
            createIndexService,
            client
        );
        ResizeRequest request = splitRequest();
        request.setResizeType(type);
        request.getTargetIndexRequest().settings(Settings.builder().put("index.number_of_shards", type == ResizeType.SPLIT ? 2 : 1));
        PlainActionFuture<ResizeResponse> response = new PlainActionFuture<>();
        action.clusterManagerOperation(request, splitState(type == ResizeType.SHRINK ? 2 : 1), response);
        if (reject) {
            IllegalArgumentException failure = expectThrows(IllegalArgumentException.class, response::actionGet);
            assertThat(failure.getMessage(), containsString("high watermark"));
            verifyNoInteractions(createIndexService);
        } else {
            assertTrue(response.actionGet().isAcknowledged());
            verify(createIndexService).createIndex(any(), any());
        }
    }

    private DiscoveryNode newNode(String nodeId) {
        final Set<DiscoveryNodeRole> roles = Collections.unmodifiableSet(
            new HashSet<>(Arrays.asList(DiscoveryNodeRole.CLUSTER_MANAGER_ROLE, DiscoveryNodeRole.DATA_ROLE))
        );
        return new DiscoveryNode(nodeId, buildNewFakeTransportAddress(), emptyMap(), roles, Version.CURRENT);
    }
}
