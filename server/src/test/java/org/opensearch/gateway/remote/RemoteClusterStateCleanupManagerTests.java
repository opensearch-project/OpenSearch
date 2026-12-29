/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.gateway.remote;

import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.remote.InternalRemoteRoutingTableService;
import org.opensearch.cluster.routing.remote.NoopRemoteRoutingTableService;
import org.opensearch.cluster.routing.remote.RemoteRoutingTableService;
import org.opensearch.cluster.service.ClusterApplierService;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.blobstore.AsyncMultiStreamBlobContainer;
import org.opensearch.common.blobstore.BlobContainer;
import org.opensearch.common.blobstore.BlobMetadata;
import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.BlobStore;
import org.opensearch.common.blobstore.support.PlainBlobMetadata;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.AbstractAsyncTask;
import org.opensearch.core.action.ActionListener;
import org.opensearch.index.translog.transfer.BlobStoreTransferService;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.repositories.blobstore.BlobStoreRepository;
import org.opensearch.repositories.fs.FsRepository;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.VersionUtils;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.opensearch.gateway.remote.ClusterMetadataManifest.CODEC_V1;
import static org.opensearch.gateway.remote.ClusterMetadataManifest.CODEC_V2;
import static org.opensearch.gateway.remote.ClusterMetadataManifest.CODEC_V3;
import static org.opensearch.gateway.remote.ClusterMetadataManifest.UploadedIndexMetadata;
import static org.opensearch.gateway.remote.ClusterMetadataManifest.UploadedMetadataAttribute;
import static org.opensearch.gateway.remote.RemoteClusterStateCleanupManager.AsyncStaleFileDeletion;
import static org.opensearch.gateway.remote.RemoteClusterStateCleanupManager.CLUSTER_STATE_CLEANUP_INTERVAL_DEFAULT;
import static org.opensearch.gateway.remote.RemoteClusterStateCleanupManager.MANIFEST_CLEANUP_BATCH_SIZE_DEFAULT;
import static org.opensearch.gateway.remote.RemoteClusterStateCleanupManager.MANIFEST_CLEANUP_MAX_BATCHES_DEFAULT;
import static org.opensearch.gateway.remote.RemoteClusterStateCleanupManager.REMOTE_CLUSTER_STATE_CLEANUP_BATCH_SIZE_SETTING;
import static org.opensearch.gateway.remote.RemoteClusterStateCleanupManager.REMOTE_CLUSTER_STATE_CLEANUP_INTERVAL_SETTING;
import static org.opensearch.gateway.remote.RemoteClusterStateCleanupManager.REMOTE_CLUSTER_STATE_CLEANUP_MAX_BATCHES_SETTING;
import static org.opensearch.gateway.remote.RemoteClusterStateCleanupManager.RETAINED_MANIFESTS;
import static org.opensearch.gateway.remote.RemoteClusterStateCleanupManager.SKIP_CLEANUP_STATE_CHANGES;
import static org.opensearch.gateway.remote.RemoteClusterStateUtils.CLUSTER_STATE_PATH_TOKEN;
import static org.opensearch.gateway.remote.RemoteClusterStateUtils.DELIMITER;
import static org.opensearch.gateway.remote.RemoteClusterStateUtils.GLOBAL_METADATA_PATH_TOKEN;
import static org.opensearch.gateway.remote.RemoteClusterStateUtils.encodeString;
import static org.opensearch.gateway.remote.RemoteClusterStateUtils.getFormattedIndexFileName;
import static org.opensearch.gateway.remote.model.RemoteClusterMetadataManifest.MANIFEST;
import static org.opensearch.gateway.remote.model.RemoteCoordinationMetadata.COORDINATION_METADATA;
import static org.opensearch.gateway.remote.model.RemotePersistentSettingsMetadata.SETTING_METADATA;
import static org.opensearch.gateway.remote.model.RemoteTemplatesMetadata.TEMPLATES_METADATA;
import static org.opensearch.node.remotestore.RemoteStoreNodeAttribute.REMOTE_STORE_CLUSTER_STATE_REPOSITORY_NAME_ATTRIBUTE_KEY;
import static org.opensearch.node.remotestore.RemoteStoreNodeAttribute.REMOTE_STORE_REPOSITORY_SETTINGS_ATTRIBUTE_KEY_PREFIX;
import static org.opensearch.node.remotestore.RemoteStoreNodeAttribute.REMOTE_STORE_REPOSITORY_TYPE_ATTRIBUTE_KEY_FORMAT;
import static org.opensearch.node.remotestore.RemoteStoreNodeAttribute.REMOTE_STORE_ROUTING_TABLE_REPOSITORY_NAME_ATTRIBUTE_KEY;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

public class RemoteClusterStateCleanupManagerTests extends OpenSearchTestCase {
    private RemoteClusterStateCleanupManager remoteClusterStateCleanupManager;
    private Supplier<RepositoriesService> repositoriesServiceSupplier;
    private RepositoriesService repositoriesService;
    private BlobStoreRepository blobStoreRepository;
    private BlobStore blobStore;
    private ClusterSettings clusterSettings;
    private ClusterApplierService clusterApplierService;
    private ClusterState clusterState;
    private Metadata metadata;
    private DiscoveryNodes nodes;
    private RemoteClusterStateService remoteClusterStateService;
    private RemoteManifestManager remoteManifestManager;
    private RemoteRoutingTableService remoteRoutingTableService;
    private ClusterService clusterService;
    private final ThreadPool threadPool = new TestThreadPool(getClass().getName());

    @Before
    public void setup() {
        repositoriesServiceSupplier = mock(Supplier.class);
        repositoriesService = mock(RepositoriesService.class);
        when(repositoriesServiceSupplier.get()).thenReturn(repositoriesService);

        String stateRepoTypeAttributeKey = String.format(
            Locale.getDefault(),
            "node.attr." + REMOTE_STORE_REPOSITORY_TYPE_ATTRIBUTE_KEY_FORMAT,
            "remote_store_repository"
        );
        String stateRepoSettingsAttributeKeyPrefix = String.format(
            Locale.getDefault(),
            "node.attr." + REMOTE_STORE_REPOSITORY_SETTINGS_ATTRIBUTE_KEY_PREFIX,
            "remote_store_repository"
        );

        Settings settings = Settings.builder()
            .put("node.attr." + REMOTE_STORE_CLUSTER_STATE_REPOSITORY_NAME_ATTRIBUTE_KEY, "remote_store_repository")
            .put("node.attr." + REMOTE_STORE_ROUTING_TABLE_REPOSITORY_NAME_ATTRIBUTE_KEY, "routing_repository")
            .put(stateRepoTypeAttributeKey, FsRepository.TYPE)
            .put(stateRepoSettingsAttributeKeyPrefix + "location", "randomRepoPath")
            .put(RemoteClusterStateService.REMOTE_CLUSTER_STATE_ENABLED_SETTING.getKey(), true)
            .build();

        clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        clusterApplierService = mock(ClusterApplierService.class);
        clusterState = mock(ClusterState.class);
        metadata = mock(Metadata.class);
        nodes = mock(DiscoveryNodes.class);
        clusterService = mock(ClusterService.class);
        when(clusterService.getClusterSettings()).thenReturn(clusterSettings);
        when(clusterState.getClusterName()).thenReturn(new ClusterName("test"));
        when(metadata.clusterUUID()).thenReturn("testUUID");
        when(clusterState.metadata()).thenReturn(metadata);
        when(clusterState.nodes()).thenReturn(nodes);
        when(clusterApplierService.state()).thenReturn(clusterState);
        when(clusterService.getClusterApplierService()).thenReturn(clusterApplierService);

        blobStoreRepository = mock(BlobStoreRepository.class);
        blobStore = mock(BlobStore.class);
        when(blobStoreRepository.blobStore()).thenReturn(blobStore);
        when(repositoriesService.repository("remote_store_repository")).thenReturn(blobStoreRepository);

        remoteManifestManager = mock(RemoteManifestManager.class);
        remoteClusterStateService = mock(RemoteClusterStateService.class);
        when(remoteClusterStateService.getRemoteManifestManager()).thenReturn(remoteManifestManager);
        when(remoteClusterStateService.getRemoteStateStats()).thenReturn(new RemotePersistenceStats());
        when(remoteClusterStateService.getThreadpool()).thenReturn(threadPool);
        when(remoteClusterStateService.getBlobStore()).thenReturn(blobStore);
        when(remoteClusterStateService.getBlobStoreRepository()).thenReturn(blobStoreRepository);
        remoteRoutingTableService = mock(InternalRemoteRoutingTableService.class);
        remoteClusterStateCleanupManager = new RemoteClusterStateCleanupManager(
            remoteClusterStateService,
            clusterService,
            remoteRoutingTableService
        );
    }

    @After
    public void teardown() throws Exception {
        super.tearDown();
        remoteClusterStateCleanupManager.close();
        threadPool.shutdown();
    }

    public void testDeleteClusterMetadata() throws IOException {
        String clusterUUID = "clusterUUID";
        String clusterName = "test-cluster";
        List<BlobMetadata> inactiveBlobs = Arrays.asList(
            new PlainBlobMetadata("manifest1.dat", 1L),
            new PlainBlobMetadata("manifest2.dat", 1L),
            new PlainBlobMetadata("manifest3.dat", 1L),
            new PlainBlobMetadata("manifest6.dat", 1L)
        );
        List<BlobMetadata> activeBlobs = Arrays.asList(
            new PlainBlobMetadata("manifest4.dat", 1L),
            new PlainBlobMetadata("manifest5.dat", 1L),
            new PlainBlobMetadata("manifest7.dat", 1L)
        );
        UploadedIndexMetadata index1Metadata = new UploadedIndexMetadata("index1", "indexUUID1", "index_metadata1__1");
        UploadedIndexMetadata index2Metadata = new UploadedIndexMetadata("index2", "indexUUID2", "index_metadata2__2");
        UploadedIndexMetadata index1UpdatedMetadata = new UploadedIndexMetadata("index1", "indexUUID1", "index_metadata1_updated__2");
        UploadedMetadataAttribute coordinationMetadata = new UploadedMetadataAttribute(COORDINATION_METADATA, "coordination_metadata");
        UploadedMetadataAttribute templateMetadata = new UploadedMetadataAttribute(TEMPLATES_METADATA, "template_metadata");
        UploadedMetadataAttribute settingMetadata = new UploadedMetadataAttribute(SETTING_METADATA, "settings_metadata");
        UploadedMetadataAttribute coordinationMetadataUpdated = new UploadedMetadataAttribute(
            COORDINATION_METADATA,
            "coordination_metadata_updated"
        );
        UploadedMetadataAttribute templateMetadataUpdated = new UploadedMetadataAttribute(TEMPLATES_METADATA, "template_metadata_updated");
        UploadedMetadataAttribute settingMetadataUpdated = new UploadedMetadataAttribute(SETTING_METADATA, "settings_metadata_updated");
        ClusterMetadataManifest manifest1 = ClusterMetadataManifest.builder()
            .indices(List.of(index1Metadata))
            .globalMetadataFileName("global_metadata")
            .clusterTerm(1L)
            .stateVersion(1L)
            .codecVersion(CODEC_V1)
            .stateUUID(randomAlphaOfLength(10))
            .clusterUUID(clusterUUID)
            .nodeId("nodeA")
            .opensearchVersion(VersionUtils.randomOpenSearchVersion(random()))
            .previousClusterUUID(ClusterState.UNKNOWN_UUID)
            .clusterStateCustomMetadataMap(Map.of("snapshots", new UploadedMetadataAttribute("snapshots", "snapshot_file1")))
            .committed(true)
            .build();
        ClusterMetadataManifest manifest2 = ClusterMetadataManifest.builder(manifest1)
            .indices(List.of(index1Metadata, index2Metadata))
            .codecVersion(CODEC_V2)
            .globalMetadataFileName(null)
            .coordinationMetadata(coordinationMetadata)
            .templatesMetadata(templateMetadata)
            .settingMetadata(settingMetadata)
            .clusterStateCustomMetadataMap(Map.of("restore", new UploadedMetadataAttribute("restore", "restore_file1")))
            .build();
        ClusterMetadataManifest manifest3 = ClusterMetadataManifest.builder(manifest2)
            .indices(List.of(index1UpdatedMetadata, index2Metadata))
            .settingMetadata(settingMetadataUpdated)
            .clusterStateCustomMetadataMap(Map.of())
            .build();

        UploadedIndexMetadata index3Metadata = new UploadedIndexMetadata("index3", "indexUUID3", "index_metadata3__2");
        UploadedIndexMetadata index4Metadata = new UploadedIndexMetadata("index4", "indexUUID4", "index_metadata4__2");
        List<UploadedIndexMetadata> indicesRouting1 = List.of(index3Metadata, index4Metadata);
        List<UploadedIndexMetadata> indicesRouting2 = List.of(index4Metadata);
        ClusterMetadataManifest manifest6 = ClusterMetadataManifest.builder()
            .indices(List.of(index1Metadata))
            .coordinationMetadata(coordinationMetadataUpdated)
            .templatesMetadata(templateMetadataUpdated)
            .settingMetadata(settingMetadataUpdated)
            .clusterTerm(1L)
            .stateVersion(1L)
            .codecVersion(CODEC_V2)
            .stateUUID(randomAlphaOfLength(10))
            .clusterUUID(clusterUUID)
            .nodeId("nodeA")
            .opensearchVersion(VersionUtils.randomOpenSearchVersion(random()))
            .previousClusterUUID(ClusterState.UNKNOWN_UUID)
            .committed(true)
            .routingTableVersion(0L)
            .indicesRouting(indicesRouting1)
            .build();
        ClusterMetadataManifest manifest7 = ClusterMetadataManifest.builder()
            .indices(List.of(index2Metadata))
            .coordinationMetadata(coordinationMetadataUpdated)
            .templatesMetadata(templateMetadataUpdated)
            .settingMetadata(settingMetadataUpdated)
            .clusterTerm(1L)
            .stateVersion(1L)
            .codecVersion(CODEC_V2)
            .stateUUID(randomAlphaOfLength(10))
            .clusterUUID(clusterUUID)
            .nodeId("nodeA")
            .opensearchVersion(VersionUtils.randomOpenSearchVersion(random()))
            .previousClusterUUID(ClusterState.UNKNOWN_UUID)
            .committed(true)
            .routingTableVersion(0L)
            .indicesRouting(indicesRouting2)
            .build();

        // active manifest have reference to index1Updated, index2, settingsUpdated, coordinationUpdated, templates, templatesUpdated
        ClusterMetadataManifest manifest4 = ClusterMetadataManifest.builder(manifest3)
            .coordinationMetadata(coordinationMetadataUpdated)
            .build();
        ClusterMetadataManifest manifest5 = ClusterMetadataManifest.builder(manifest4).templatesMetadata(templateMetadataUpdated).build();

        when(remoteManifestManager.fetchRemoteClusterMetadataManifest(eq(clusterName), eq(clusterUUID), any())).thenReturn(
            manifest4,
            manifest5,
            manifest7,
            manifest1,
            manifest2,
            manifest3,
            manifest6
        );
        when(remoteManifestManager.getManifestFolderPath(eq(clusterName), eq(clusterUUID))).thenReturn(
            new BlobPath().add(encodeString(clusterName)).add(CLUSTER_STATE_PATH_TOKEN).add(clusterUUID).add(MANIFEST)
        );
        AsyncMultiStreamBlobContainer container = mock(AsyncMultiStreamBlobContainer.class);
        when(blobStore.blobContainer(any())).thenReturn(container);
        doAnswer(invocation -> {
            ActionListener<Void> listener = invocation.getArgument(1);
            listener.onResponse(null);
            return null;
        }).when(container).deleteBlobsAsyncIgnoringIfNotExists(any(), any());

        remoteClusterStateCleanupManager.start();
        remoteClusterStateCleanupManager.deleteClusterMetadata(
            clusterName,
            clusterUUID,
            activeBlobs,
            inactiveBlobs,
            new RemoteClusterStateCleanupManager.RetainedReferences()
        );
        verify(container).deleteBlobsAsyncIgnoringIfNotExists(
            eq(
                List.of(
                    // coordination/setting metadata is from CODEC_V2, the uploaded filename with contain the complete path
                    coordinationMetadata.getUploadedFilename(),
                    settingMetadata.getUploadedFilename(),
                    new BlobPath().add(GLOBAL_METADATA_PATH_TOKEN).buildAsString() + "global_metadata.dat"
                )
            ),
            any()
        );
        verify(container).deleteBlobsAsyncIgnoringIfNotExists(
            eq(List.of(getFormattedIndexFileName(index1Metadata.getUploadedFilePath()))),
            any()
        );
        verify(container).deleteBlobsAsyncIgnoringIfNotExists(eq(List.of("restore_file1", "snapshot_file1")), any());
        Set<String> staleManifest = new HashSet<>();
        inactiveBlobs.forEach(
            blob -> staleManifest.add(
                remoteClusterStateService.getRemoteManifestManager().getManifestFolderPath(clusterName, clusterUUID).buildAsString() + blob
                    .name()
            )
        );
        verify(container).deleteBlobsAsyncIgnoringIfNotExists(eq(new ArrayList<>(staleManifest)), any());
        verify(remoteRoutingTableService).deleteStaleIndexRoutingPaths(List.of(index3Metadata.getUploadedFilename()));
        verifyNoMoreInteractions(container);
    }

    public void testDeleteStaleIndicesRoutingDiffFile() throws IOException {
        String clusterUUID = "clusterUUID";
        String clusterName = "test-cluster";
        List<BlobMetadata> inactiveBlobs = Arrays.asList(new PlainBlobMetadata("manifest1.dat", 1L));
        List<BlobMetadata> activeBlobs = Arrays.asList(new PlainBlobMetadata("manifest2.dat", 1L));

        UploadedMetadataAttribute coordinationMetadata = new UploadedMetadataAttribute(COORDINATION_METADATA, "coordination_metadata");
        UploadedMetadataAttribute templateMetadata = new UploadedMetadataAttribute(TEMPLATES_METADATA, "template_metadata");
        UploadedMetadataAttribute settingMetadata = new UploadedMetadataAttribute(SETTING_METADATA, "settings_metadata");
        UploadedMetadataAttribute coordinationMetadataUpdated = new UploadedMetadataAttribute(
            COORDINATION_METADATA,
            "coordination_metadata_updated"
        );

        UploadedIndexMetadata index1Metadata = new UploadedIndexMetadata("index1", "indexUUID1", "index_metadata1__2");
        UploadedIndexMetadata index2Metadata = new UploadedIndexMetadata("index2", "indexUUID2", "index_metadata2__2");
        List<UploadedIndexMetadata> indicesRouting1 = List.of(index1Metadata);
        List<UploadedIndexMetadata> indicesRouting2 = List.of(index2Metadata);
        ClusterStateDiffManifest diffManifest1 = ClusterStateDiffManifest.builder().indicesRoutingDiffPath("index1RoutingDiffPath").build();
        ClusterStateDiffManifest diffManifest2 = ClusterStateDiffManifest.builder().indicesRoutingDiffPath("index2RoutingDiffPath").build();

        ClusterMetadataManifest manifest1 = ClusterMetadataManifest.builder()
            .indices(List.of(index1Metadata))
            .coordinationMetadata(coordinationMetadataUpdated)
            .templatesMetadata(templateMetadata)
            .settingMetadata(settingMetadata)
            .clusterTerm(1L)
            .stateVersion(1L)
            .codecVersion(CODEC_V3)
            .stateUUID(randomAlphaOfLength(10))
            .clusterUUID(clusterUUID)
            .nodeId("nodeA")
            .opensearchVersion(VersionUtils.randomOpenSearchVersion(random()))
            .previousClusterUUID(ClusterState.UNKNOWN_UUID)
            .committed(true)
            .routingTableVersion(0L)
            .indicesRouting(indicesRouting1)
            .diffManifest(diffManifest1)
            .build();
        ClusterMetadataManifest manifest2 = ClusterMetadataManifest.builder(manifest1)
            .indices(List.of(index2Metadata))
            .indicesRouting(indicesRouting2)
            .diffManifest(diffManifest2)
            .build();

        AsyncMultiStreamBlobContainer blobContainer = mock(AsyncMultiStreamBlobContainer.class);
        doAnswer(invocation -> {
            ActionListener<Void> listener = invocation.getArgument(1);
            listener.onResponse(null);
            return null;
        }).when(blobContainer).deleteBlobsAsyncIgnoringIfNotExists(any(), any());

        when(blobStore.blobContainer(any())).thenReturn(blobContainer);
        BlobPath blobPath = new BlobPath().add("random-path");
        when((blobStoreRepository.basePath())).thenReturn(blobPath);
        remoteClusterStateCleanupManager.start();
        when(remoteManifestManager.getManifestFolderPath(eq(clusterName), eq(clusterUUID))).thenReturn(
            new BlobPath().add(encodeString(clusterName)).add(CLUSTER_STATE_PATH_TOKEN).add(clusterUUID).add(MANIFEST)
        );
        when(remoteManifestManager.fetchRemoteClusterMetadataManifest(eq(clusterName), eq(clusterUUID), any())).thenReturn(
            manifest2,
            manifest1
        );
        remoteClusterStateCleanupManager = new RemoteClusterStateCleanupManager(
            remoteClusterStateService,
            clusterService,
            remoteRoutingTableService
        );
        remoteClusterStateCleanupManager.start();
        remoteClusterStateCleanupManager.deleteClusterMetadata(
            clusterName,
            clusterUUID,
            activeBlobs,
            inactiveBlobs,
            new RemoteClusterStateCleanupManager.RetainedReferences()
        );
        verify(remoteRoutingTableService).deleteStaleIndexRoutingDiffPaths(List.of("index1RoutingDiffPath"));
    }

    public void testDeleteClusterMetadataNoOpsRoutingTableService() throws IOException {
        String clusterUUID = "clusterUUID";
        String clusterName = "test-cluster";
        List<BlobMetadata> inactiveBlobs = Arrays.asList(new PlainBlobMetadata("manifest1.dat", 1L));
        List<BlobMetadata> activeBlobs = Arrays.asList(new PlainBlobMetadata("manifest2.dat", 1L));

        UploadedMetadataAttribute coordinationMetadata = new UploadedMetadataAttribute(COORDINATION_METADATA, "coordination_metadata");
        UploadedMetadataAttribute templateMetadata = new UploadedMetadataAttribute(TEMPLATES_METADATA, "template_metadata");
        UploadedMetadataAttribute settingMetadata = new UploadedMetadataAttribute(SETTING_METADATA, "settings_metadata");
        UploadedMetadataAttribute coordinationMetadataUpdated = new UploadedMetadataAttribute(
            COORDINATION_METADATA,
            "coordination_metadata_updated"
        );

        UploadedIndexMetadata index1Metadata = new UploadedIndexMetadata("index1", "indexUUID1", "index_metadata1__2");
        UploadedIndexMetadata index2Metadata = new UploadedIndexMetadata("index2", "indexUUID2", "index_metadata2__2");
        List<UploadedIndexMetadata> indicesRouting1 = List.of(index1Metadata);
        List<UploadedIndexMetadata> indicesRouting2 = List.of(index2Metadata);

        ClusterMetadataManifest manifest1 = ClusterMetadataManifest.builder()
            .indices(List.of(index1Metadata))
            .coordinationMetadata(coordinationMetadataUpdated)
            .templatesMetadata(templateMetadata)
            .settingMetadata(settingMetadata)
            .clusterTerm(1L)
            .stateVersion(1L)
            .codecVersion(CODEC_V2)
            .stateUUID(randomAlphaOfLength(10))
            .clusterUUID(clusterUUID)
            .nodeId("nodeA")
            .opensearchVersion(VersionUtils.randomOpenSearchVersion(random()))
            .previousClusterUUID(ClusterState.UNKNOWN_UUID)
            .committed(true)
            .routingTableVersion(0L)
            .indicesRouting(indicesRouting1)
            .build();
        ClusterMetadataManifest manifest2 = ClusterMetadataManifest.builder(manifest1)
            .indices(List.of(index2Metadata))
            .indicesRouting(indicesRouting2)
            .build();

        AsyncMultiStreamBlobContainer blobContainer = mock(AsyncMultiStreamBlobContainer.class);
        doAnswer(invocation -> {
            ActionListener<Void> listener = invocation.getArgument(1);
            listener.onResponse(null);
            return null;
        }).when(blobContainer).deleteBlobsAsyncIgnoringIfNotExists(any(), any());

        when(blobStore.blobContainer(any())).thenReturn(blobContainer);
        BlobPath blobPath = new BlobPath().add("random-path");
        when((blobStoreRepository.basePath())).thenReturn(blobPath);
        remoteClusterStateCleanupManager.start();
        when(remoteManifestManager.getManifestFolderPath(eq(clusterName), eq(clusterUUID))).thenReturn(
            new BlobPath().add(encodeString(clusterName)).add(CLUSTER_STATE_PATH_TOKEN).add(clusterUUID).add(MANIFEST)
        );
        when(remoteManifestManager.fetchRemoteClusterMetadataManifest(eq(clusterName), eq(clusterUUID), any())).thenReturn(
            manifest2,
            manifest1
        );
        remoteRoutingTableService = mock(NoopRemoteRoutingTableService.class);
        remoteClusterStateCleanupManager = new RemoteClusterStateCleanupManager(
            remoteClusterStateService,
            clusterService,
            remoteRoutingTableService
        );
        remoteClusterStateCleanupManager.start();
        remoteClusterStateCleanupManager.deleteClusterMetadata(
            clusterName,
            clusterUUID,
            activeBlobs,
            inactiveBlobs,
            new RemoteClusterStateCleanupManager.RetainedReferences()
        );
        verify(remoteRoutingTableService).deleteStaleIndexRoutingPaths(List.of(index1Metadata.getUploadedFilename()));
    }

    public void testDeleteStaleClusterUUIDs() throws IOException {
        final ClusterState clusterState = RemoteClusterStateServiceTests.generateClusterStateWithOneIndex()
            .nodes(RemoteClusterStateServiceTests.nodesWithLocalNodeClusterManager())
            .build();
        ClusterMetadataManifest clusterMetadataManifest = ClusterMetadataManifest.builder()
            .indices(List.of())
            .clusterTerm(1L)
            .stateVersion(1L)
            .stateUUID(randomAlphaOfLength(10))
            .clusterUUID("cluster-uuid1")
            .nodeId("nodeA")
            .opensearchVersion(VersionUtils.randomOpenSearchVersion(random()))
            .previousClusterUUID(ClusterState.UNKNOWN_UUID)
            .committed(true)
            .build();

        BlobPath blobPath = new BlobPath().add("random-path");
        BlobContainer uuidContainerContainer = mock(BlobContainer.class);
        BlobContainer manifest2Container = mock(BlobContainer.class);
        BlobContainer manifest3Container = mock(BlobContainer.class);
        when(blobStore.blobContainer(any())).then(invocation -> {
            BlobPath blobPath1 = invocation.getArgument(0);
            if (blobPath1.buildAsString().endsWith("cluster-state/")) {
                return uuidContainerContainer;
            } else if (blobPath1.buildAsString().contains("cluster-state/cluster-uuid2/")) {
                return manifest2Container;
            } else if (blobPath1.buildAsString().contains("cluster-state/cluster-uuid3/")) {
                return manifest3Container;
            } else {
                throw new IllegalArgumentException("Unexpected blob path " + blobPath1);
            }
        });
        when(
            manifest2Container.listBlobsByPrefixInSortedOrder(
                MANIFEST + DELIMITER,
                Integer.MAX_VALUE,
                BlobContainer.BlobNameSortOrder.LEXICOGRAPHIC
            )
        ).thenReturn(List.of(new PlainBlobMetadata("mainfest2", 1L)));
        when(
            manifest3Container.listBlobsByPrefixInSortedOrder(
                MANIFEST + DELIMITER,
                Integer.MAX_VALUE,
                BlobContainer.BlobNameSortOrder.LEXICOGRAPHIC
            )
        ).thenReturn(List.of(new PlainBlobMetadata("mainfest3", 1L)));
        Set<String> uuids = new HashSet<>(Arrays.asList("cluster-uuid1", "cluster-uuid2", "cluster-uuid3"));
        when(remoteClusterStateService.getAllClusterUUIDs(any())).thenReturn(uuids);
        when(blobStoreRepository.basePath()).thenReturn(blobPath);
        remoteClusterStateCleanupManager.start();
        remoteClusterStateCleanupManager.deleteStaleClusterUUIDs(clusterState, clusterMetadataManifest);
        try {
            assertBusy(() -> {
                verify(manifest2Container, times(1)).delete();
                verify(manifest3Container, times(1)).delete();
            });
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public void testRemoteStateCleanupFailureStats() throws IOException {
        BlobContainer blobContainer = mock(BlobContainer.class);
        doThrow(IOException.class).when(blobContainer).delete();
        when(blobStore.blobContainer(any())).thenReturn(blobContainer);
        BlobPath blobPath = new BlobPath().add("random-path");
        when((blobStoreRepository.basePath())).thenReturn(blobPath);
        remoteClusterStateCleanupManager.start();
        remoteClusterStateCleanupManager.deleteStaleUUIDsClusterMetadata("cluster1", Arrays.asList("cluster-uuid1"));
        try {
            assertBusy(() -> {
                // wait for stats to get updated
                assertTrue(remoteClusterStateCleanupManager.getStats() != null);
                assertEquals(0, remoteClusterStateCleanupManager.getStats().getUploadStats().getSuccessCount());
                assertEquals(1, remoteClusterStateCleanupManager.getStats().getCleanupAttemptFailedCount());
            });
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public void testIndexRoutingFilesCleanupFailureStats() throws Exception {
        String clusterUUID = "clusterUUID";
        String clusterName = "test-cluster";
        List<BlobMetadata> inactiveBlobs = Arrays.asList(new PlainBlobMetadata("manifest1.dat", 1L));
        List<BlobMetadata> activeBlobs = Arrays.asList(new PlainBlobMetadata("manifest2.dat", 1L));

        UploadedMetadataAttribute coordinationMetadata = new UploadedMetadataAttribute(COORDINATION_METADATA, "coordination_metadata");
        UploadedMetadataAttribute templateMetadata = new UploadedMetadataAttribute(TEMPLATES_METADATA, "template_metadata");
        UploadedMetadataAttribute settingMetadata = new UploadedMetadataAttribute(SETTING_METADATA, "settings_metadata");
        UploadedMetadataAttribute coordinationMetadataUpdated = new UploadedMetadataAttribute(
            COORDINATION_METADATA,
            "coordination_metadata_updated"
        );

        UploadedIndexMetadata index1Metadata = new UploadedIndexMetadata("index1", "indexUUID1", "index_metadata1__2");
        UploadedIndexMetadata index2Metadata = new UploadedIndexMetadata("index2", "indexUUID2", "index_metadata2__2");
        List<UploadedIndexMetadata> indicesRouting1 = List.of(index1Metadata);
        List<UploadedIndexMetadata> indicesRouting2 = List.of(index2Metadata);

        ClusterMetadataManifest manifest1 = ClusterMetadataManifest.builder()
            .indices(List.of(index1Metadata))
            .coordinationMetadata(coordinationMetadataUpdated)
            .templatesMetadata(templateMetadata)
            .settingMetadata(settingMetadata)
            .clusterTerm(1L)
            .stateVersion(1L)
            .codecVersion(CODEC_V2)
            .stateUUID(randomAlphaOfLength(10))
            .clusterUUID(clusterUUID)
            .nodeId("nodeA")
            .opensearchVersion(VersionUtils.randomOpenSearchVersion(random()))
            .previousClusterUUID(ClusterState.UNKNOWN_UUID)
            .committed(true)
            .routingTableVersion(0L)
            .indicesRouting(indicesRouting1)
            .build();
        ClusterMetadataManifest manifest2 = ClusterMetadataManifest.builder(manifest1)
            .indices(List.of(index2Metadata))
            .indicesRouting(indicesRouting2)
            .build();

        AsyncMultiStreamBlobContainer blobContainer = mock(AsyncMultiStreamBlobContainer.class);
        when(blobStore.blobContainer(any())).thenReturn(blobContainer);
        doAnswer(invocation -> {
            ActionListener<Void> listener = invocation.getArgument(1);
            listener.onResponse(null);
            return null;
        }).when(blobContainer).deleteBlobsAsyncIgnoringIfNotExists(any(), any());

        BlobPath blobPath = new BlobPath().add("random-path");
        when((blobStoreRepository.basePath())).thenReturn(blobPath);
        remoteClusterStateCleanupManager.start();
        when(remoteManifestManager.getManifestFolderPath(eq(clusterName), eq(clusterUUID))).thenReturn(
            new BlobPath().add(encodeString(clusterName)).add(CLUSTER_STATE_PATH_TOKEN).add(clusterUUID).add(MANIFEST)
        );
        when(remoteManifestManager.fetchRemoteClusterMetadataManifest(eq(clusterName), eq(clusterUUID), any())).thenReturn(
            manifest1,
            manifest2
        );
        doNothing().when(remoteRoutingTableService).deleteStaleIndexRoutingPaths(any());

        remoteClusterStateCleanupManager.deleteClusterMetadata(
            clusterName,
            clusterUUID,
            activeBlobs,
            inactiveBlobs,
            new RemoteClusterStateCleanupManager.RetainedReferences()
        );
        assertBusy(() -> {
            // wait for stats to get updated
            assertNotNull(remoteClusterStateCleanupManager.getStats());
            assertEquals(0, remoteClusterStateCleanupManager.getStats().getIndexRoutingFilesCleanupAttemptFailedCount());
        });

        doAnswer(invocation -> {
            List<String> filesToDelete = invocation.getArgument(0);
            if (!filesToDelete.isEmpty()) {
                assertFalse(
                    "Attempted to delete manifests before index routing files " + filesToDelete,
                    filesToDelete.getFirst().contains("manifest")
                );
            }
            ActionListener<Void> listener = invocation.getArgument(1);
            listener.onResponse(null);
            return null;
        }).when(blobContainer).deleteBlobsAsyncIgnoringIfNotExists(any(), any());

        doThrow(IOException.class).when(remoteRoutingTableService).deleteStaleIndexRoutingPaths(any());

        assertThrows(
            IOException.class,
            () -> remoteClusterStateCleanupManager.deleteClusterMetadata(
                clusterName,
                clusterUUID,
                activeBlobs,
                inactiveBlobs,
                new RemoteClusterStateCleanupManager.RetainedReferences()
            )
        );

        assertBusy(() -> {
            // wait for stats to get updated
            assertNotNull(remoteClusterStateCleanupManager.getStats());
            assertEquals(1, remoteClusterStateCleanupManager.getStats().getIndexRoutingFilesCleanupAttemptFailedCount());
        });
    }

    public void testIndicesRoutingDiffFilesCleanupFailureStats() throws Exception {
        String clusterUUID = "clusterUUID";
        String clusterName = "test-cluster";
        List<BlobMetadata> inactiveBlobs = Arrays.asList(new PlainBlobMetadata("manifest1.dat", 1L));
        List<BlobMetadata> activeBlobs = Arrays.asList(new PlainBlobMetadata("manifest2.dat", 1L));

        UploadedMetadataAttribute coordinationMetadata = new UploadedMetadataAttribute(COORDINATION_METADATA, "coordination_metadata");
        UploadedMetadataAttribute templateMetadata = new UploadedMetadataAttribute(TEMPLATES_METADATA, "template_metadata");
        UploadedMetadataAttribute settingMetadata = new UploadedMetadataAttribute(SETTING_METADATA, "settings_metadata");
        UploadedMetadataAttribute coordinationMetadataUpdated = new UploadedMetadataAttribute(
            COORDINATION_METADATA,
            "coordination_metadata_updated"
        );

        UploadedIndexMetadata index1Metadata = new UploadedIndexMetadata("index1", "indexUUID1", "index_metadata1__2");
        UploadedIndexMetadata index2Metadata = new UploadedIndexMetadata("index2", "indexUUID2", "index_metadata2__2");
        List<UploadedIndexMetadata> indicesRouting1 = List.of(index1Metadata);
        List<UploadedIndexMetadata> indicesRouting2 = List.of(index2Metadata);
        ClusterStateDiffManifest diffManifest1 = ClusterStateDiffManifest.builder().indicesRoutingDiffPath("index1RoutingDiffPath").build();
        ClusterStateDiffManifest diffManifest2 = ClusterStateDiffManifest.builder().indicesRoutingDiffPath("index2RoutingDiffPath").build();

        ClusterMetadataManifest manifest1 = ClusterMetadataManifest.builder()
            .indices(List.of(index1Metadata))
            .coordinationMetadata(coordinationMetadataUpdated)
            .templatesMetadata(templateMetadata)
            .settingMetadata(settingMetadata)
            .clusterTerm(1L)
            .stateVersion(1L)
            .codecVersion(CODEC_V3)
            .stateUUID(randomAlphaOfLength(10))
            .clusterUUID(clusterUUID)
            .nodeId("nodeA")
            .opensearchVersion(VersionUtils.randomOpenSearchVersion(random()))
            .previousClusterUUID(ClusterState.UNKNOWN_UUID)
            .committed(true)
            .routingTableVersion(0L)
            .indicesRouting(indicesRouting1)
            .diffManifest(diffManifest1)
            .build();
        ClusterMetadataManifest manifest2 = ClusterMetadataManifest.builder(manifest1)
            .indices(List.of(index2Metadata))
            .indicesRouting(indicesRouting2)
            .diffManifest(diffManifest2)
            .build();

        AsyncMultiStreamBlobContainer blobContainer = mock(AsyncMultiStreamBlobContainer.class);
        doAnswer(invocation -> {
            ActionListener<Void> listener = invocation.getArgument(1);
            listener.onResponse(null);
            return null;
        }).when(blobContainer).deleteBlobsAsyncIgnoringIfNotExists(any(), any());
        when(blobStore.blobContainer(any())).thenReturn(blobContainer);

        BlobPath blobPath = new BlobPath().add("random-path");
        when((blobStoreRepository.basePath())).thenReturn(blobPath);
        remoteClusterStateCleanupManager.start();
        when(remoteManifestManager.getManifestFolderPath(eq(clusterName), eq(clusterUUID))).thenReturn(
            new BlobPath().add(encodeString(clusterName)).add(CLUSTER_STATE_PATH_TOKEN).add(clusterUUID).add(MANIFEST)
        );
        when(remoteManifestManager.fetchRemoteClusterMetadataManifest(eq(clusterName), eq(clusterUUID), any())).thenReturn(
            manifest1,
            manifest2
        );
        doNothing().when(remoteRoutingTableService).deleteStaleIndexRoutingDiffPaths(any());

        remoteClusterStateCleanupManager.deleteClusterMetadata(
            clusterName,
            clusterUUID,
            activeBlobs,
            inactiveBlobs,
            new RemoteClusterStateCleanupManager.RetainedReferences()
        );
        assertBusy(() -> {
            // wait for stats to get updated
            assertNotNull(remoteClusterStateCleanupManager.getStats());
            assertEquals(0, remoteClusterStateCleanupManager.getStats().getIndicesRoutingDiffFileCleanupAttemptFailedCount());
        });

        doThrow(IOException.class).when(remoteRoutingTableService).deleteStaleIndexRoutingDiffPaths(any());

        doAnswer(invocation -> {
            List<String> filesToDelete = invocation.getArgument(0);
            if (!filesToDelete.isEmpty()) {
                assertFalse(
                    "Attempted to delete manifests before index routing files " + filesToDelete,
                    filesToDelete.getFirst().contains("manifest")
                );
            }
            ActionListener<Void> listener = invocation.getArgument(1);
            listener.onResponse(null);
            return null;
        }).when(blobContainer).deleteBlobsAsyncIgnoringIfNotExists(any(), any());

        assertThrows(
            IOException.class,
            () -> remoteClusterStateCleanupManager.deleteClusterMetadata(
                clusterName,
                clusterUUID,
                activeBlobs,
                inactiveBlobs,
                new RemoteClusterStateCleanupManager.RetainedReferences()
            )
        );

        assertBusy(() -> {
            // wait for stats to get updated
            assertNotNull(remoteClusterStateCleanupManager.getStats());
            assertEquals(1, remoteClusterStateCleanupManager.getStats().getIndicesRoutingDiffFileCleanupAttemptFailedCount());
        });
    }

    public void testSingleConcurrentExecutionOfStaleManifestCleanup() throws Exception {
        AsyncMultiStreamBlobContainer blobContainer = mock(AsyncMultiStreamBlobContainer.class);
        when(blobStore.blobContainer(any())).thenReturn(blobContainer);

        CountDownLatch latch = new CountDownLatch(1);
        AtomicInteger callCount = new AtomicInteger(0);
        doAnswer(invocation -> {
            callCount.incrementAndGet();
            if (latch.await(5000, TimeUnit.SECONDS) == false) {
                throw new Exception("Timed out waiting for delete task queuing to complete");
            }
            return Collections.emptyList();
        }).when(blobContainer)
            .listBlobsByPrefixInSortedOrder(any(String.class), any(int.class), any(BlobContainer.BlobNameSortOrder.class));

        remoteClusterStateCleanupManager.start();
        remoteClusterStateCleanupManager.deleteStaleClusterMetadata("cluster-name", "cluster-uuid", RETAINED_MANIFESTS, 10);
        remoteClusterStateCleanupManager.deleteStaleClusterMetadata("cluster-name", "cluster-uuid", RETAINED_MANIFESTS, 10);

        latch.countDown();
        assertBusy(() -> assertEquals(1, callCount.get()));
    }

    public void testRemoteClusterStateCleanupSetting() {
        remoteClusterStateCleanupManager.start();
        // verify default value
        assertEquals(CLUSTER_STATE_CLEANUP_INTERVAL_DEFAULT, remoteClusterStateCleanupManager.getStaleFileCleanupInterval());

        // verify update interval
        int cleanupInterval = randomIntBetween(1, 10);
        Settings newSettings = Settings.builder().put("cluster.remote_store.state.cleanup_interval", cleanupInterval + "s").build();
        clusterSettings.applySettings(newSettings);
        assertEquals(cleanupInterval, remoteClusterStateCleanupManager.getStaleFileCleanupInterval().seconds());
    }

    public void testRemoteCleanupTaskScheduled() {
        AbstractAsyncTask cleanupTask = remoteClusterStateCleanupManager.getStaleFileDeletionTask();
        assertNull(cleanupTask);
        // now the task should be initialized
        remoteClusterStateCleanupManager.start();
        assertNotNull(remoteClusterStateCleanupManager.getStaleFileDeletionTask());
        assertTrue(remoteClusterStateCleanupManager.getStaleFileDeletionTask().mustReschedule());
        assertEquals(
            clusterSettings.get(REMOTE_CLUSTER_STATE_CLEANUP_INTERVAL_SETTING),
            remoteClusterStateCleanupManager.getStaleFileDeletionTask().getInterval()
        );
        assertTrue(remoteClusterStateCleanupManager.getStaleFileDeletionTask().isScheduled());
        assertFalse(remoteClusterStateCleanupManager.getStaleFileDeletionTask().isClosed());
    }

    public void testUpdateCleanupIntervalDoesNotRescheduleWhenTaskScheduled() {
        remoteClusterStateCleanupManager.start();

        assertTrue(remoteClusterStateCleanupManager.getStaleFileDeletionTask().isScheduled());

        TimeValue newInterval = TimeValue.timeValueMinutes(10);
        Settings newSettings = Settings.builder().put("cluster.remote_store.state.cleanup_interval", newInterval).build();
        clusterSettings.applySettings(newSettings);

        assertTrue(remoteClusterStateCleanupManager.getStaleFileDeletionTask().isScheduled());
        assertEquals(newInterval, remoteClusterStateCleanupManager.getStaleFileDeletionTask().getInterval());
    }

    public void testRemoteCleanupSkipsOnOnlyElectedClusterManager() {
        DiscoveryNodes nodes = mock(DiscoveryNodes.class);
        when(nodes.isLocalNodeElectedClusterManager()).thenReturn(false);
        when(clusterState.nodes()).thenReturn(nodes);
        RemoteClusterStateCleanupManager cleanUpManager = spy(remoteClusterStateCleanupManager);
        AtomicInteger callCount = new AtomicInteger(0);
        doAnswer(invocation -> callCount.incrementAndGet()).when(cleanUpManager)
            .deleteStaleClusterMetadata(any(), any(), anyInt(), anyLong());
        cleanUpManager.cleanUpStaleFiles();
        assertEquals(0, callCount.get());

        when(nodes.isLocalNodeElectedClusterManager()).thenReturn(true);
        when(clusterState.version()).thenReturn(randomLongBetween(11, 20));
        cleanUpManager.cleanUpStaleFiles();
        assertEquals(1, callCount.get());
    }

    public void testRemoteCleanupSkipsIfVersionIncrementLessThanThreshold() {
        DiscoveryNodes nodes = mock(DiscoveryNodes.class);
        long version = randomLongBetween(1, SKIP_CLEANUP_STATE_CHANGES);
        when(clusterApplierService.state()).thenReturn(clusterState);
        when(nodes.isLocalNodeElectedClusterManager()).thenReturn(true);
        when(clusterState.nodes()).thenReturn(nodes);
        when(clusterState.version()).thenReturn(version);

        RemoteClusterStateCleanupManager cleanUpManager = spy(remoteClusterStateCleanupManager);
        AtomicInteger callCount = new AtomicInteger(0);
        doAnswer(invocation -> callCount.incrementAndGet()).when(cleanUpManager)
            .deleteStaleClusterMetadata(any(), any(), anyInt(), anyLong());

        cleanUpManager.cleanUpStaleFiles();
        assertEquals(0, callCount.get());
    }

    public void testRemoteCleanupCallsDeleteIfVersionIncrementGreaterThanThreshold() {
        DiscoveryNodes nodes = mock(DiscoveryNodes.class);
        long version = randomLongBetween(SKIP_CLEANUP_STATE_CHANGES + 1, SKIP_CLEANUP_STATE_CHANGES + 10);
        when(clusterApplierService.state()).thenReturn(clusterState);
        when(nodes.isLocalNodeElectedClusterManager()).thenReturn(true);
        when(clusterState.nodes()).thenReturn(nodes);
        when(clusterState.version()).thenReturn(version);

        RemoteClusterStateCleanupManager cleanUpManager = spy(remoteClusterStateCleanupManager);
        AtomicInteger callCount = new AtomicInteger(0);
        doAnswer(invocation -> callCount.incrementAndGet()).when(cleanUpManager)
            .deleteStaleClusterMetadata(any(), any(), anyInt(), anyLong());

        // using spied cleanup manager so that stubbed deleteStaleClusterMetadata is called
        cleanUpManager.cleanUpStaleFiles();
        assertEquals(1, callCount.get());
    }

    public void testRemoteCleanupSchedulesEvenAfterFailure() {
        remoteClusterStateCleanupManager.start();
        RemoteClusterStateCleanupManager cleanUpManager = spy(remoteClusterStateCleanupManager);
        AtomicInteger callCount = new AtomicInteger(0);
        doAnswer(invocationOnMock -> {
            callCount.incrementAndGet();
            throw new RuntimeException("Test exception");
        }).when(cleanUpManager).cleanUpStaleFiles();
        AsyncStaleFileDeletion task = new AsyncStaleFileDeletion(cleanUpManager);
        assertTrue(task.isScheduled());
        task.run();
        // Task is still scheduled after the failure
        assertTrue(task.isScheduled());
        assertEquals(1, callCount.get());

        task.run();
        // Task is still scheduled after the failure
        assertTrue(task.isScheduled());
        assertEquals(2, callCount.get());
    }

    public void testRemoteClusterStateCleanupMaxBatchesSetting() {
        remoteClusterStateCleanupManager.start();

        assertEquals(
            RemoteClusterStateCleanupManager.MANIFEST_CLEANUP_MAX_BATCHES_DEFAULT,
            clusterSettings.get(RemoteClusterStateCleanupManager.REMOTE_CLUSTER_STATE_CLEANUP_MAX_BATCHES_SETTING).intValue()
        );

        int maxBatches = randomIntBetween(10, 500);
        Settings newSettings = Settings.builder().put("cluster.remote_store.state.cleanup.max_batches", maxBatches).build();
        clusterSettings.applySettings(newSettings);
        assertEquals(
            maxBatches,
            clusterSettings.get(RemoteClusterStateCleanupManager.REMOTE_CLUSTER_STATE_CLEANUP_MAX_BATCHES_SETTING).intValue()
        );
    }

    public void testBatchSizeSettingUpdate() {
        remoteClusterStateCleanupManager.start();

        assertEquals(MANIFEST_CLEANUP_BATCH_SIZE_DEFAULT, clusterSettings.get(REMOTE_CLUSTER_STATE_CLEANUP_BATCH_SIZE_SETTING).intValue());

        int newBatchSize = randomIntBetween(100, 5000);
        Settings newSettings = Settings.builder().put(REMOTE_CLUSTER_STATE_CLEANUP_BATCH_SIZE_SETTING.getKey(), newBatchSize).build();
        clusterSettings.applySettings(newSettings);

        assertEquals(newBatchSize, clusterSettings.get(REMOTE_CLUSTER_STATE_CLEANUP_BATCH_SIZE_SETTING).intValue());
    }

    public void testMaxBatchesSettingUpdate() {
        remoteClusterStateCleanupManager.start();

        assertEquals(
            MANIFEST_CLEANUP_MAX_BATCHES_DEFAULT,
            clusterSettings.get(REMOTE_CLUSTER_STATE_CLEANUP_MAX_BATCHES_SETTING).intValue()
        );

        int newMaxBatches = randomIntBetween(10, 500);
        Settings newSettings = Settings.builder().put(REMOTE_CLUSTER_STATE_CLEANUP_MAX_BATCHES_SETTING.getKey(), newMaxBatches).build();
        clusterSettings.applySettings(newSettings);

        assertEquals(newMaxBatches, clusterSettings.get(REMOTE_CLUSTER_STATE_CLEANUP_MAX_BATCHES_SETTING).intValue());
    }

    public void testRetainedReferencesFollowChangesInTheManifestList() throws IOException {
        remoteClusterStateCleanupManager.start();
        var retained = new RemoteClusterStateCleanupManager.RetainedReferences();
        ClusterMetadataManifest manifest = mock(ClusterMetadataManifest.class);
        when(remoteManifestManager.fetchRemoteClusterMetadataManifest(anyString(), anyString(), anyString())).thenReturn(manifest);
        var first = List.<BlobMetadata>of(new PlainBlobMetadata("first", 4L));
        var same = List.<BlobMetadata>of(new PlainBlobMetadata("first", 4L));
        var next = List.<BlobMetadata>of(new PlainBlobMetadata("second", 4L));
        for (var active : List.of(first, same, next)) {
            remoteClusterStateCleanupManager.deleteClusterMetadata("cluster", "uuid", active, List.of(), retained);
        }
        verify(remoteManifestManager).fetchRemoteClusterMetadataManifest("cluster", "uuid", "first");
        verify(remoteManifestManager).fetchRemoteClusterMetadataManifest("cluster", "uuid", "second");
    }

    public void testBatchedDeletionWithSingleBatch() throws Exception {
        String clusterName = "test-cluster";
        String clusterUUID = "test-uuid";
        int manifestsToRetain = RETAINED_MANIFESTS;

        List<BlobMetadata> manifests = new ArrayList<>();
        for (int i = 0; i < 15; i++) {
            manifests.add(new PlainBlobMetadata("manifest" + i + ".dat", 1L));
        }

        when(remoteManifestManager.getManifestFolderPath(eq(clusterName), eq(clusterUUID))).thenReturn(
            new BlobPath().add(encodeString(clusterName)).add(CLUSTER_STATE_PATH_TOKEN).add(clusterUUID).add(MANIFEST)
        );

        RemoteClusterStateCleanupManager cleanUpManager = spy(remoteClusterStateCleanupManager);
        BlobStoreTransferService mockTransferService = mock(BlobStoreTransferService.class);
        when(mockTransferService.listAllInSortedOrder(any(), eq(MANIFEST), anyInt())).thenReturn(
            manifests,
            manifests.subList(0, manifestsToRetain)
        );

        CountDownLatch latch = new CountDownLatch(1);
        doAnswer(invocation -> {
            latch.countDown();
            return null;
        }).when(cleanUpManager).deleteClusterMetadata(anyString(), anyString(), any(), any(), any());

        doAnswer(invocation -> mockTransferService).when(cleanUpManager).getBlobStoreTransferService();

        cleanUpManager.start();
        cleanUpManager.deleteStaleClusterMetadata(clusterName, clusterUUID, manifestsToRetain, 10);

        assertTrue(latch.await(5, TimeUnit.SECONDS));

        verify(cleanUpManager, times(1)).deleteClusterMetadata(
            eq(clusterName),
            eq(clusterUUID),
            eq(manifests.subList(0, manifestsToRetain)),
            eq(manifests.subList(manifestsToRetain, manifests.size())),
            any()
        );
        assertBusy(() -> assertEquals(10L, cleanUpManager.getLastCleanupAttemptStateVersion()));
        verify(mockTransferService, times(1)).listAllInSortedOrder(any(), eq(MANIFEST), anyInt());
    }

    public void testBatchedDeletionWithMultipleBatches() throws Exception {
        String clusterName = "test-cluster";
        String clusterUUID = "test-uuid";
        int manifestsToRetain = RETAINED_MANIFESTS;
        int batchSize = 50;
        int maxBatches = 3;

        Settings newSettings = Settings.builder()
            .put(REMOTE_CLUSTER_STATE_CLEANUP_BATCH_SIZE_SETTING.getKey(), batchSize)
            .put(REMOTE_CLUSTER_STATE_CLEANUP_MAX_BATCHES_SETTING.getKey(), maxBatches)
            .build();
        clusterSettings.applySettings(newSettings);

        when(remoteManifestManager.getManifestFolderPath(eq(clusterName), eq(clusterUUID))).thenReturn(
            new BlobPath().add(encodeString(clusterName)).add(CLUSTER_STATE_PATH_TOKEN).add(clusterUUID).add(MANIFEST)
        );

        RemoteClusterStateCleanupManager cleanUpManager = spy(remoteClusterStateCleanupManager);
        BlobStoreTransferService mockTransferService = mock(BlobStoreTransferService.class);

        List<BlobMetadata> batch1 = new ArrayList<>();
        List<BlobMetadata> batch2 = new ArrayList<>();
        List<BlobMetadata> batch3 = new ArrayList<>();

        for (int i = 0; i < batchSize; i++) {
            batch1.add(new PlainBlobMetadata("manifest" + i + ".dat", 1L));
            batch2.add(new PlainBlobMetadata("manifest" + (i + batchSize) + ".dat", 1L));
            batch3.add(new PlainBlobMetadata("manifest" + (i + 2 * batchSize) + ".dat", 1L));
        }

        when(mockTransferService.listAllInSortedOrder(any(), eq(MANIFEST), eq(batchSize))).thenReturn(batch1, batch2, batch3);

        CountDownLatch latch = new CountDownLatch(maxBatches);
        doAnswer(invocation -> {
            latch.countDown();
            return null;
        }).when(cleanUpManager).deleteClusterMetadata(anyString(), anyString(), any(), any(), any());

        doAnswer(invocation -> mockTransferService).when(cleanUpManager).getBlobStoreTransferService();

        cleanUpManager.start();
        cleanUpManager.deleteStaleClusterMetadata(clusterName, clusterUUID, manifestsToRetain, 10);

        assertTrue(latch.await(5, TimeUnit.SECONDS));

        verify(cleanUpManager, times(1)).deleteClusterMetadata(
            eq(clusterName),
            eq(clusterUUID),
            eq(batch1.subList(0, manifestsToRetain)),
            eq(batch1.subList(manifestsToRetain, batch1.size())),
            any()
        );
        verify(cleanUpManager, times(1)).deleteClusterMetadata(
            eq(clusterName),
            eq(clusterUUID),
            eq(batch2.subList(0, manifestsToRetain)),
            eq(batch2.subList(manifestsToRetain, batch2.size())),
            any()
        );
        verify(cleanUpManager, times(1)).deleteClusterMetadata(
            eq(clusterName),
            eq(clusterUUID),
            eq(batch3.subList(0, manifestsToRetain)),
            eq(batch3.subList(manifestsToRetain, batch3.size())),
            any()
        );
    }

    public void testBatchedDeletionStopsWhenManifestsLessThanRetained() throws Exception {
        String clusterName = "test-cluster";
        String clusterUUID = "test-uuid";
        int manifestsToRetain = RETAINED_MANIFESTS;

        List<BlobMetadata> manifests = new ArrayList<>();
        for (int i = 0; i < manifestsToRetain - 2; i++) {
            manifests.add(new PlainBlobMetadata("manifest" + i + ".dat", 1L));
        }

        when(remoteManifestManager.getManifestFolderPath(eq(clusterName), eq(clusterUUID))).thenReturn(
            new BlobPath().add(encodeString(clusterName)).add(CLUSTER_STATE_PATH_TOKEN).add(clusterUUID).add(MANIFEST)
        );

        RemoteClusterStateCleanupManager cleanUpManager = spy(remoteClusterStateCleanupManager);
        BlobStoreTransferService mockTransferService = mock(BlobStoreTransferService.class);
        when(mockTransferService.listAllInSortedOrder(any(), eq(MANIFEST), anyInt())).thenReturn(manifests);

        CountDownLatch completionLatch = new CountDownLatch(1);
        doAnswer(invocation -> {
            fail("deleteClusterMetadata should not be called when manifests < retained");
            return null;
        }).when(cleanUpManager).deleteClusterMetadata(anyString(), anyString(), any(), any(), any());

        doAnswer(invocation -> mockTransferService).when(cleanUpManager).getBlobStoreTransferService();

        threadPool.executor(ThreadPool.Names.REMOTE_PURGE).execute(() -> {
            try {
                cleanUpManager.deleteStaleClusterMetadata(clusterName, clusterUUID, manifestsToRetain, 10);
            } finally {
                completionLatch.countDown();
            }
        });

        cleanUpManager.start();

        assertTrue(completionLatch.await(5, TimeUnit.SECONDS));

        verify(cleanUpManager, times(0)).deleteClusterMetadata(anyString(), anyString(), any(), any(), any());
    }

    public void testBatchedDeletionExhaustsMaxBatches() throws Exception {
        String clusterName = "test-cluster";
        String clusterUUID = "test-uuid";
        int manifestsToRetain = RETAINED_MANIFESTS;
        int batchSize = 20;
        int maxBatches = 2;

        Settings newSettings = Settings.builder()
            .put(REMOTE_CLUSTER_STATE_CLEANUP_BATCH_SIZE_SETTING.getKey(), batchSize)
            .put(REMOTE_CLUSTER_STATE_CLEANUP_MAX_BATCHES_SETTING.getKey(), maxBatches)
            .build();
        clusterSettings.applySettings(newSettings);

        when(remoteManifestManager.getManifestFolderPath(eq(clusterName), eq(clusterUUID))).thenReturn(
            new BlobPath().add(encodeString(clusterName)).add(CLUSTER_STATE_PATH_TOKEN).add(clusterUUID).add(MANIFEST)
        );

        RemoteClusterStateCleanupManager cleanUpManager = spy(remoteClusterStateCleanupManager);
        BlobStoreTransferService mockTransferService = mock(BlobStoreTransferService.class);

        List<BlobMetadata> batch = new ArrayList<>();
        for (int i = 0; i < batchSize; i++) {
            batch.add(new PlainBlobMetadata("manifest" + i + ".dat", 1L));
        }

        when(mockTransferService.listAllInSortedOrder(any(), eq(MANIFEST), eq(batchSize))).thenReturn(batch);

        CountDownLatch latch = new CountDownLatch(maxBatches);
        doAnswer(invocation -> {
            latch.countDown();
            return null;
        }).when(cleanUpManager).deleteClusterMetadata(anyString(), anyString(), any(), any(), any());

        doAnswer(invocation -> mockTransferService).when(cleanUpManager).getBlobStoreTransferService();

        cleanUpManager.start();
        long previousVersion = cleanUpManager.getLastCleanupAttemptStateVersion();
        cleanUpManager.deleteStaleClusterMetadata(clusterName, clusterUUID, manifestsToRetain, 10);

        assertTrue(latch.await(5, TimeUnit.SECONDS));

        assertBusy(() -> assertFalse(cleanUpManager.isDeleteStaleMetadataRunning().get()));
        assertEquals(previousVersion, cleanUpManager.getLastCleanupAttemptStateVersion());

        verify(cleanUpManager, times(maxBatches)).deleteClusterMetadata(
            eq(clusterName),
            eq(clusterUUID),
            eq(batch.subList(0, manifestsToRetain)),
            eq(batch.subList(manifestsToRetain, batch.size())),
            any()
        );
    }

    public void testBatchedDeletionWithOneNewManifest() throws Exception {
        String clusterName = "test-cluster";
        String clusterUUID = "test-uuid";
        int manifestsToRetain = RETAINED_MANIFESTS;
        int batchSize = 100;

        Settings newSettings = Settings.builder().put(REMOTE_CLUSTER_STATE_CLEANUP_BATCH_SIZE_SETTING.getKey(), batchSize).build();
        clusterSettings.applySettings(newSettings);

        List<BlobMetadata> batch1 = new ArrayList<>();
        List<BlobMetadata> batch2 = new ArrayList<>();
        for (int i = 100; i >= 1; i--) {
            batch1.add(new PlainBlobMetadata("manifest-" + i + ".dat", 1L));
        }
        for (int i = 101; i >= 91; i--) {
            batch2.add(new PlainBlobMetadata("manifest-" + i + ".dat", 1L));
        }

        when(remoteManifestManager.getManifestFolderPath(eq(clusterName), eq(clusterUUID))).thenReturn(
            new BlobPath().add(encodeString(clusterName)).add(CLUSTER_STATE_PATH_TOKEN).add(clusterUUID).add(MANIFEST)
        );

        RemoteClusterStateCleanupManager cleanUpManager = spy(remoteClusterStateCleanupManager);
        BlobStoreTransferService mockTransferService = mock(BlobStoreTransferService.class);
        when(mockTransferService.listAllInSortedOrder(any(), eq(MANIFEST), eq(batchSize))).thenReturn(
            batch1,
            batch2,
            batch2.subList(1, batch2.size())
        );

        doAnswer(invocation -> mockTransferService).when(cleanUpManager).getBlobStoreTransferService();

        CountDownLatch latch = new CountDownLatch(2);
        doAnswer(invocation -> {
            latch.countDown();
            return null;
        }).when(cleanUpManager).deleteClusterMetadata(anyString(), anyString(), any(), any(), any());

        cleanUpManager.start();
        cleanUpManager.deleteStaleClusterMetadata(clusterName, clusterUUID, manifestsToRetain, 20);

        assertTrue(latch.await(5, TimeUnit.SECONDS));

        verify(cleanUpManager, times(1)).deleteClusterMetadata(
            eq(clusterName),
            eq(clusterUUID),
            eq(batch1.subList(0, manifestsToRetain)),
            eq(batch1.subList(manifestsToRetain, batch1.size())),
            any()
        );

        verify(cleanUpManager, times(1)).deleteClusterMetadata(
            anyString(),
            anyString(),
            eq(batch2.subList(0, manifestsToRetain)),
            eq(batch2.subList(manifestsToRetain, batch2.size())),
            any()
        );
    }

    public void testLastCleanupAttemptStateVersionNotUpdatedOnFailure() throws Exception {
        when(nodes.isLocalNodeElectedClusterManager()).thenReturn(true);
        when(clusterState.version()).thenReturn(20L);

        RemoteClusterStateCleanupManager spyManager = spy(remoteClusterStateCleanupManager);
        doThrow(new IOException("Test failure")).when(spyManager).deleteClusterMetadata(any(), any(), any(), any(), any());

        assertEquals(0L, spyManager.getLastCleanupAttemptStateVersion());
        spyManager.cleanUpStaleFiles();
        assertEquals(0L, spyManager.getLastCleanupAttemptStateVersion());
    }

    public void testLastCleanupAttemptStateVersionUpdatedOnlyAfterCompletion() throws Exception {
        String clusterName = "test-cluster";
        String clusterUUID = "test-uuid";
        long stateVersion = 20L;

        List<BlobMetadata> manifests = new ArrayList<>();
        for (int i = 0; i < 15; i++) {
            manifests.add(new PlainBlobMetadata("manifest" + i + ".dat", 1L));
        }

        when(remoteManifestManager.getManifestFolderPath(eq(clusterName), eq(clusterUUID))).thenReturn(new BlobPath().add("test"));

        RemoteClusterStateCleanupManager spyManager = spy(remoteClusterStateCleanupManager);
        BlobStoreTransferService mockTransferService = mock(BlobStoreTransferService.class);
        when(mockTransferService.listAllInSortedOrder(any(), eq(MANIFEST), anyInt())).thenReturn(
            manifests,
            manifests.subList(0, RETAINED_MANIFESTS)
        );

        when(spyManager.getBlobStoreTransferService()).thenReturn(mockTransferService);

        CountDownLatch latch = new CountDownLatch(1);
        doAnswer(invocation -> {
            assertEquals(0L, spyManager.getLastCleanupAttemptStateVersion());
            latch.countDown();
            return null;
        }).when(spyManager).deleteClusterMetadata(any(), any(), any(), any(), any());

        assertEquals(0L, spyManager.getLastCleanupAttemptStateVersion());
        spyManager.start();
        spyManager.deleteStaleClusterMetadata(clusterName, clusterUUID, RETAINED_MANIFESTS, stateVersion);

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertBusy(() -> assertEquals(stateVersion, spyManager.getLastCleanupAttemptStateVersion()));
    }

    public void testBatchSizeValidation() {
        int invalidBatchSize = randomIntBetween(1, RETAINED_MANIFESTS);
        Settings invalidSettings = Settings.builder()
            .put(REMOTE_CLUSTER_STATE_CLEANUP_BATCH_SIZE_SETTING.getKey(), invalidBatchSize)
            .build();

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> { clusterSettings.applySettings(invalidSettings); }
        );

        assertTrue(exception.getCause().getMessage().contains("Cleanup Batch Size should be greater than [" + RETAINED_MANIFESTS + "]"));
    }
}
