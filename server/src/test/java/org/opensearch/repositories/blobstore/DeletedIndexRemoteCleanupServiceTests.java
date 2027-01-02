/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.repositories.blobstore;

import org.apache.lucene.tests.util.LuceneTestCase;
import org.opensearch.Version;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.blobstore.BlobContainer;
import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.BlobStore;
import org.opensearch.common.blobstore.fs.FsBlobStore;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.compress.CompressorRegistry;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.indices.RemoteStoreSettings;
import org.opensearch.node.Node;
import org.opensearch.node.remotestore.RemoteStoreNodeAttribute;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.containsString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@LuceneTestCase.SuppressFileSystems("ExtrasFS") // extra files would be listed as unreadable markers
public class DeletedIndexRemoteCleanupServiceTests extends OpenSearchTestCase {

    private static final String SEGMENT_REPO = "segment-repo";
    private static final String TRANSLOG_REPO = "translog-repo";
    private static final String CLUSTER = "test-cluster";
    private static final long NOW = 1_700_000_000_000L;

    private ThreadPool threadPool;
    private BlobStore blobStore;
    private RepositoriesService repositoriesService;
    private BlobStoreRepository segmentRepository;
    private final AtomicLong clock = new AtomicLong(NOW);
    private final AtomicReference<ClusterState> clusterState = new AtomicReference<>();

    @Before
    public void setUpService() throws IOException {
        threadPool = new TestThreadPool(getTestName());
        blobStore = new FsBlobStore(4096, createTempDir(), false);
        segmentRepository = mock(BlobStoreRepository.class);
        when(segmentRepository.basePath()).thenReturn(BlobPath.cleanPath());
        when(segmentRepository.blobStore()).thenReturn(blobStore);
        when(segmentRepository.getCompressor()).thenReturn(CompressorRegistry.none());
        repositoriesService = mock(RepositoriesService.class);
        when(repositoriesService.repository(SEGMENT_REPO)).thenReturn(segmentRepository);
        clusterState.set(state());
    }

    @After
    public void tearDownService() throws IOException {
        blobStore.close();
        terminate(threadPool);
        // RemoteStoreSettings keeps the pinned timestamps flag in a static; reset it for the next test
        new RemoteStoreSettings(Settings.EMPTY, new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS));
    }

    public void testMarkerRoundTrip() throws IOException {
        final IndexMetadata indexMetadata = remoteIndex("remote-index", "uuid-1", 7);
        final DeletedIndexMarker marker = new DeletedIndexMarker(CLUSTER, NOW, 30_000, false, indexMetadata);
        final BlobContainer container = DeletedIndexRemoteCleanupService.markerContainer(segmentRepository, CLUSTER);

        DeletedIndexMarker.FORMAT.write(marker, container, marker.indexUUID(), CompressorRegistry.none());
        final DeletedIndexMarker read = DeletedIndexMarker.FORMAT.read(container, "uuid-1", NamedXContentRegistry.EMPTY);

        assertEquals(CLUSTER, read.clusterName());
        assertEquals(NOW, read.deleteTime());
        assertEquals(NOW + 30_000, read.latestDeleteTime());
        assertFalse(read.deleteTimeEstimated());
        assertEquals("remote-index", read.indexName());
        assertEquals("uuid-1", read.indexUUID());
        assertEquals(2, read.shardCount());
        assertEquals(7, read.lastPrimaryTerm());
        assertEquals(indexMetadata.getCreationDate(), read.indexCreationTime());
        assertEquals(SEGMENT_REPO, read.segmentRepository());
        assertEquals(TRANSLOG_REPO, read.translogRepository());
        assertEquals(
            BlobPath.cleanPath().add(DeletedIndexMarker.MARKER_DIRECTORY).add(CLUSTER).buildAsString(),
            container.path().buildAsString()
        );
    }

    public void testSettingsAreDynamic() {
        final ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        final ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.getSettings()).thenReturn(Settings.EMPTY);
        when(clusterService.getClusterSettings()).thenReturn(clusterSettings);
        final DeletedIndexRemoteCleanupService service = new DeletedIndexRemoteCleanupService(
            clusterService,
            repositoriesService,
            threadPool,
            NamedXContentRegistry.EMPTY
        );
        assertFalse(service.isEnabled());

        clusterSettings.applySettings(
            Settings.builder()
                .put(DeletedIndexRemoteCleanupService.ENABLED_SETTING.getKey(), true)
                .put(DeletedIndexRemoteCleanupService.GRACE_PERIOD_SETTING.getKey(), TimeValue.timeValueMinutes(5))
                .build()
        );
        assertTrue(service.isEnabled());
    }

    public void testWritesMarkerOnlyForRemoteStoreIndex() throws Exception {
        final DeletedIndexRemoteCleanupService service = service(true, true);
        final IndexMetadata remote = remoteIndex("remote-index", "uuid-remote", 1);
        final IndexMetadata local = IndexMetadata.builder("local-index")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_INDEX_UUID, "uuid-local")
            )
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        final ClusterState state = state(remote, local);

        writeMarkers(service, state, remote, local);

        final List<DeletedIndexMarker> markers = service.listMarkers(CLUSTER);
        assertEquals(1, markers.size());
        assertEquals("uuid-remote", markers.get(0).indexUUID());
        assertEquals(NOW, markers.get(0).deleteTime());
        assertEquals(NOW + TimeValue.timeValueSeconds(30).millis(), markers.get(0).latestDeleteTime());
        assertEquals("uuid-remote", service.readMarker(CLUSTER, "uuid-remote").orElseThrow().indexUUID());
    }

    public void testNoMarkerWhenFeatureOrPinnedTimestampsDisabled() throws Exception {
        final IndexMetadata remote = remoteIndex("remote-index", "uuid-remote", 1);
        final ClusterState state = state(remote);

        writeMarkers(service(false, true), state, remote);
        assertTrue(service(true, true).listMarkers(CLUSTER).isEmpty());

        writeMarkers(service(true, false), state, remote);
        assertTrue(service(true, true).listMarkers(CLUSTER).isEmpty());
    }

    public void testMarkerWriteFailureFailsTheDelete() {
        final BlobStore failingStore = mock(BlobStore.class);
        when(failingStore.blobContainer(any())).thenThrow(new IllegalStateException("storage unavailable"));
        when(segmentRepository.blobStore()).thenReturn(failingStore);
        final DeletedIndexRemoteCleanupService service = service(true, true);
        final IndexMetadata remote = remoteIndex("remote-index", "uuid-remote", 1);

        final ExecutionException e = expectThrows(ExecutionException.class, () -> writeMarkers(service, state(remote), remote));
        assertThat(e.getCause().getMessage(), containsString("storage unavailable"));
    }

    private void writeMarkers(DeletedIndexRemoteCleanupService service, ClusterState state, IndexMetadata... indices) throws Exception {
        final PlainActionFuture<Void> future = PlainActionFuture.newFuture();
        service.writeMarkersBeforeDelete(
            state,
            Arrays.stream(indices).map(IndexMetadata::getIndex).toList(),
            TimeValue.timeValueSeconds(30),
            future
        );
        future.get(10, TimeUnit.SECONDS);
    }

    private DeletedIndexRemoteCleanupService service(boolean enabled, boolean pinnedTimestampsEnabled) {
        final Settings settings = Settings.builder()
            .put(DeletedIndexRemoteCleanupService.ENABLED_SETTING.getKey(), enabled)
            .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_ENABLED.getKey(), pinnedTimestampsEnabled)
            .put(Node.NODE_ATTRIBUTES.getKey() + RemoteStoreNodeAttribute.REMOTE_STORE_SEGMENT_REPOSITORY_NAME_ATTRIBUTE_KEY, SEGMENT_REPO)
            .build();
        final ClusterSettings clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        final ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.getSettings()).thenReturn(settings);
        when(clusterService.getClusterSettings()).thenReturn(clusterSettings);
        when(clusterService.state()).thenAnswer(invocation -> clusterState.get());
        // sets the static pinned timestamps flag read by the service
        new RemoteStoreSettings(settings, clusterSettings);
        return new DeletedIndexRemoteCleanupService(
            clusterService,
            repositoriesService,
            threadPool,
            NamedXContentRegistry.EMPTY,
            clock::get
        );
    }

    private static ClusterState state(IndexMetadata... indices) {
        final Metadata.Builder metadata = Metadata.builder();
        for (IndexMetadata indexMetadata : indices) {
            metadata.put(indexMetadata, false);
        }
        final DiscoveryNode node = new DiscoveryNode("node", buildNewFakeTransportAddress(), Version.CURRENT);
        return ClusterState.builder(new ClusterName(CLUSTER))
            .nodes(DiscoveryNodes.builder().add(node).localNodeId("node").clusterManagerNodeId("node"))
            .metadata(metadata)
            .build();
    }

    static IndexMetadata remoteIndex(String name, String uuid, long primaryTerm) {
        return IndexMetadata.builder(name)
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_INDEX_UUID, uuid)
                    .put(IndexMetadata.SETTING_REMOTE_STORE_ENABLED, true)
                    .put(IndexMetadata.SETTING_REMOTE_SEGMENT_STORE_REPOSITORY, SEGMENT_REPO)
                    .put(IndexMetadata.SETTING_REMOTE_TRANSLOG_STORE_REPOSITORY, TRANSLOG_REPO)
            )
            .numberOfShards(2)
            .numberOfReplicas(0)
            .creationDate(NOW - 3_600_000)
            .primaryTerm(0, 1)
            .primaryTerm(1, primaryTerm)
            .build();
    }
}
