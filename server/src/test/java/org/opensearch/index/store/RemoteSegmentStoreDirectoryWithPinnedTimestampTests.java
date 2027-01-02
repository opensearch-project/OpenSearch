/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.store;

import org.opensearch.common.blobstore.BlobContainer;
import org.opensearch.common.blobstore.BlobMetadata;
import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.BlobStore;
import org.opensearch.common.blobstore.support.PlainBlobMetadata;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.remote.RemoteStoreEnums.PathType;
import org.opensearch.index.remote.RemoteStorePathStrategy;
import org.opensearch.indices.RemoteStoreSettings;
import org.opensearch.node.Node;
import org.opensearch.node.remotestore.RemoteStoreNodeAttribute;
import org.opensearch.node.remotestore.RemoteStorePinnedTimestampService;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.repositories.blobstore.BlobStoreRepository;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import org.mockito.Mockito;

import static org.opensearch.indices.RemoteStoreSettings.CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_ENABLED;
import static org.hamcrest.CoreMatchers.is;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyBoolean;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class RemoteSegmentStoreDirectoryWithPinnedTimestampTests extends RemoteSegmentStoreDirectoryTests {

    Runnable updatePinnedTimstampTask;
    BlobContainer blobContainer;
    RemoteStorePinnedTimestampService remoteStorePinnedTimestampServiceSpy;

    @Before
    public void setupPinnedTimestamp() throws IOException {
        RemoteStoreSettings remoteStoreSettings = new RemoteStoreSettings(
            Settings.builder().put(CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_ENABLED.getKey(), true).build(),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );

        Supplier<RepositoriesService> repositoriesServiceSupplier = mock(Supplier.class);
        Settings settings = Settings.builder()
            .put(Node.NODE_ATTRIBUTES.getKey() + RemoteStoreNodeAttribute.REMOTE_STORE_SEGMENT_REPOSITORY_NAME_ATTRIBUTE_KEY, "remote-repo")
            .build();
        RepositoriesService repositoriesService = mock(RepositoriesService.class);
        when(repositoriesServiceSupplier.get()).thenReturn(repositoriesService);
        BlobStoreRepository blobStoreRepository = mock(BlobStoreRepository.class);
        when(repositoriesService.repository("remote-repo")).thenReturn(blobStoreRepository);

        when(threadPool.schedule(any(), any(), any())).then(invocationOnMock -> {
            updatePinnedTimstampTask = invocationOnMock.getArgument(0);
            updatePinnedTimstampTask.run();
            return null;
        }).then(subsequentInvocationsOnMock -> null);

        RemoteStorePinnedTimestampService remoteStorePinnedTimestampService = new RemoteStorePinnedTimestampService(
            repositoriesServiceSupplier,
            settings,
            threadPool,
            clusterService
        );
        remoteStorePinnedTimestampServiceSpy = Mockito.spy(remoteStorePinnedTimestampService);

        BlobStore blobStore = mock(BlobStore.class);
        when(blobStoreRepository.blobStore()).thenReturn(blobStore);
        when(blobStoreRepository.basePath()).thenReturn(new BlobPath());
        blobContainer = mock(BlobContainer.class);
        when(blobStore.blobContainer(any())).thenReturn(blobContainer);

        when(blobContainer.listBlobs()).thenReturn(new HashMap<>());

        remoteStorePinnedTimestampServiceSpy.start();

        metadataWithOlderTimestamp();
    }

    private void metadataWithOlderTimestamp() {
        metadataFilename = RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilename(
            12,
            23,
            34,
            1,
            1,
            "node-1",
            System.currentTimeMillis() - 300000
        );
        metadataFilename2 = RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilename(
            12,
            13,
            34,
            1,
            1,
            "node-1",
            System.currentTimeMillis() - 400000
        );
        metadataFilename3 = RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilename(
            10,
            38,
            34,
            1,
            1,
            "node-1",
            System.currentTimeMillis() - 500000
        );
        metadataFilename4 = RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilename(
            10,
            36,
            34,
            1,
            1,
            "node-1",
            System.currentTimeMillis() - 600000
        );
    }

    public void testDeleteStaleCommitsNoPinnedTimestampMdFilesLatest() throws Exception {
        metadataFilename = RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilename(
            12,
            23,
            34,
            1,
            1,
            "node-1",
            System.currentTimeMillis()
        );
        metadataFilename2 = RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilename(
            12,
            13,
            34,
            1,
            1,
            "node-1",
            System.currentTimeMillis()
        );
        metadataFilename3 = RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilename(
            10,
            38,
            34,
            1,
            1,
            "node-1",
            System.currentTimeMillis()
        );

        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                eq(RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX),
                anyInt()
            )
        ).thenReturn(List.of(metadataFilename, metadataFilename2, metadataFilename3));

        populateMetadata();
        remoteSegmentStoreDirectory.init();

        // populateMetadata() adds stub to return 3 metadata files
        // We are passing lastNMetadataFilesToKeep=2 here so that oldest 1 metadata file will be deleted
        // But as the oldest metadata file's timestamp is within time threshold since last successful fetch,
        // GC will skip deleting any data or metadata files.
        remoteSegmentStoreDirectory.deleteStaleSegmentsAsync(2);

        assertBusy(() -> assertThat(remoteSegmentStoreDirectory.canDeleteStaleCommits.get(), is(true)));
        verify(remoteDataDirectory, times(0)).deleteFile(anyString());
        verify(remoteMetadataDirectory, times(0)).deleteFile(anyString());
    }

    public void testDeleteStaleCommitsPinnedTimestampMdFile() throws Exception {
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                eq(RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX),
                anyInt()
            )
        ).thenReturn(List.of(metadataFilename, metadataFilename2, metadataFilename3));

        long pinnedTimestampMatchingMetadataFilename2 = RemoteSegmentStoreDirectory.MetadataFilenameUtils.getTimestamp(metadataFilename2)
            + 10;
        String blobName = "snapshot1__" + pinnedTimestampMatchingMetadataFilename2;
        when(blobContainer.listBlobs()).thenReturn(Map.of(blobName, new PlainBlobMetadata(blobName, 100)));

        final Map<String, Map<String, String>> metadataFilenameContentMapping = populateMetadata();
        final Set<String> filesToBeDeleted = metadataFilenameContentMapping.get(metadataFilename3)
            .values()
            .stream()
            .map(metadata -> metadata.split(RemoteSegmentStoreDirectory.UploadedSegmentMetadata.SEPARATOR)[1])
            .collect(Collectors.toSet());

        updatePinnedTimstampTask.run();

        remoteSegmentStoreDirectory.init();

        // popluateMetadata() adds stub to return 3 metadata files
        // We are passing lastNMetadataFilesToKeep=2 here so that oldest 1 metadata file will be deleted
        remoteSegmentStoreDirectory.deleteStaleSegmentsAsync(1);

        // Verify batch deletion was called with the list of files (order-independent)
        assertBusy(() -> {
            verify(remoteDataDirectory).deleteFiles(
                org.mockito.ArgumentMatchers.argThat(files -> files != null && new HashSet<>(files).equals(filesToBeDeleted))
            );
        });

        assertBusy(() -> assertThat(remoteSegmentStoreDirectory.canDeleteStaleCommits.get(), is(true)));
        verify(remoteMetadataDirectory).deleteFile(metadataFilename3);
        verify(remoteMetadataDirectory, times(0)).deleteFile(metadataFilename2);
    }

    public void testDeleteStaleSegmentsBatchesDeletions_cache() throws Exception {
        Map<String, Map<String, String>> metadataFilenameContentMapping = populateMetadata();
        remoteSegmentStoreDirectory.init();

        // Collect expected files to be deleted
        Set<String> expectedFilesToDelete = metadataFilenameContentMapping.get(metadataFilename2)
            .values()
            .stream()
            .map(metadata -> metadata.split(RemoteSegmentStoreDirectory.UploadedSegmentMetadata.SEPARATOR)[1])
            .collect(Collectors.toSet());

        // Execute deletion
        remoteSegmentStoreDirectory.deleteStaleSegmentsAsync(0);

        // Verify that deleteFiles was called with the batch of files (order-independent)
        assertBusy(() -> {
            verify(remoteDataDirectory).deleteFiles(argThat(files -> files != null && new HashSet<>(files).equals(expectedFilesToDelete)));
            assertThat(remoteSegmentStoreDirectory.canDeleteStaleCommits.get(), is(true));
        });

        // Verify metadata file was deleted
        verify(remoteMetadataDirectory).deleteFile(metadataFilename2);
    }

    /** The conflict is on another listing page, and with a limit of one name, after the in-memory list is full. */
    public void testDeletedIndexCleanupStopsOnWriterConflictBeforeAnyDelete() throws IOException {
        for (long planBytesLimit : new long[] { Long.MAX_VALUE, 1 }) {
            final FakeRemoteSegmentStore expected = randomFakeStore(randomIntBetween(20, 80), 0);
            expected.addFileOfOtherWriter(randomIntBetween(0, expected.params.size() - 11));
            final FakeRemoteSegmentStore before = expected.copy();
            final FakeRemoteSegmentStore actual = expected.copy();
            actual.maxPageSize = 1;
            final String expectedFailure = failure(() -> expected.directory().deleteStaleSegments(0));
            assertNotNull(expectedFailure);
            assertEquals(expectedFailure, failure(() -> actual.directory().deleteStaleSegmentsOfDeletedIndex(planBytesLimit)));
            assertSameRemoteState(before, actual);
            assertEquals(1, actual.pagedListings);
        }
    }

    /** With the newest file pinned by the last fetch of pinned timestamps and the second one locked, the older files are deleted. */
    public void testDeletedIndexCleanupWithProtectedNewestFilesDeletesSameAsFullList() throws IOException {
        final FakeRemoteSegmentStore expected = randomFakeStore(7, 0);
        expected.locks.clear();
        expected.locks.add(new ArrayList<>(expected.metadata.keySet()).get(1));
        final FakeRemoteSegmentStore actual = expected.copy();
        actual.maxPageSize = 3;
        expected.directory().deleteStaleSegments(0);
        assertTrue(actual.directory().deleteStaleSegmentsOfDeletedIndex(Long.MAX_VALUE));
        assertSameRemoteState(expected, actual);
        assertEquals(2, actual.metadata.size());
    }

    public void testDeletedIndexCleanupWithPinnedTimestampsDeletesSameAsFullList() throws IOException {
        for (int iteration = 0; iteration < 10; iteration++) {
            final FakeRemoteSegmentStore expected = randomFakeStore(randomIntBetween(20, 200), 3);
            final Map<String, BlobMetadata> pins = new HashMap<>();
            for (int i = randomIntBetween(1, 3); i > 0; i--) {
                final String blobName = "snapshot" + i + "__" + (randomFrom(expected.params)[3] + randomFrom(0L, 1L, 500L));
                pins.put(blobName, new PlainBlobMetadata(blobName, 100));
            }
            when(blobContainer.listBlobs()).thenReturn(pins);
            updatePinnedTimstampTask.run();
            assertFalse(RemoteStorePinnedTimestampService.getPinnedTimestamps().v2().isEmpty());
            final FakeRemoteSegmentStore actual = expected.copy();
            actual.maxPageSize = randomIntBetween(1, 50);
            expected.directory().deleteStaleSegments(0);
            assertTrue(actual.directory().deleteStaleSegmentsOfDeletedIndex(randomFrom(1L, Long.MAX_VALUE)));
            assertSameRemoteState(expected, actual);
        }
    }

    /**
     * Reproduces the remote store leak of a deleted index with pinned timestamps enabled. The non-forced cleanup that runs when a
     * remote-store index is deleted always keeps the newest metadata file (the implicit pin on the latest commit), even after every
     * snapshot that referenced the index is gone. Nothing runs cleanup for the deleted index again, so that commit and the segments it
     * references stay in remote storage forever.
     */
    public void testNonForcedCleanupRetainsLatestCommitAfterLastSnapshotReferenceIsReleased() throws Exception {
        // All metadata files are older than the pinned timestamp lookback, so none of them is protected by recency.
        long oldTimestamp = System.currentTimeMillis() - 2 * RemoteStoreSettings.getPinnedTimestampsLookbackInterval().getMillis() - 60_000;
        metadataFilename = metadataFilename(12, 23, oldTimestamp);
        metadataFilename2 = metadataFilename(12, 13, oldTimestamp - 10);
        metadataFilename3 = metadataFilename(10, 38, oldTimestamp - 20);
        Map<String, Map<String, String>> metadata = populateMetadata();
        List<String> remainingMetadata = new ArrayList<>(List.of(metadataFilename, metadataFilename2, metadataFilename3));
        String metadataPrefix = RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX;
        when(remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(eq(metadataPrefix), anyInt())).thenAnswer(
            invocation -> remainingMetadata.stream()
                .limit(invocation.<Integer>getArgument(1))
                .collect(Collectors.toCollection(ArrayList::new))
        );
        doAnswer(invocation -> {
            assertTrue(remainingMetadata.remove(invocation.<String>getArgument(0)));
            return null;
        }).when(remoteMetadataDirectory).deleteFile(any());

        ShardId shardId = indexShard.shardId();
        String indexUUID = shardId.getIndex().getUUID();
        RemoteStorePathStrategy pathStrategy = new RemoteStorePathStrategy(PathType.FIXED);
        RemoteSegmentStoreDirectoryFactory factory = mock(RemoteSegmentStoreDirectoryFactory.class);
        when(
            factory.newDirectory(eq("remote-repo"), eq(indexUUID), eq(shardId), eq(pathStrategy), any(), anyBoolean(), anyBoolean(), any())
        ).thenReturn(remoteSegmentStoreDirectory);

        // Step 1: a V2 snapshot pin and a V1 snapshot lock both reference the index, so cleanup keeps every metadata file.
        String pin = "snapshot__" + (oldTimestamp - 15);
        when(blobContainer.listBlobs()).thenReturn(Map.of(pin, new PlainBlobMetadata(pin, 100)));
        when(mdLockManager.fetchLockedMetadataFiles(metadataPrefix)).thenReturn(Set.of(metadataFilename2));
        updatePinnedTimstampTask.run();

        RemoteSegmentStoreDirectory.remoteDirectoryCleanup(factory, "remote-repo", indexUUID, shardId, pathStrategy, false);
        assertEquals(List.of(metadataFilename, metadataFilename2, metadataFilename3), remainingMetadata);

        // Step 2: the V2 pin is released; only the V1-locked file and the newest file survive.
        when(blobContainer.listBlobs()).thenReturn(Map.of());
        updatePinnedTimstampTask.run();
        assertTrue(RemoteStorePinnedTimestampService.getPinnedTimestamps().v2().isEmpty());
        RemoteSegmentStoreDirectory.remoteDirectoryCleanup(factory, "remote-repo", indexUUID, shardId, pathStrategy, false);
        assertEquals(List.of(metadataFilename, metadataFilename2), remainingMetadata);

        // Step 3: the V1 lock is released too and fresh pins are fetched. No snapshot references the index any more, yet the newest
        // metadata file and its segments are still kept: this is the leak.
        when(mdLockManager.fetchLockedMetadataFiles(metadataPrefix)).thenReturn(Set.of());
        long previousFetchTime = RemoteStorePinnedTimestampService.getPinnedTimestamps().v1();
        assertBusy(() -> {
            updatePinnedTimstampTask.run();
            assertTrue(RemoteStorePinnedTimestampService.getPinnedTimestamps().v1() > previousFetchTime);
        });
        RemoteSegmentStoreDirectory.remoteDirectoryCleanup(factory, "remote-repo", indexUUID, shardId, pathStrategy, false);
        assertEquals(List.of(metadataFilename), remainingMetadata);
        Set<String> newestCommitFiles = metadata.get(metadataFilename)
            .values()
            .stream()
            .map(segment -> RemoteSegmentStoreDirectory.UploadedSegmentMetadata.fromString(segment).getUploadedFilename())
            .collect(Collectors.toSet());
        verify(remoteDataDirectory, never()).deleteFile(argThat(newestCommitFiles::contains));
        verify(remoteDataDirectory, never()).deleteFiles(
            argThat(files -> files != null && files.stream().anyMatch(newestCommitFiles::contains))
        );
        verify(remoteDataDirectory, never()).delete();
    }

    private static String metadataFilename(long primaryTerm, long generation, long timestamp) {
        return RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilename(
            primaryTerm,
            generation,
            34,
            1,
            1,
            "node-1",
            timestamp
        );
    }
}
