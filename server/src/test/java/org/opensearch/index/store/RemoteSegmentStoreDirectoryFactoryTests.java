/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.store;

import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.opensearch.action.LatchedActionListener;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.blobstore.BlobContainer;
import org.opensearch.common.blobstore.BlobMetadata;
import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.BlobStore;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.engine.dataformat.DataFormatRegistry;
import org.opensearch.index.remote.RemoteStorePathStrategy;
import org.opensearch.index.shard.ShardPath;
import org.opensearch.index.store.remote.DataFormatAwareRemoteDirectory;
import org.opensearch.repositories.RemoteStateBlobStores;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.repositories.RepositoryMissingException;
import org.opensearch.repositories.blobstore.BlobStoreRepository;
import org.opensearch.test.IndexSettingsModule;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.junit.Before;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Supplier;

import org.mockito.ArgumentCaptor;

import static org.opensearch.index.store.RemoteSegmentStoreDirectory.METADATA_FILES_TO_FETCH;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class RemoteSegmentStoreDirectoryFactoryTests extends OpenSearchTestCase {

    private Supplier<RepositoriesService> repositoriesServiceSupplier;
    private RepositoriesService repositoriesService;
    private ThreadPool threadPool;
    private RemoteSegmentStoreDirectoryFactory remoteSegmentStoreDirectoryFactory;

    @Before
    public void setup() {
        repositoriesServiceSupplier = mock(Supplier.class);
        repositoriesService = mock(RepositoriesService.class);
        threadPool = mock(ThreadPool.class);
        when(repositoriesServiceSupplier.get()).thenReturn(repositoriesService);
        remoteSegmentStoreDirectoryFactory = new RemoteSegmentStoreDirectoryFactory(repositoriesServiceSupplier, threadPool, "");
    }

    public void testNewDirectory() throws IOException {
        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_INDEX_UUID, "uuid_1")
            .put(IndexMetadata.SETTING_REMOTE_SEGMENT_STORE_REPOSITORY, "remote_store_repository")
            .build();
        IndexSettings indexSettings = IndexSettingsModule.newIndexSettings("foo", settings);
        Path tempDir = createTempDir().resolve(indexSettings.getUUID()).resolve("0");
        ShardPath shardPath = new ShardPath(false, tempDir, tempDir, new ShardId(indexSettings.getIndex(), 0));
        BlobStoreRepository repository = mock(BlobStoreRepository.class);
        BlobStore blobStore = mock(BlobStore.class);
        BlobContainer blobContainer = mock(BlobContainer.class);
        when(repository.blobStore(false)).thenReturn(blobStore);
        when(repository.blobStore()).thenReturn(blobStore);
        when(repository.basePath()).thenReturn(new BlobPath().add("base_path"));
        when(blobStore.blobContainer(any())).thenReturn(blobContainer);
        doAnswer(invocation -> {
            LatchedActionListener<List<BlobMetadata>> latchedActionListener = invocation.getArgument(3);
            latchedActionListener.onResponse(List.of());
            return null;
        }).when(blobContainer)
            .listBlobsByPrefixInSortedOrder(
                any(),
                eq(METADATA_FILES_TO_FETCH),
                eq(BlobContainer.BlobNameSortOrder.LEXICOGRAPHIC),
                any(ActionListener.class)
            );

        when(repositoriesService.repository("remote_store_repository")).thenReturn(repository);

        try (Directory directory = remoteSegmentStoreDirectoryFactory.newDirectory(indexSettings, shardPath)) {
            assertTrue(directory instanceof RemoteSegmentStoreDirectory);
            ArgumentCaptor<BlobPath> blobPathCaptor = ArgumentCaptor.forClass(BlobPath.class);
            verify(blobStore, times(3)).blobContainer(blobPathCaptor.capture());
            List<BlobPath> blobPaths = blobPathCaptor.getAllValues();
            assertEquals("base_path/uuid_1/0/segments/data/", blobPaths.get(0).buildAsString());
            assertEquals("base_path/uuid_1/0/segments/metadata/", blobPaths.get(1).buildAsString());
            assertEquals("base_path/uuid_1/0/segments/lock_files/", blobPaths.get(2).buildAsString());

            verify(blobContainer).listBlobsByPrefixInSortedOrder(
                eq(RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX),
                eq(METADATA_FILES_TO_FETCH),
                eq(BlobContainer.BlobNameSortOrder.LEXICOGRAPHIC),
                any()
            );
            verify(repositoriesService, times(2)).repository("remote_store_repository");
            RemoteStateBlobStores.forMetadata(verify(repositoriesService, never()), any());
        }
    }

    public void testNewDirectoryRepositoryDoesNotExist() {
        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_REMOTE_SEGMENT_STORE_REPOSITORY, "remote_store_repository")
            .build();
        IndexSettings indexSettings = IndexSettingsModule.newIndexSettings("foo", settings);
        Path tempDir = createTempDir().resolve(indexSettings.getUUID()).resolve("0");
        ShardPath shardPath = new ShardPath(false, tempDir, tempDir, new ShardId(indexSettings.getIndex(), 0));

        when(repositoriesService.repository("remote_store_repository")).thenThrow(new RepositoryMissingException("Missing"));

        assertThrows(RepositoryMissingException.class, () -> remoteSegmentStoreDirectoryFactory.newDirectory(indexSettings, shardPath));
    }

    /**
     * Verifies that when {@code IndexSettings.isPluggableDataFormatEnabled()} is true, the 8-arg
     * {@code newDirectory} creates a {@link DataFormatAwareRemoteDirectory} as the data directory.
     * Guards against regressions where the DFA routing branch is accidentally removed or bypassed.
     */
    @LockFeatureFlag(FeatureFlags.PLUGGABLE_DATAFORMAT_EXPERIMENTAL_FLAG)
    public void testNewDirectoryWithPluggableDataFormatEnabled() throws IOException {
        RemoteSegmentStoreDirectoryFactory factory = new RemoteSegmentStoreDirectoryFactory(
            repositoriesServiceSupplier,
            threadPool,
            "",
            mock(DataFormatRegistry.class)
        );
        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_INDEX_UUID, "uuid_1")
            .put(IndexMetadata.SETTING_REMOTE_SEGMENT_STORE_REPOSITORY, "remote_store_repository")
            .put("index.pluggable.dataformat.enabled", true)
            .build();
        IndexSettings indexSettings = IndexSettingsModule.newIndexSettings("foo", settings);

        BlobStoreRepository repository = mock(BlobStoreRepository.class);
        BlobStore blobStore = mock(BlobStore.class);
        BlobContainer blobContainer = mock(BlobContainer.class);
        when(repository.blobStore(false)).thenReturn(blobStore);
        when(repository.blobStore()).thenReturn(blobStore);
        when(repository.basePath()).thenReturn(new BlobPath());
        when(blobStore.blobContainer(any())).thenReturn(blobContainer);
        when(repositoriesService.repository("remote_store_repository")).thenReturn(repository);
        doAnswer(invocation -> {
            LatchedActionListener<List<BlobMetadata>> listener = invocation.getArgument(3);
            listener.onResponse(List.of());
            return null;
        }).when(blobContainer).listBlobsByPrefixInSortedOrder(any(), eq(METADATA_FILES_TO_FETCH), any(), any(ActionListener.class));

        ShardId shardId = new ShardId(indexSettings.getIndex(), 0);
        RemoteStorePathStrategy pathStrategy = new RemoteStorePathStrategy(org.opensearch.index.remote.RemoteStoreEnums.PathType.FIXED);
        try (
            Directory directory = factory.newDirectory(
                "remote_store_repository",
                "uuid_1",
                shardId,
                pathStrategy,
                null,
                false,
                false,
                indexSettings
            )
        ) {
            assertTrue(directory instanceof RemoteSegmentStoreDirectory);
            Directory delegate = ((FilterDirectory) directory).getDelegate();
            assertTrue(
                "Expected DataFormatAwareRemoteDirectory but got " + delegate.getClass(),
                delegate instanceof DataFormatAwareRemoteDirectory
            );
        }
    }

    /**
     * Verifies that when {@code IndexSettings.isPluggableDataFormatEnabled()} is false (or indexSettings is null),
     * the 8-arg {@code newDirectory} creates a plain {@link RemoteDirectory} (not DataFormatAwareRemoteDirectory).
     * Guards against regressions where the DFA branch is incorrectly triggered.
     */
    public void testNewDirectoryWithPluggableDataFormatDisabled() throws IOException {
        BlobStoreRepository repository = mock(BlobStoreRepository.class);
        BlobStore blobStore = mock(BlobStore.class);
        BlobContainer blobContainer = mock(BlobContainer.class);
        when(repository.blobStore(false)).thenReturn(blobStore);
        when(repository.blobStore()).thenReturn(blobStore);
        when(repository.basePath()).thenReturn(new BlobPath());
        when(blobStore.blobContainer(any())).thenReturn(blobContainer);
        when(repositoriesService.repository("remote_store_repository")).thenReturn(repository);
        doAnswer(invocation -> {
            LatchedActionListener<List<BlobMetadata>> listener = invocation.getArgument(3);
            listener.onResponse(List.of());
            return null;
        }).when(blobContainer).listBlobsByPrefixInSortedOrder(any(), eq(METADATA_FILES_TO_FETCH), any(), any(ActionListener.class));

        ShardId shardId = new ShardId("foo", "uuid_1", 0);
        RemoteStorePathStrategy pathStrategy = new RemoteStorePathStrategy(org.opensearch.index.remote.RemoteStoreEnums.PathType.FIXED);
        // null indexSettings → plain RemoteDirectory
        try (
            Directory directory = remoteSegmentStoreDirectoryFactory.newDirectory(
                "remote_store_repository",
                "uuid_1",
                shardId,
                pathStrategy,
                null,
                false,
                false,
                null
            )
        ) {
            assertTrue(directory instanceof RemoteSegmentStoreDirectory);
            Directory delegate = ((FilterDirectory) directory).getDelegate();
            assertFalse(
                "Expected plain RemoteDirectory but got " + delegate.getClass(),
                delegate instanceof DataFormatAwareRemoteDirectory
            );
        }
    }

}
