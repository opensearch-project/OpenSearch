/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.store;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.index.IndexFormatTooNewException;
import org.apache.lucene.index.IndexFormatTooOldException;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.OutputStreamIndexOutput;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.util.Version;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.UUIDs;
import org.opensearch.common.blobstore.AsyncMultiStreamBlobContainer;
import org.opensearch.common.blobstore.stream.write.WriteContext;
import org.opensearch.common.io.VersionedCodecStreamWrapper;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.lucene.store.ByteArrayIndexInput;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.engine.exec.coord.SegmentInfosCatalogSnapshot;
import org.opensearch.index.remote.RemoteStoreEnums.PathHashAlgorithm;
import org.opensearch.index.remote.RemoteStoreEnums.PathType;
import org.opensearch.index.remote.RemoteStorePathStrategy;
import org.opensearch.index.remote.RemoteStoreUtils;
import org.opensearch.index.store.remote.metadata.RemoteSegmentMetadata;
import org.opensearch.index.store.remote.metadata.RemoteSegmentMetadataHandlerFactory;
import org.opensearch.indices.RemoteStoreSettings;
import org.opensearch.test.MockLogAppender;
import org.opensearch.test.junit.annotations.TestLogging;
import org.opensearch.threadpool.ThreadPool;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import static org.opensearch.index.store.RemoteSegmentStoreDirectory.METADATA_FILES_TO_FETCH;
import static org.opensearch.index.store.RemoteSegmentStoreDirectory.MetadataFilenameUtils.SEPARATOR;
import static org.opensearch.test.RemoteStoreTestUtils.createMetadataFileBytes;
import static org.opensearch.test.RemoteStoreTestUtils.getDummyMetadata;
import static org.hamcrest.CoreMatchers.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.startsWith;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class RemoteSegmentStoreDirectoryTests extends BaseRemoteSegmentStoreDirectoryTests {

    @Before
    public void setup() throws IOException {
        new RemoteStoreSettings(
            Settings.builder().put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_ENABLED.getKey(), false).build(),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        setupRemoteSegmentStoreDirectory();
    }

    public void testUploadedSegmentMetadataToString() {
        RemoteSegmentStoreDirectory.UploadedSegmentMetadata metadata = new RemoteSegmentStoreDirectory.UploadedSegmentMetadata(
            "abc",
            "pqr",
            "123456",
            1234
        );
        metadata.setWrittenByMajor(Version.LATEST.major);
        assertEquals("abc::pqr::123456::1234::" + Version.LATEST.major, metadata.toString());
    }

    public void testUploadedSegmentMetadataToStringExceptionTooNew() {
        RemoteSegmentStoreDirectory.UploadedSegmentMetadata metadata = new RemoteSegmentStoreDirectory.UploadedSegmentMetadata(
            "abc",
            "pqr",
            "123456",
            1234
        );
        assertThrows(IllegalArgumentException.class, () -> metadata.setWrittenByMajor(Version.LATEST.major + 1));
    }

    public void testUploadedSegmentMetadataToStringExceptionTooOld() {
        RemoteSegmentStoreDirectory.UploadedSegmentMetadata metadata = new RemoteSegmentStoreDirectory.UploadedSegmentMetadata(
            "abc",
            "pqr",
            "123456",
            1234
        );
        assertThrows(IllegalArgumentException.class, () -> metadata.setWrittenByMajor(Version.LATEST.major - 2));
    }

    public void testUploadedSegmentMetadataFromString() {
        RemoteSegmentStoreDirectory.UploadedSegmentMetadata metadata = RemoteSegmentStoreDirectory.UploadedSegmentMetadata.fromString(
            "_0.cfe::_0.cfe__uuidxyz::4567::372000::" + Version.LATEST.major
        );
        assertEquals("_0.cfe::_0.cfe__uuidxyz::4567::372000::" + Version.LATEST.major, metadata.toString());
    }

    public void testUploadedSegmentMetadataFromStringException() {
        assertThrows(
            ArrayIndexOutOfBoundsException.class,
            () -> RemoteSegmentStoreDirectory.UploadedSegmentMetadata.fromString("_0.cfe::_0.cfe__uuidxyz::4567::372000")
        );
    }

    public void testUploadedSegmentMetadataFromStringWithFormatSlash() {
        // Format-aware originalFilename uses "/" delimiter: "parquet/_0.pqt"
        String input = "parquet/_0.pqt::_0.pqt__uuidxyz::4567::372000::" + Version.LATEST.major;
        RemoteSegmentStoreDirectory.UploadedSegmentMetadata metadata = RemoteSegmentStoreDirectory.UploadedSegmentMetadata.fromString(
            input
        );
        assertEquals("parquet/_0.pqt", metadata.getOriginalFilename());
        assertEquals("_0.pqt__uuidxyz", metadata.getUploadedFilename());
        assertEquals("4567", metadata.getChecksum());
        assertEquals(372000L, metadata.getLength());
        assertEquals(input, metadata.toString());
    }

    public void testUploadedSegmentMetadataRoundTripWithFormatSlash() {
        // Create metadata with format-aware originalFilename, serialize, deserialize
        RemoteSegmentStoreDirectory.UploadedSegmentMetadata metadata = new RemoteSegmentStoreDirectory.UploadedSegmentMetadata(
            "parquet/_0.pqt",
            "_0.pqt__uuid123",
            "9999",
            5000
        );
        metadata.setWrittenByMajor(Version.LATEST.major);
        String serialized = metadata.toString();
        RemoteSegmentStoreDirectory.UploadedSegmentMetadata deserialized = RemoteSegmentStoreDirectory.UploadedSegmentMetadata.fromString(
            serialized
        );
        assertEquals(metadata.getOriginalFilename(), deserialized.getOriginalFilename());
        assertEquals(metadata.getUploadedFilename(), deserialized.getUploadedFilename());
        assertEquals(metadata.getChecksum(), deserialized.getChecksum());
        assertEquals(metadata.getLength(), deserialized.getLength());
        assertEquals(serialized, deserialized.toString());
    }

    public void testGetPrimaryTermGenerationUuid() {
        String[] filenameTokens = "abc__9223372036854775795__9223372036854775784__uuid_xyz".split(SEPARATOR);
        assertEquals(12, RemoteSegmentStoreDirectory.MetadataFilenameUtils.getPrimaryTerm(filenameTokens));
        assertEquals(23, RemoteSegmentStoreDirectory.MetadataFilenameUtils.getGeneration(filenameTokens));
    }

    public void testInitException() throws IOException {
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                METADATA_FILES_TO_FETCH
            )
        ).thenThrow(new IOException("Error"));

        assertThrows(IOException.class, () -> remoteSegmentStoreDirectory.init());
    }

    public void testInitNoMetadataFile() throws IOException {
        when(remoteMetadataDirectory.listFilesByPrefix(RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX)).thenReturn(
            List.of()
        );

        remoteSegmentStoreDirectory.init();
        Map<String, RemoteSegmentStoreDirectory.UploadedSegmentMetadata> actualCache = remoteSegmentStoreDirectory
            .getSegmentsUploadedToRemoteStore();

        assertEquals(Set.of(), actualCache.keySet());
    }

    public void testInitMultipleMetadataFile() throws IOException {
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                METADATA_FILES_TO_FETCH
            )
        ).thenReturn(List.of(metadataFilename, metadataFilenameDup));
        assertThrows(IllegalStateException.class, () -> remoteSegmentStoreDirectory.init());
    }

    public void testInit() throws IOException {
        populateMetadata();

        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                METADATA_FILES_TO_FETCH
            )
        ).thenReturn(List.of(metadataFilename));

        remoteSegmentStoreDirectory.init();

        Map<String, RemoteSegmentStoreDirectory.UploadedSegmentMetadata> actualCache = remoteSegmentStoreDirectory
            .getSegmentsUploadedToRemoteStore();

        assertEquals(Set.of("_0.cfe", "_0.cfs", "_0.si", "segments_1"), actualCache.keySet());
    }

    public void testListAll() throws IOException {
        populateMetadata();

        assertEquals(Set.of("_0.cfe", "_0.cfs", "_0.si", "segments_1"), Set.of(remoteSegmentStoreDirectory.listAll()));
    }

    public void testDeleteFile() throws IOException {
        populateMetadata();
        remoteSegmentStoreDirectory.init();

        Map<String, RemoteSegmentStoreDirectory.UploadedSegmentMetadata> uploadedSegments = remoteSegmentStoreDirectory
            .getSegmentsUploadedToRemoteStore();

        assertTrue(uploadedSegments.containsKey("_0.si"));
        assertFalse(uploadedSegments.containsKey("_100.si"));

        remoteSegmentStoreDirectory.deleteFile("_0.si");
        remoteSegmentStoreDirectory.deleteFile("_100.si");

        verify(remoteDataDirectory).deleteFile(startsWith("_0.si"));
        verify(remoteDataDirectory, times(0)).deleteFile(startsWith("_100.si"));
        assertFalse(uploadedSegments.containsKey("_0.si"));
    }

    public void testDeleteFileException() throws IOException {
        populateMetadata();
        remoteSegmentStoreDirectory.init();

        doThrow(new IOException("Error")).when(remoteDataDirectory).deleteFile(anyString());
        assertThrows(IOException.class, () -> remoteSegmentStoreDirectory.deleteFile("_0.si"));
    }

    public void testFileLength() throws IOException {
        populateMetadata();
        remoteSegmentStoreDirectory.init();

        Map<String, RemoteSegmentStoreDirectory.UploadedSegmentMetadata> uploadedSegments = remoteSegmentStoreDirectory
            .getSegmentsUploadedToRemoteStore();

        assertTrue(uploadedSegments.containsKey("_0.si"));

        assertEquals(uploadedSegments.get("_0.si").getLength(), remoteSegmentStoreDirectory.fileLength("_0.si"));
    }

    public void testFileLengthNoSuchFile() throws IOException {
        populateMetadata();
        remoteSegmentStoreDirectory.init();

        Map<String, RemoteSegmentStoreDirectory.UploadedSegmentMetadata> uploadedSegments = remoteSegmentStoreDirectory
            .getSegmentsUploadedToRemoteStore();

        assertFalse(uploadedSegments.containsKey("_100.si"));
        assertThrows(NoSuchFileException.class, () -> remoteSegmentStoreDirectory.fileLength("_100.si"));
    }

    public void testCreateOutput() throws IOException {
        IndexOutput indexOutput = mock(IndexOutput.class);
        when(remoteDataDirectory.createOutput(startsWith("abc"), eq(IOContext.DEFAULT))).thenReturn(indexOutput);

        assertEquals(indexOutput, remoteSegmentStoreDirectory.createOutput("abc", IOContext.DEFAULT));
    }

    public void testCreateOutputException() {
        when(remoteDataDirectory.createOutput(startsWith("abc"), eq(IOContext.DEFAULT))).thenThrow(new IOException("Error"));

        assertThrows(IOException.class, () -> remoteSegmentStoreDirectory.createOutput("abc", IOContext.DEFAULT));
    }

    public void testOpenInput() throws IOException {
        populateMetadata();
        remoteSegmentStoreDirectory.init();

        IndexInput indexInput = mock(IndexInput.class);
        // Mock String-based openInput
        when(remoteDataDirectory.openInput(startsWith("_0.si"), anyLong(), eq(IOContext.DEFAULT))).thenReturn(indexInput);

        assertEquals(indexInput, remoteSegmentStoreDirectory.openInput("_0.si", IOContext.DEFAULT));
    }

    public void testOpenInputNoSuchFile() {
        assertThrows(NoSuchFileException.class, () -> remoteSegmentStoreDirectory.openInput("_0.si", IOContext.DEFAULT));
    }

    public void testOpenInputException() throws IOException {
        populateMetadata();
        remoteSegmentStoreDirectory.init();

        // Mock String-based openInput to throw
        when(remoteDataDirectory.openInput(startsWith("_0.si"), anyLong(), eq(IOContext.DEFAULT))).thenThrow(new IOException("Error"));

        assertThrows(IOException.class, () -> remoteSegmentStoreDirectory.openInput("_0.si", IOContext.DEFAULT));
    }

    public void testAcquireLock() throws IOException {
        populateMetadata();
        remoteSegmentStoreDirectory.init();
        String acquirerId = "test-acquirer";
        long testPrimaryTerm = 1;
        long testGeneration = 5;

        List<String> metadataFiles = List.of("metadata__1__5__abc");
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilePrefixForCommit(testPrimaryTerm, testGeneration),
                1
            )
        ).thenReturn(metadataFiles);

        remoteSegmentStoreDirectory.acquireLock(testPrimaryTerm, testGeneration, acquirerId);
        verify(mdLockManager).acquire(any());
    }

    public void testAcquireLockNoSuchFile() throws IOException {
        populateMetadata();
        remoteSegmentStoreDirectory.init();
        String testAcquirerId = "test-acquirer";
        long testPrimaryTerm = 2;
        long testGeneration = 3;

        assertThrows(
            NoSuchFileException.class,
            () -> remoteSegmentStoreDirectory.acquireLock(testPrimaryTerm, testGeneration, testAcquirerId)
        );
    }

    public void testReleaseLock() throws IOException {
        populateMetadata();
        remoteSegmentStoreDirectory.init();
        String testAcquirerId = "test-acquirer";
        long testPrimaryTerm = 1;
        long testGeneration = 5;

        List<String> metadataFiles = List.of("metadata__1__5__abc");
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilePrefixForCommit(testPrimaryTerm, testGeneration),
                1
            )
        ).thenReturn(metadataFiles);

        remoteSegmentStoreDirectory.releaseLock(testPrimaryTerm, testGeneration, testAcquirerId);
        verify(mdLockManager).release(any());
    }

    public void testIsAcquired() throws IOException {
        populateMetadata();
        remoteSegmentStoreDirectory.init();
        long testPrimaryTerm = 1;
        long testGeneration = 5;

        List<String> metadataFiles = List.of("metadata__1__5__abc");
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilePrefixForCommit(testPrimaryTerm, testGeneration),
                1
            )
        ).thenReturn(metadataFiles);

        remoteSegmentStoreDirectory.isLockAcquired(testPrimaryTerm, testGeneration);
        verify(mdLockManager).isAcquired(any());
    }

    public void testIsAcquiredException() throws IOException {
        populateMetadata();
        remoteSegmentStoreDirectory.init();
        long testPrimaryTerm = 1;
        long testGeneration = 5;

        List<String> metadataFiles = new ArrayList<>();
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilePrefixForCommit(testPrimaryTerm, testGeneration),
                1
            )
        ).thenReturn(metadataFiles);

        assertThrows(NoSuchFileException.class, () -> remoteSegmentStoreDirectory.isLockAcquired(testPrimaryTerm, testGeneration));
    }

    private List<String> getDummyMetadataFiles(int count) {
        List<String> sortedMetadataFiles = new ArrayList<>();
        for (int counter = 0; counter < count; counter++) {
            sortedMetadataFiles.add(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilename(counter, 23, 34, 1, 1, "node-1", 0L)
            );
        }
        return sortedMetadataFiles;
    }

    public void testGetMetadataFilesForActiveSegments() throws IOException {
        populateMetadata();
        remoteSegmentStoreDirectory.init();

        // scenario 1: if activeSegments([[0, 1, 2], 3(l), 4(l), 5(l), 6(l), 7(l), 8(l), 9]) => [9]
        List<String> sortedMdFiles = getDummyMetadataFiles(10);
        Set<String> lockedMdFiles = new HashSet<>();
        for (int idx = 3; idx <= 8; idx++) {
            lockedMdFiles.add(sortedMdFiles.get(idx));
        }
        Set<String> expectedMdFilesForActiveSegments = Set.of(sortedMdFiles.get(8));
        assertEquals(
            "scenario 1 failed",
            expectedMdFilesForActiveSegments,
            remoteSegmentStoreDirectory.getMetadataFilesToFilterActiveSegments(3, sortedMdFiles, lockedMdFiles)
        );

        // scenario 2: if activeSegments([[0, 1, 2], 3, 4, 5, 6(l), 7(l), 8(l), 9]) => [2, 6, 8]
        lockedMdFiles.clear();
        lockedMdFiles.add(sortedMdFiles.get(6));
        lockedMdFiles.add(sortedMdFiles.get(7));
        lockedMdFiles.add(sortedMdFiles.get(8));
        expectedMdFilesForActiveSegments = Set.of(sortedMdFiles.get(2), sortedMdFiles.get(6), sortedMdFiles.get(8));
        assertEquals(
            "scenario 2 failed",
            expectedMdFilesForActiveSegments,
            remoteSegmentStoreDirectory.getMetadataFilesToFilterActiveSegments(3, sortedMdFiles, lockedMdFiles)
        );

        // scenario 3: if activeSegments([[0, 1, 2], 3, 4, 5(l), 6, 7(l), 8(l), 9]) => [3, 5, 7, 8]
        lockedMdFiles.clear();
        lockedMdFiles.add(sortedMdFiles.get(5));
        lockedMdFiles.add(sortedMdFiles.get(7));
        lockedMdFiles.add(sortedMdFiles.get(8));
        expectedMdFilesForActiveSegments = Set.of(sortedMdFiles.get(2), sortedMdFiles.get(5), sortedMdFiles.get(7), sortedMdFiles.get(8));
        assertEquals(
            "scenario 3 failed",
            expectedMdFilesForActiveSegments,
            remoteSegmentStoreDirectory.getMetadataFilesToFilterActiveSegments(3, sortedMdFiles, lockedMdFiles)
        );

        // scenario 3: if activeSegments([[0(l), 1(l), 2(l), 3(l), 4(l), 5(l), 6(l), 7(l), 8(l), 9(l)])
        lockedMdFiles.addAll(sortedMdFiles);
        expectedMdFilesForActiveSegments = Set.of();
        assertEquals(
            "scenario 4 failed",
            expectedMdFilesForActiveSegments,
            remoteSegmentStoreDirectory.getMetadataFilesToFilterActiveSegments(0, sortedMdFiles, lockedMdFiles)
        );

        // scenario 5: if (activeSegments([[0, 1, 2, 3]]) => []
        sortedMdFiles = sortedMdFiles.subList(0, 4);
        lockedMdFiles.clear();
        expectedMdFilesForActiveSegments = Set.of();
        assertEquals(
            "scenario 5 failed",
            expectedMdFilesForActiveSegments,
            remoteSegmentStoreDirectory.getMetadataFilesToFilterActiveSegments(4, sortedMdFiles, lockedMdFiles)
        );
    }

    public void testGetMetadataFileForCommit() throws IOException {
        long testPrimaryTerm = 2;
        long testGeneration = 3;
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilePrefixForCommit(testPrimaryTerm, testGeneration),
                1
            )
        ).thenReturn(List.of("metadata__" + testPrimaryTerm + "__" + testGeneration + "__pqr"));

        String output = remoteSegmentStoreDirectory.getMetadataFileForCommit(testPrimaryTerm, testGeneration);
        assertEquals("metadata__" + testPrimaryTerm + "__" + testGeneration + "__pqr", output);
    }

    public void testCopyFrom() throws IOException {
        String filename = "_100.si";
        populateMetadata();
        remoteSegmentStoreDirectory.init();

        Directory storeDirectory = LuceneTestCase.newDirectory();
        IndexOutput indexOutput = storeDirectory.createOutput(filename, IOContext.DEFAULT);
        indexOutput.writeString("Hello World!");
        CodecUtil.writeFooter(indexOutput);
        indexOutput.close();
        storeDirectory.sync(List.of(filename));

        assertFalse(remoteSegmentStoreDirectory.getSegmentsUploadedToRemoteStore().containsKey(filename));
        remoteSegmentStoreDirectory.copyFrom(storeDirectory, filename, filename, IOContext.DEFAULT);
        assertTrue(remoteSegmentStoreDirectory.getSegmentsUploadedToRemoteStore().containsKey(filename));

        storeDirectory.close();
    }

    public void testCopyFilesFromMultipart() throws Exception {
        String filename = "_100.si";
        populateMetadata();
        remoteSegmentStoreDirectory.init();

        Directory storeDirectory = LuceneTestCase.newDirectory();
        IndexOutput indexOutput = storeDirectory.createOutput(filename, IOContext.DEFAULT);
        indexOutput.writeString("Hello World!");
        CodecUtil.writeFooter(indexOutput);
        indexOutput.close();
        storeDirectory.sync(List.of(filename));

        assertFalse(remoteSegmentStoreDirectory.getSegmentsUploadedToRemoteStore().containsKey(filename));

        AsyncMultiStreamBlobContainer blobContainer = mock(AsyncMultiStreamBlobContainer.class);
        when(remoteDataDirectory.getBlobContainer()).thenReturn(blobContainer);
        Mockito.doAnswer(invocation -> {
            ActionListener<Void> completionListener = invocation.getArgument(1);
            completionListener.onResponse(null);
            return null;
        }).when(blobContainer).asyncBlobUpload(any(WriteContext.class), any());

        CountDownLatch latch = new CountDownLatch(1);
        ActionListener<Void> completionListener = new ActionListener<Void>() {
            @Override
            public void onResponse(Void unused) {
                latch.countDown();
            }

            @Override
            public void onFailure(Exception e) {}
        };
        remoteSegmentStoreDirectory.copyFrom(storeDirectory, filename, IOContext.DEFAULT, completionListener, false, null);
        assertTrue(latch.await(5000, TimeUnit.SECONDS));
        assertTrue(remoteSegmentStoreDirectory.getSegmentsUploadedToRemoteStore().containsKey(filename));
        storeDirectory.close();
    }

    public void testCopyFilesFromMultipartIOException() throws Exception {
        String filename = "_100.si";
        AsyncMultiStreamBlobContainer blobContainer = mock(AsyncMultiStreamBlobContainer.class);
        remoteDataDirectory = new RemoteDirectory(blobContainer);
        remoteSegmentStoreDirectory = new RemoteSegmentStoreDirectory(
            remoteDataDirectory,
            remoteMetadataDirectory,
            mdLockManager,
            threadPool,
            indexShard.shardId(),
            new HashMap<>()
        );

        populateMetadata();
        remoteSegmentStoreDirectory.init();

        Directory storeDirectory = LuceneTestCase.newDirectory();
        IndexOutput indexOutput = storeDirectory.createOutput(filename, IOContext.DEFAULT);
        indexOutput.writeString("Hello World!");
        CodecUtil.writeFooter(indexOutput);
        indexOutput.close();
        storeDirectory.sync(List.of(filename));

        assertFalse(remoteSegmentStoreDirectory.getSegmentsUploadedToRemoteStore().containsKey(filename));
        Mockito.doAnswer(invocation -> {
            ActionListener<Void> completionListener = invocation.getArgument(1);
            completionListener.onFailure(new Exception("Test exception"));
            return null;
        }).when(blobContainer).asyncBlobUpload(any(WriteContext.class), any());
        CountDownLatch latch = new CountDownLatch(1);
        ActionListener<Void> completionListener = new ActionListener<>() {
            @Override
            public void onResponse(Void unused) {}

            @Override
            public void onFailure(Exception e) {
                latch.countDown();
            }
        };
        remoteSegmentStoreDirectory.copyFrom(storeDirectory, filename, IOContext.DEFAULT, completionListener, false, null);
        assertTrue(latch.await(5000, TimeUnit.SECONDS));
        assertFalse(remoteSegmentStoreDirectory.getSegmentsUploadedToRemoteStore().containsKey(filename));

        storeDirectory.close();
    }

    public void testCleanupAsync() throws Exception {
        populateMetadata();
        RemoteSegmentStoreDirectoryFactory remoteSegmentStoreDirectoryFactory = mock(RemoteSegmentStoreDirectoryFactory.class);
        RemoteSegmentStoreDirectory remoteSegmentDirectory = new RemoteSegmentStoreDirectory(
            remoteDataDirectory,
            remoteMetadataDirectory,
            mdLockManager,
            threadPool,
            indexShard.shardId(),
            new HashMap<>()
        );
        when(
            remoteSegmentStoreDirectoryFactory.newDirectory(any(), any(), any(), any(), nullable(String.class), eq(false), eq(false), any())
        ).thenReturn(remoteSegmentDirectory);
        String repositoryName = "test-repository";
        String indexUUID = "test-idx-uuid";
        ShardId shardId = new ShardId(Index.UNKNOWN_INDEX_NAME, indexUUID, Integer.parseInt("0"));
        RemoteStorePathStrategy pathStrategy = randomFrom(
            new RemoteStorePathStrategy(PathType.FIXED),
            new RemoteStorePathStrategy(randomFrom(PathType.HASHED_INFIX, PathType.HASHED_PREFIX), randomFrom(PathHashAlgorithm.values()))
        );

        RemoteSegmentStoreDirectory.remoteDirectoryCleanup(
            remoteSegmentStoreDirectoryFactory,
            repositoryName,
            indexUUID,
            shardId,
            pathStrategy,
            false,
            null
        );
        verify(remoteSegmentStoreDirectoryFactory).newDirectory(
            repositoryName,
            indexUUID,
            shardId,
            pathStrategy,
            null,
            false,
            false,
            (org.opensearch.index.IndexSettings) null
        );
        verify(threadPool, times(0)).executor(ThreadPool.Names.REMOTE_PURGE);
        verify(remoteMetadataDirectory).delete();
        verify(remoteDataDirectory).delete();
        verify(mdLockManager).delete();
    }

    public void testCopyFromException() throws IOException {
        String filename = "_100.si";
        Directory storeDirectory = LuceneTestCase.newDirectory();
        assertFalse(remoteSegmentStoreDirectory.getSegmentsUploadedToRemoteStore().containsKey(filename));
        doThrow(new IOException("Error")).when(remoteDataDirectory).copyFrom(storeDirectory, filename, filename, IOContext.DEFAULT);

        assertThrows(IOException.class, () -> remoteSegmentStoreDirectory.copyFrom(storeDirectory, filename, filename, IOContext.DEFAULT));
        assertFalse(remoteSegmentStoreDirectory.getSegmentsUploadedToRemoteStore().containsKey(filename));

        storeDirectory.close();
    }

    public void testContainsFile() throws IOException {
        List<String> metadataFiles = List.of(metadataFilename);
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                METADATA_FILES_TO_FETCH
            )
        ).thenReturn(metadataFiles);

        Map<String, String> metadata = new HashMap<>();
        metadata.put("_0.cfe", "_0.cfe::_0.cfe__" + UUIDs.base64UUID() + "::1234::512::" + Version.LATEST.major);
        metadata.put("_0.cfs", "_0.cfs::_0.cfs__" + UUIDs.base64UUID() + "::2345::1024::" + Version.LATEST.major);

        when(remoteMetadataDirectory.getBlobStream(metadataFilename)).thenReturn(
            createMetadataFileBytes(metadata, indexShard.getLatestReplicationCheckpoint(), segmentInfos)
        );

        remoteSegmentStoreDirectory.init();

        Map<String, RemoteSegmentStoreDirectory.UploadedSegmentMetadata> uploadedSegmentMetadataMap = remoteSegmentStoreDirectory
            .getSegmentsUploadedToRemoteStore();

        assertThrows(
            UnsupportedOperationException.class,
            () -> uploadedSegmentMetadataMap.put(
                "_100.si",
                new RemoteSegmentStoreDirectory.UploadedSegmentMetadata("_100.si", "_100.si__uuid1", "1234", 500)
            )
        );

        assertTrue(remoteSegmentStoreDirectory.containsFile("_0.cfe", "1234"));
        assertTrue(remoteSegmentStoreDirectory.containsFile("_0.cfs", "2345"));
        assertFalse(remoteSegmentStoreDirectory.containsFile("_0.cfe", "1234000"));
        assertFalse(remoteSegmentStoreDirectory.containsFile("_0.cfs", "2345000"));
        assertFalse(remoteSegmentStoreDirectory.containsFile("_0.si", "23"));
    }

    public void testUploadMetadataEmpty() throws IOException {
        Directory storeDirectory = mock(Directory.class);
        IndexOutput indexOutput = mock(IndexOutput.class);
        final long primaryTerm = indexShard.getOperationPrimaryTerm();
        when(storeDirectory.createOutput(startsWith("metadata__" + primaryTerm + "__o"), eq(IOContext.DEFAULT))).thenReturn(indexOutput);

        Collection<String> segmentFiles = List.of("_s1.si", "_s1.cfe", "_s3.cfs");
        assertThrows(
            NoSuchFileException.class,
            () -> remoteSegmentStoreDirectory.uploadMetadata(
                segmentFiles,
                new SegmentInfosCatalogSnapshot(segmentInfos),
                storeDirectory,
                34L,
                indexShard.getLatestReplicationCheckpoint(),
                "",
                snapshot -> new byte[0]
            )
        );
    }

    public void testUploadMetadataNonEmpty() throws IOException {
        indexDocs(142364, 5);
        flushShard(indexShard, true);
        SegmentInfos segInfos = indexShard.store().readLastCommittedSegmentsInfo();
        long primaryTerm = indexShard.getLatestReplicationCheckpoint().getPrimaryTerm();
        String primaryTermLong = RemoteStoreUtils.invertLong(primaryTerm);
        long generation = segInfos.getGeneration();
        String generationLong = RemoteStoreUtils.invertLong(generation);
        String latestMetadataFileName = "metadata__" + primaryTermLong + "__" + generationLong + "__abc";
        List<String> metadataFiles = List.of(latestMetadataFileName);
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                METADATA_FILES_TO_FETCH
            )
        ).thenReturn(metadataFiles);
        Map<String, Map<String, String>> metadataFilenameContentMapping = Map.of(
            latestMetadataFileName,
            getDummyMetadata("_0", (int) generation)
        );
        when(remoteMetadataDirectory.getBlobStream(latestMetadataFileName)).thenReturn(
            createMetadataFileBytes(
                metadataFilenameContentMapping.get(latestMetadataFileName),
                indexShard.getLatestReplicationCheckpoint(),
                segmentInfos
            )
        );

        remoteSegmentStoreDirectory.init();

        Directory storeDirectory = mock(Directory.class);
        BytesStreamOutput output = new BytesStreamOutput();
        IndexOutput indexOutput = new OutputStreamIndexOutput("segment metadata", "metadata output stream", output, 4096);
        when(storeDirectory.createOutput(startsWith("metadata__" + primaryTermLong + "__" + generationLong), eq(IOContext.DEFAULT)))
            .thenReturn(indexOutput);

        remoteSegmentStoreDirectory.uploadMetadata(
            segInfos.files(true),
            new SegmentInfosCatalogSnapshot(segInfos),
            storeDirectory,
            generation,
            indexShard.getLatestReplicationCheckpoint(),
            "",
            snapshot -> new byte[0]
        );

        verify(remoteMetadataDirectory).copyFrom(
            eq(storeDirectory),
            startsWith("metadata__" + primaryTermLong + "__" + generationLong),
            startsWith("metadata__" + primaryTermLong + "__" + generationLong),
            eq(IOContext.DEFAULT)
        );
        VersionedCodecStreamWrapper<RemoteSegmentMetadata> streamWrapper = new VersionedCodecStreamWrapper<>(
            new RemoteSegmentMetadataHandlerFactory(),
            RemoteSegmentMetadata.CURRENT_VERSION,
            RemoteSegmentMetadata.CURRENT_VERSION,
            RemoteSegmentMetadata.METADATA_CODEC
        );
        RemoteSegmentMetadata remoteSegmentMetadata = streamWrapper.readStream(
            new ByteArrayIndexInput("expected", BytesReference.toBytes(output.bytes()))
        );
        Map<String, RemoteSegmentStoreDirectory.UploadedSegmentMetadata> actual = remoteSegmentStoreDirectory
            .getSegmentsUploadedToRemoteStore();
        Map<String, RemoteSegmentStoreDirectory.UploadedSegmentMetadata> expected = remoteSegmentMetadata.getMetadata();
        for (String filename : expected.keySet()) {
            assertEquals(expected.get(filename).toString(), actual.get(filename).toString());
        }
    }

    @SuppressWarnings("deprecation")
    public void testUploadMetadataDeprecatedSegmentInfosOverload() throws IOException {
        // Covers the @Deprecated uploadMetadata(Collection, SegmentInfos, Directory, long, ReplicationCheckpoint, String) overload.
        indexDocs(142364, 5);
        flushShard(indexShard, true);
        SegmentInfos segInfos = indexShard.store().readLastCommittedSegmentsInfo();
        long primaryTerm = indexShard.getLatestReplicationCheckpoint().getPrimaryTerm();
        String primaryTermLong = RemoteStoreUtils.invertLong(primaryTerm);
        long generation = segInfos.getGeneration();
        String generationLong = RemoteStoreUtils.invertLong(generation);
        String latestMetadataFileName = "metadata__" + primaryTermLong + "__" + generationLong + "__abc";
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                METADATA_FILES_TO_FETCH
            )
        ).thenReturn(List.of(latestMetadataFileName));
        when(remoteMetadataDirectory.getBlobStream(latestMetadataFileName)).thenReturn(
            createMetadataFileBytes(getDummyMetadata("_0", (int) generation), indexShard.getLatestReplicationCheckpoint(), segmentInfos)
        );
        remoteSegmentStoreDirectory.init();

        Directory storeDirectory = mock(Directory.class);
        BytesStreamOutput output = new BytesStreamOutput();
        IndexOutput indexOutput = new OutputStreamIndexOutput("segment metadata", "metadata output stream", output, 4096);
        when(storeDirectory.createOutput(startsWith("metadata__" + primaryTermLong + "__" + generationLong), eq(IOContext.DEFAULT)))
            .thenReturn(indexOutput);

        // Call the DEPRECATED SegmentInfos overload directly.
        remoteSegmentStoreDirectory.uploadMetadata(
            segInfos.files(true),
            segInfos,
            storeDirectory,
            generation,
            indexShard.getLatestReplicationCheckpoint(),
            ""
        );

        verify(remoteMetadataDirectory).copyFrom(
            eq(storeDirectory),
            startsWith("metadata__" + primaryTermLong + "__" + generationLong),
            startsWith("metadata__" + primaryTermLong + "__" + generationLong),
            eq(IOContext.DEFAULT)
        );
    }

    public void testUploadMetadataMissingSegment() throws IOException {
        populateMetadata();
        remoteSegmentStoreDirectory.init();

        Directory storeDirectory = mock(Directory.class);
        IndexOutput indexOutput = mock(IndexOutput.class);

        String generation = RemoteStoreUtils.invertLong(segmentInfos.getGeneration());
        long primaryTermLong = indexShard.getLatestReplicationCheckpoint().getPrimaryTerm();
        String primaryTerm = RemoteStoreUtils.invertLong(primaryTermLong);
        when(storeDirectory.createOutput(startsWith("metadata__" + primaryTerm + "__" + generation), eq(IOContext.DEFAULT))).thenReturn(
            indexOutput
        );

        Collection<String> segmentFiles = List.of("_123.si");
        assertThrows(
            NoSuchFileException.class,
            () -> remoteSegmentStoreDirectory.uploadMetadata(
                segmentFiles,
                new SegmentInfosCatalogSnapshot(segmentInfos),
                storeDirectory,
                12L,
                indexShard.getLatestReplicationCheckpoint(),
                "",
                snapshot -> new byte[0]
            )
        );
        verify(indexOutput).close();
        verify(storeDirectory).deleteFile(startsWith("metadata__" + primaryTerm + "__" + generation));
    }

    public void testUploadMetadataNoSegmentCommitInfos() throws IOException {
        SegmentInfos segInfos = indexShard.store().readLastCommittedSegmentsInfo();
        int numSegCommitInfos = segInfos.size();
        assertEquals(
            "For a fresh index, the number of SegmentCommitInfo instances associated with the SegmentInfos instance should be 0, but were found to be "
                + numSegCommitInfos,
            0,
            numSegCommitInfos
        );
    }

    public void testNoMetadataHeaderCorruptIndexException() throws IOException {
        List<String> metadataFiles = List.of(metadataFilename);
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                METADATA_FILES_TO_FETCH
            )
        ).thenReturn(metadataFiles);

        Map<String, String> metadata = new HashMap<>();
        metadata.put("_0.cfe", "_0.cfe::_0.cfe__" + UUIDs.base64UUID() + "::1234::" + Version.LATEST.major);
        metadata.put("_0.cfs", "_0.cfs::_0.cfs__" + UUIDs.base64UUID() + "::2345::" + Version.LATEST.major);

        BytesStreamOutput output = new BytesStreamOutput();
        OutputStreamIndexOutput indexOutput = new OutputStreamIndexOutput("segment metadata", "metadata output stream", output, 4096);
        indexOutput.writeMapOfStrings(metadata);
        indexOutput.close();
        ByteArrayInputStream inputStream = new ByteArrayInputStream(BytesReference.toBytes(output.bytes()));
        when(remoteMetadataDirectory.getBlobStream(metadataFilename)).thenReturn(inputStream);

        assertThrows(CorruptIndexException.class, () -> remoteSegmentStoreDirectory.init());
    }

    public void testInvalidCodecHeaderCorruptIndexException() throws IOException {
        List<String> metadataFiles = List.of(metadataFilename);
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                METADATA_FILES_TO_FETCH
            )
        ).thenReturn(metadataFiles);

        Map<String, String> metadata = new HashMap<>();
        metadata.put("_0.cfe", "_0.cfe::_0.cfe__" + UUIDs.base64UUID() + "::1234::" + Version.LATEST.major);
        metadata.put("_0.cfs", "_0.cfs::_0.cfs__" + UUIDs.base64UUID() + "::2345::" + Version.LATEST.major);

        BytesStreamOutput output = new BytesStreamOutput();
        OutputStreamIndexOutput indexOutput = new OutputStreamIndexOutput("segment metadata", "metadata output stream", output, 4096);
        CodecUtil.writeHeader(indexOutput, "invalidCodec", RemoteSegmentMetadata.CURRENT_VERSION);
        indexOutput.writeMapOfStrings(metadata);
        CodecUtil.writeFooter(indexOutput);
        indexOutput.close();
        ByteArrayInputStream inputStream = new ByteArrayInputStream(BytesReference.toBytes(output.bytes()));
        when(remoteMetadataDirectory.getBlobStream(metadataFilename)).thenReturn(inputStream);

        assertThrows(CorruptIndexException.class, () -> remoteSegmentStoreDirectory.init());
    }

    public void testHeaderMinVersionCorruptIndexException() throws IOException {
        List<String> metadataFiles = List.of(metadataFilename);
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                METADATA_FILES_TO_FETCH
            )
        ).thenReturn(metadataFiles);

        Map<String, String> metadata = new HashMap<>();
        metadata.put("_0.cfe", "_0.cfe::_0.cfe__" + UUIDs.base64UUID() + "::1234::" + Version.LATEST.major);
        metadata.put("_0.cfs", "_0.cfs::_0.cfs__" + UUIDs.base64UUID() + "::2345::" + Version.LATEST.major);

        BytesStreamOutput output = new BytesStreamOutput();
        OutputStreamIndexOutput indexOutput = new OutputStreamIndexOutput("segment metadata", "metadata output stream", output, 4096);
        CodecUtil.writeHeader(indexOutput, RemoteSegmentMetadata.METADATA_CODEC, -1);
        indexOutput.writeMapOfStrings(metadata);
        CodecUtil.writeFooter(indexOutput);
        indexOutput.close();
        ByteArrayInputStream inputStream = new ByteArrayInputStream(BytesReference.toBytes(output.bytes()));
        when(remoteMetadataDirectory.getBlobStream(metadataFilename)).thenReturn(inputStream);

        assertThrows(IndexFormatTooOldException.class, () -> remoteSegmentStoreDirectory.init());
    }

    public void testHeaderMaxVersionCorruptIndexException() throws IOException {
        List<String> metadataFiles = List.of(metadataFilename);
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                METADATA_FILES_TO_FETCH
            )
        ).thenReturn(metadataFiles);

        Map<String, String> metadata = new HashMap<>();
        metadata.put("_0.cfe", "_0.cfe::_0.cfe__" + UUIDs.base64UUID() + "::1234::" + Version.LATEST.major);
        metadata.put("_0.cfs", "_0.cfs::_0.cfs__" + UUIDs.base64UUID() + "::2345::" + Version.LATEST.major);

        BytesStreamOutput output = new BytesStreamOutput();
        OutputStreamIndexOutput indexOutput = new OutputStreamIndexOutput("segment metadata", "metadata output stream", output, 4096);
        CodecUtil.writeHeader(indexOutput, RemoteSegmentMetadata.METADATA_CODEC, 3);
        indexOutput.writeMapOfStrings(metadata);
        CodecUtil.writeFooter(indexOutput);
        indexOutput.close();
        ByteArrayInputStream inputStream = new ByteArrayInputStream(BytesReference.toBytes(output.bytes()));
        when(remoteMetadataDirectory.getBlobStream(metadataFilename)).thenReturn(inputStream);

        assertThrows(IndexFormatTooNewException.class, () -> remoteSegmentStoreDirectory.init());
    }

    public void testIncorrectChecksumCorruptIndexException() throws IOException {
        List<String> metadataFiles = List.of(metadataFilename);
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                METADATA_FILES_TO_FETCH
            )
        ).thenReturn(metadataFiles);

        Map<String, String> metadata = new HashMap<>();
        metadata.put("_0.cfe", "_0.cfe::_0.cfe__" + UUIDs.base64UUID() + "::1234::512::" + Version.LATEST.major);
        metadata.put("_0.cfs", "_0.cfs::_0.cfs__" + UUIDs.base64UUID() + "::2345::1024::" + Version.LATEST.major);

        BytesStreamOutput output = new BytesStreamOutput();
        IndexOutput indexOutput = new OutputStreamIndexOutput("segment metadata", "metadata output stream", output, 4096);
        IndexOutput wrappedIndexOutput = new WrapperIndexOutput(indexOutput);
        IndexOutput indexOutputSpy = spy(wrappedIndexOutput);
        CodecUtil.writeHeader(indexOutputSpy, RemoteSegmentMetadata.METADATA_CODEC, RemoteSegmentMetadata.CURRENT_VERSION);
        indexOutputSpy.writeMapOfStrings(metadata);
        doReturn(12345L).when(indexOutputSpy).getChecksum();
        CodecUtil.writeFooter(indexOutputSpy);
        indexOutputSpy.close();

        ByteArrayInputStream inputStream = new ByteArrayInputStream(BytesReference.toBytes(output.bytes()));
        when(remoteMetadataDirectory.getBlobStream(metadataFilename)).thenReturn(inputStream);

        assertThrows(CorruptIndexException.class, () -> remoteSegmentStoreDirectory.init());
    }

    public void testDeleteStaleCommitsException() throws Exception {
        populateMetadata();
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                Integer.MAX_VALUE
            )
        ).thenThrow(new IOException("Error reading"));

        // popluateMetadata() adds stub to return 3 metadata files
        // We are passing lastNMetadataFilesToKeep=2 here to validate that in case of exception deleteFile is not
        // invoked
        remoteSegmentStoreDirectory.deleteStaleSegmentsAsync(2);

        assertBusy(() -> assertThat(remoteSegmentStoreDirectory.canDeleteStaleCommits.get(), is(true)));
        verify(remoteMetadataDirectory, times(0)).deleteFile(any(String.class));
    }

    public void testDeleteStaleCommitsExceptionWhileScheduling() throws Exception {
        populateMetadata();
        doThrow(new IllegalArgumentException()).when(threadPool).executor(any(String.class));

        // popluateMetadata() adds stub to return 3 metadata files
        // We are passing lastNMetadataFilesToKeep=2 here to validate that in case of exception deleteFile is not
        // invoked
        remoteSegmentStoreDirectory.deleteStaleSegmentsAsync(2);

        assertBusy(() -> assertThat(remoteSegmentStoreDirectory.canDeleteStaleCommits.get(), is(true)));
        verify(remoteMetadataDirectory, times(0)).deleteFile(any(String.class));
    }

    public void testDeleteStaleCommitsWithDeletionAlreadyInProgress() throws Exception {
        populateMetadata();
        remoteSegmentStoreDirectory.canDeleteStaleCommits.set(false);

        // popluateMetadata() adds stub to return 3 metadata files
        // We are passing lastNMetadataFilesToKeep=2 here to validate that in case of exception deleteFile is not
        // invoked
        remoteSegmentStoreDirectory.deleteStaleSegmentsAsync(2);

        assertBusy(() -> assertThat(remoteSegmentStoreDirectory.canDeleteStaleCommits.get(), is(false)));
        verify(remoteMetadataDirectory, times(0)).deleteFile(any(String.class));
    }

    public void testDeleteStaleCommitsWithinThreshold() throws Exception {
        populateMetadata();

        // popluateMetadata() adds stub to return 3 metadata files
        // We are passing lastNMetadataFilesToKeep=5 here so that none of the metadata files will be deleted
        remoteSegmentStoreDirectory.deleteStaleSegmentsAsync(5);

        assertBusy(() -> assertThat(remoteSegmentStoreDirectory.canDeleteStaleCommits.get(), is(true)));
        verify(remoteMetadataDirectory, times(0)).openInput(any(String.class), eq(IOContext.DEFAULT));
    }

    @TestLogging(value = "_root:debug", reason = "Validate logging output")
    public void testDeleteStaleCommitsActualDelete() throws Exception {
        try (final MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getRootLogger())) {
            appender.addExpectation(
                new MockLogAppender.PatternSeenWithLoggerPrefixExpectation(
                    "Metadata files to delete message",
                    "org.opensearch.index.store.RemoteSegmentStoreDirectory",
                    Level.DEBUG,
                    "metadataFilesEligibleToDelete=\\[" + metadataFilename3 + "\\] metadataFilesToBeDeleted=\\[" + metadataFilename3 + "\\]"
                )
            );

            final Map<String, Map<String, String>> metadataFilenameContentMapping = populateMetadata();
            // Collect files to delete from all metadata files
            final Set<String> expectedFilesToDelete = metadataFilenameContentMapping.get(metadataFilename3)
                .values()
                .stream()
                .map(metadata -> metadata.split(RemoteSegmentStoreDirectory.UploadedSegmentMetadata.SEPARATOR)[1])
                .collect(Collectors.toSet());

            remoteSegmentStoreDirectory.init();

            // popluateMetadata() adds stub to return 3 metadata files
            // We are passing lastNMetadataFilesToKeep=2 here so that oldest 1 metadata file will be deleted
            remoteSegmentStoreDirectory.deleteStaleSegmentsAsync(2);

            // Verify batch deletion was called with the list of files (order-independent)
            assertBusy(() -> {
                verify(remoteDataDirectory).deleteFiles(
                    org.mockito.ArgumentMatchers.argThat(files -> files != null && new HashSet<>(files).equals(expectedFilesToDelete))
                );
                assertThat(remoteSegmentStoreDirectory.canDeleteStaleCommits.get(), is(true));
            });
            verify(remoteMetadataDirectory).deleteFile(metadataFilename3);
            appender.assertAllExpectationsMatched();
        }
    }

    public void testDeleteStaleCommitsActualDeleteWithLocks() throws Exception {
        Map<String, Map<String, String>> metadataFilenameContentMapping = populateMetadata();
        remoteSegmentStoreDirectory.init();

        // Locking one of the metadata files to ensure that it is not getting deleted.
        when(mdLockManager.fetchLockedMetadataFiles(any())).thenReturn(Set.of(metadataFilename2));

        // Collect files that should be deleted in batch
        Set<String> expectedFilesToDelete = metadataFilenameContentMapping.get(metadataFilename3)
            .values()
            .stream()
            .map(metadata -> metadata.split(RemoteSegmentStoreDirectory.UploadedSegmentMetadata.SEPARATOR)[1])
            .collect(Collectors.toSet());

        // popluateMetadata() adds stub to return 3 metadata files
        // We are passing lastNMetadataFilesToKeep=2 here so that oldest 1 metadata file will be deleted
        remoteSegmentStoreDirectory.deleteStaleSegmentsAsync(1);

        // Verify batch deletion was called (order-independent)
        assertBusy(() -> {
            verify(remoteDataDirectory).deleteFiles(
                org.mockito.ArgumentMatchers.argThat(files -> files != null && new HashSet<>(files).equals(expectedFilesToDelete))
            );
            assertThat(remoteSegmentStoreDirectory.canDeleteStaleCommits.get(), is(true));
        });
        verify(remoteMetadataDirectory).deleteFile(metadataFilename3);
        verify(remoteMetadataDirectory, times(0)).deleteFile(metadataFilename2);
    }

    public void testDeleteStaleCommitsNoDeletesDueToLocks() throws Exception {
        remoteSegmentStoreDirectory.init();

        // Locking all the old metadata files to ensure that none of the segment files are getting deleted.
        when(mdLockManager.fetchLockedMetadataFiles(any())).thenReturn(Set.of(metadataFilename2, metadataFilename3));

        // popluateMetadata() adds stub to return 3 metadata files
        // We are passing lastNMetadataFilesToKeep=2 here so that oldest 1 metadata file will be deleted
        remoteSegmentStoreDirectory.deleteStaleSegmentsAsync(1);

        assertBusy(() -> assertThat(remoteSegmentStoreDirectory.canDeleteStaleCommits.get(), is(true)));
        verify(remoteMetadataDirectory, times(0)).deleteFile(anyString());
    }

    public void testDeleteStaleCommitsExceptionWhileFetchingLocks() throws Exception {
        remoteSegmentStoreDirectory.init();

        // Locking one of the metadata files to ensure that it is not getting deleted.
        when(mdLockManager.fetchLockedMetadataFiles(any())).thenThrow(new RuntimeException("Rate limit exceeded"));

        // popluateMetadata() adds stub to return 3 metadata files
        // We are passing lastNMetadataFilesToKeep=2 here so that oldest 1 metadata file will be deleted
        remoteSegmentStoreDirectory.deleteStaleSegmentsAsync(1);

        verify(remoteMetadataDirectory, times(0)).deleteFile(anyString());
    }

    public void testDeleteStaleCommitsDeleteDedup() throws Exception {
        Map<String, Map<String, String>> metadataFilenameContentMapping = new HashMap<>(populateMetadata());
        metadataFilenameContentMapping.put(metadataFilename4, metadataFilenameContentMapping.get(metadataFilename3));

        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                Integer.MAX_VALUE
            )
        ).thenReturn(new ArrayList<>(List.of(metadataFilename, metadataFilename2, metadataFilename3, metadataFilename4)));

        when(remoteMetadataDirectory.getBlobStream(metadataFilename4)).thenAnswer(
            I -> createMetadataFileBytes(
                metadataFilenameContentMapping.get(metadataFilename4),
                indexShard.getLatestReplicationCheckpoint(),
                segmentInfos
            )
        );

        remoteSegmentStoreDirectory.init();

        // popluateMetadata() adds stub to return 4 metadata files
        // We are passing lastNMetadataFilesToKeep=2 here so that oldest 2 metadata files will be deleted
        remoteSegmentStoreDirectory.deleteStaleSegmentsAsync(2);

        // Collect unique stale segment files (deduplication happens in the implementation)
        Set<String> staleSegmentFiles = new HashSet<>();
        for (String metadata : metadataFilenameContentMapping.get(metadataFilename3).values()) {
            staleSegmentFiles.add(metadata.split(RemoteSegmentStoreDirectory.UploadedSegmentMetadata.SEPARATOR)[1]);
        }
        for (String metadata : metadataFilenameContentMapping.get(metadataFilename4).values()) {
            staleSegmentFiles.add(metadata.split(RemoteSegmentStoreDirectory.UploadedSegmentMetadata.SEPARATOR)[1]);
        }

        // Collect expected files to be deleted
        Set<String> expectedFilesToDelete_3 = metadataFilenameContentMapping.get(metadataFilename3)
            .values()
            .stream()
            .map(metadata -> metadata.split(RemoteSegmentStoreDirectory.UploadedSegmentMetadata.SEPARATOR)[1])
            .collect(Collectors.toSet());

        assertBusy(() -> {
            assertThat(remoteSegmentStoreDirectory.canDeleteStaleCommits.get(), is(true));
            // Verify deleteFiles was called for metadataFilename3 with its files
            verify(remoteDataDirectory).deleteFiles(
                argThat(files -> files != null && new HashSet<>(files).equals(expectedFilesToDelete_3))
            );
            verify(remoteDataDirectory).deleteFiles(new ArrayList<>());
        });

        verify(remoteMetadataDirectory).deleteFile(metadataFilename3);
        verify(remoteMetadataDirectory).deleteFile(metadataFilename4);
    }

    public void testDeleteStaleCommitsActualDeleteIOException() throws Exception {
        Map<String, Map<String, String>> metadataFilenameContentMapping = populateMetadata();
        remoteSegmentStoreDirectory.init();

        // Collect files that will be attempted to delete in batch
        Set<String> expectedFilesToDelete = metadataFilenameContentMapping.get(metadataFilename3)
            .values()
            .stream()
            .map(metadata -> metadata.split(RemoteSegmentStoreDirectory.UploadedSegmentMetadata.SEPARATOR)[1])
            .collect(Collectors.toSet());

        // Make batch deletion throw an exception (order-independent matcher)
        doThrow(new IOException("Error")).when(remoteDataDirectory)
            .deleteFiles(
                org.mockito.ArgumentMatchers.argThat(files -> files != null && new HashSet<>(files).equals(expectedFilesToDelete))
            );

        // popluateMetadata() adds stub to return 3 metadata files
        // We are passing lastNMetadataFilesToKeep=2 here so that oldest 1 metadata file will be deleted
        remoteSegmentStoreDirectory.deleteStaleSegmentsAsync(2);

        // Verify batch deletion was attempted
        assertBusy(() -> {
            verify(remoteDataDirectory).deleteFiles(
                org.mockito.ArgumentMatchers.argThat(files -> files != null && new HashSet<>(files).equals(expectedFilesToDelete))
            );
            assertThat(remoteSegmentStoreDirectory.canDeleteStaleCommits.get(), is(true));
        });
        // Metadata file should not be deleted when batch deletion fails
        verify(remoteMetadataDirectory, times(0)).deleteFile(metadataFilename3);
    }

    public void testDeleteStaleCommitsActualDeleteNoSuchFileException() throws Exception {
        Map<String, Map<String, String>> metadataFilenameContentMapping = populateMetadata();
        remoteSegmentStoreDirectory.init();

        // Collect files that will be deleted in batch
        Set<String> expectedFilesToDelete = metadataFilenameContentMapping.get(metadataFilename3)
            .values()
            .stream()
            .map(metadata -> metadata.split(RemoteSegmentStoreDirectory.UploadedSegmentMetadata.SEPARATOR)[1])
            .collect(Collectors.toSet());

        // The batch deleteFiles operation should handle NoSuchFileException gracefully
        // (deleteBlobsIgnoringIfNotExists is used internally)
        // So we don't throw an exception here - the implementation handles missing files

        // popluateMetadata() adds stub to return 3 metadata files
        // We are passing lastNMetadataFilesToKeep=2 here so that oldest 1 metadata file will be deleted
        remoteSegmentStoreDirectory.deleteStaleSegmentsAsync(2);

        // Verify batch deletion was called (order-independent)
        assertBusy(() -> {
            verify(remoteDataDirectory).deleteFiles(argThat(files -> files != null && new HashSet<>(files).equals(expectedFilesToDelete)));
            assertThat(remoteSegmentStoreDirectory.canDeleteStaleCommits.get(), is(true));
        });
        // Metadata file should still be deleted even if some segment files don't exist
        verify(remoteMetadataDirectory).deleteFile(metadataFilename3);
    }

    /**
     * Test that deleteStaleSegments correctly batches file deletions
     * Validates that deleteFiles is called with a collection instead of individual deleteFile calls
     */
    public void testDeleteStaleSegmentsBatchesDeletions() throws Exception {
        Map<String, Map<String, String>> metadataFilenameContentMapping = populateMetadata();
        remoteSegmentStoreDirectory.init();

        // Collect expected files to be deleted
        Set<String> expectedFilesToDelete = metadataFilenameContentMapping.get(metadataFilename3)
            .values()
            .stream()
            .map(metadata -> metadata.split(RemoteSegmentStoreDirectory.UploadedSegmentMetadata.SEPARATOR)[1])
            .collect(Collectors.toSet());

        // Get the cache after deletion
        Map<String, RemoteSegmentStoreDirectory.UploadedSegmentMetadata> cacheBefore = remoteSegmentStoreDirectory
            .getSegmentsUploadedToRemoteStore();

        // Execute deletion
        remoteSegmentStoreDirectory.deleteStaleSegmentsAsync(2);

        // Verify that deleteFiles was called with the batch of files (order-independent)
        assertBusy(() -> {
            verify(remoteDataDirectory).deleteFiles(argThat(files -> files != null && new HashSet<>(files).equals(expectedFilesToDelete)));
            assertThat(remoteSegmentStoreDirectory.canDeleteStaleCommits.get(), is(true));
        });

        // Verify metadata file was deleted
        verify(remoteMetadataDirectory).deleteFile(metadataFilename3);
    }

    public void testDeleteStaleSegmentsBatchesDeletions_cache() throws Exception {
        Map<String, Map<String, String>> metadataFilenameContentMapping = populateMetadata();
        remoteSegmentStoreDirectory.init();

        // Collect expected files to be deleted
        Set<String> expectedFilesToDelete = metadataFilenameContentMapping.get(metadataFilename)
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
        verify(remoteMetadataDirectory).deleteFile(metadataFilename3);

        // Get the cache after deletion
        Map<String, RemoteSegmentStoreDirectory.UploadedSegmentMetadata> cacheAfter = remoteSegmentStoreDirectory
            .getSegmentsUploadedToRemoteStore();

        assertEquals(0, cacheAfter.size());
    }

    /**
     * Test error handling maintains existing behavior when batch deletion fails
     * Validates that when deleteFiles throws an exception, the metadata file is not deleted
     * and the cache remains consistent
     */
    public void testDeleteStaleSegmentsBatchDeletionErrorHandling() throws Exception {
        Map<String, Map<String, String>> metadataFilenameContentMapping = populateMetadata();
        remoteSegmentStoreDirectory.init();

        // Collect files that will be attempted to delete
        Set<String> filesToDelete = metadataFilenameContentMapping.get(metadataFilename)
            .values()
            .stream()
            .map(metadata -> metadata.split(RemoteSegmentStoreDirectory.UploadedSegmentMetadata.SEPARATOR)[1])
            .collect(Collectors.toSet());

        // Make deleteFiles throw an exception for any collection that matches our expected files
        doThrow(new IOException("Batch deletion failed")).when(remoteDataDirectory).deleteFiles(org.mockito.ArgumentMatchers.any());

        // Execute deletion
        remoteSegmentStoreDirectory.deleteStaleSegmentsAsync(0);

        // Wait for async operation to complete
        assertBusy(() -> assertThat(remoteSegmentStoreDirectory.canDeleteStaleCommits.get(), is(true)));

        // Verify that metadata file was NOT deleted due to the error
        verify(remoteMetadataDirectory, times(0)).deleteFile(metadataFilename);

        // Verify cache still contains the files (they weren't successfully deleted)
        Map<String, RemoteSegmentStoreDirectory.UploadedSegmentMetadata> cache = remoteSegmentStoreDirectory
            .getSegmentsUploadedToRemoteStore();

        for (String localFile : metadataFilenameContentMapping.get(metadataFilename).keySet()) {
            if (localFile.contains("segments")) {
                assertTrue("File " + localFile + " should still be in cache after failed deletion", cache.containsKey(localFile));
            }
        }
    }

    public void testSegmentMetadataCurrentVersion() {
        /*
          This is a fake test which will fail whenever the CURRENT_VERSION is incremented.
          This is to bring attention of the author towards backward compatibility of metadata files.
          If there is any breaking change the author needs to specify how old metadata file will be supported after
          this change
          If author doesn't want to support old metadata files. Then this can be ignored.
          After taking appropriate action, fix this test by setting the correct version here
         */
        assertEquals(RemoteSegmentMetadata.CURRENT_VERSION, 2);
    }

    private void indexDocs(int startDocId, int numberOfDocs) throws IOException {
        for (int i = startDocId; i < startDocId + numberOfDocs; i++) {
            indexDoc(indexShard, "_doc", Integer.toString(i));
        }
    }

    public void testMetadataFileNameOrder() {
        String file1 = RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilename(15, 21, 23, 1, 1, "");
        String file2 = RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilename(15, 38, 38, 1, 1, "");
        String file3 = RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilename(18, 12, 26, 1, 1, "");
        String file4 = RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilename(15, 38, 32, 10, 1, "");
        String file5 = RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilename(15, 38, 32, 1, 1, "");
        String file6 = RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilename(15, 38, 32, 5, 1, "");

        List<String> actualList = new ArrayList<>(List.of(file1, file2, file3, file4, file5, file6));
        actualList.sort(String::compareTo);

        assertEquals(List.of(file3, file2, file4, file6, file5, file1), actualList);

        long count = file1.chars().filter(ch -> ch == SEPARATOR.charAt(0)).count();
        // There should not be any `_` in mdFile name as it is used a separator .
        assertEquals(14, count);
    }

    public void testInitializeToSpecificTimestampNoMetadataFiles() throws IOException {
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                Integer.MAX_VALUE
            )
        ).thenReturn(new ArrayList<>());
        assertNull(remoteSegmentStoreDirectory.initializeToSpecificTimestamp(1234L));
    }

    public void testInitializeToSpecificTimestampNoMdMatchingTimestamp() throws IOException {
        String metadataPrefix = "metadata__1__2__3__4__5__";
        List<String> metadataFiles = new ArrayList<>();
        metadataFiles.add(metadataPrefix + RemoteStoreUtils.invertLong(2000));
        metadataFiles.add(metadataPrefix + RemoteStoreUtils.invertLong(3000));
        metadataFiles.add(metadataPrefix + RemoteStoreUtils.invertLong(4000));

        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                Integer.MAX_VALUE
            )
        ).thenReturn(metadataFiles);
        assertNull(remoteSegmentStoreDirectory.initializeToSpecificTimestamp(1234L));
    }

    public void testInitializeToSpecificTimestampMatchingMdFile() throws IOException {
        String metadataPrefix = "metadata__1__2__3__4__5__";
        List<String> metadataFiles = new ArrayList<>();
        metadataFiles.add(metadataPrefix + RemoteStoreUtils.invertLong(1000) + "__1");
        metadataFiles.add(metadataPrefix + RemoteStoreUtils.invertLong(2000) + "__1");
        metadataFiles.add(metadataPrefix + RemoteStoreUtils.invertLong(3000) + "__1");

        Map<String, String> metadata = new HashMap<>();
        metadata.put("_0.cfe", "_0.cfe::_0.cfe__" + UUIDs.base64UUID() + "::1234::512::" + Version.LATEST.major);
        metadata.put("_0.cfs", "_0.cfs::_0.cfs__" + UUIDs.base64UUID() + "::2345::1024::" + Version.LATEST.major);

        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                Integer.MAX_VALUE
            )
        ).thenReturn(metadataFiles);
        when(remoteMetadataDirectory.getBlobStream(metadataPrefix + RemoteStoreUtils.invertLong(1000) + "__1")).thenReturn(
            createMetadataFileBytes(metadata, indexShard.getLatestReplicationCheckpoint(), segmentInfos)
        );

        RemoteSegmentMetadata remoteSegmentMetadata = remoteSegmentStoreDirectory.initializeToSpecificTimestamp(1234L);
        assertNotNull(remoteSegmentMetadata);
        Map<String, RemoteSegmentStoreDirectory.UploadedSegmentMetadata> uploadedSegments = remoteSegmentStoreDirectory
            .getSegmentsUploadedToRemoteStore();
        assertEquals(2, uploadedSegments.size());
        assertTrue(uploadedSegments.containsKey("_0.cfe"));
        assertTrue(uploadedSegments.containsKey("_0.cfs"));
    }

    // ═══════════════════════════════════════════════════════════════
    // Tests for new CatalogSnapshot-based uploadMetadata
    // ═══════════════════════════════════════════════════════════════

    public void testUploadMetadataWithCatalogSnapshot() throws IOException {
        indexDocs(142364, 5);
        flushShard(indexShard, true);
        SegmentInfos segInfos = indexShard.store().readLastCommittedSegmentsInfo();
        long primaryTerm = indexShard.getLatestReplicationCheckpoint().getPrimaryTerm();
        String primaryTermLong = RemoteStoreUtils.invertLong(primaryTerm);
        long generation = segInfos.getGeneration();
        String generationLong = RemoteStoreUtils.invertLong(generation);
        String latestMetadataFileName = "metadata__" + primaryTermLong + "__" + generationLong + "__abc";
        List<String> metadataFiles = List.of(latestMetadataFileName);
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                METADATA_FILES_TO_FETCH
            )
        ).thenReturn(metadataFiles);
        Map<String, Map<String, String>> metadataFilenameContentMapping = Map.of(
            latestMetadataFileName,
            getDummyMetadata("_0", (int) generation)
        );
        when(remoteMetadataDirectory.getBlobStream(latestMetadataFileName)).thenReturn(
            createMetadataFileBytes(
                metadataFilenameContentMapping.get(latestMetadataFileName),
                indexShard.getLatestReplicationCheckpoint(),
                segmentInfos
            )
        );

        remoteSegmentStoreDirectory.init();

        Directory storeDirectory = mock(Directory.class);
        BytesStreamOutput output = new BytesStreamOutput();
        IndexOutput indexOutput = new OutputStreamIndexOutput("segment metadata", "metadata output stream", output, 4096);
        when(storeDirectory.createOutput(startsWith("metadata__" + primaryTermLong + "__" + generationLong), eq(IOContext.DEFAULT)))
            .thenReturn(indexOutput);

        // Create CatalogSnapshot from SegmentInfos
        SegmentInfosCatalogSnapshot catalogSnapshot = new SegmentInfosCatalogSnapshot(segInfos);

        remoteSegmentStoreDirectory.uploadMetadata(
            segInfos.files(true),
            catalogSnapshot,
            storeDirectory,
            generation,
            indexShard.getLatestReplicationCheckpoint(),
            "",
            snapshot -> new byte[0]
        );

        verify(remoteMetadataDirectory).copyFrom(
            eq(storeDirectory),
            startsWith("metadata__" + primaryTermLong + "__" + generationLong),
            startsWith("metadata__" + primaryTermLong + "__" + generationLong),
            eq(IOContext.DEFAULT)
        );
    }

    public void testUploadMetadataWithCatalogSnapshot_MissingSegment() throws IOException {
        populateMetadata();
        remoteSegmentStoreDirectory.init();

        Directory storeDirectory = mock(Directory.class);
        IndexOutput indexOutput = mock(IndexOutput.class);

        String generation = RemoteStoreUtils.invertLong(segmentInfos.getGeneration());
        long primaryTermLong = indexShard.getLatestReplicationCheckpoint().getPrimaryTerm();
        String primaryTerm = RemoteStoreUtils.invertLong(primaryTermLong);
        when(storeDirectory.createOutput(startsWith("metadata__" + primaryTerm + "__" + generation), eq(IOContext.DEFAULT))).thenReturn(
            indexOutput
        );

        SegmentInfosCatalogSnapshot catalogSnapshot = new SegmentInfosCatalogSnapshot(segmentInfos);

        Collection<String> segmentFiles = List.of("_123.si");
        assertThrows(
            NoSuchFileException.class,
            () -> remoteSegmentStoreDirectory.uploadMetadata(
                segmentFiles,
                catalogSnapshot,
                storeDirectory,
                12L,
                indexShard.getLatestReplicationCheckpoint(),
                "",
                snapshot -> new byte[0]
            )
        );
        verify(indexOutput).close();
    }

    // ═══════════════════════════════════════════════════════════════
    // Tests for UploadedSegmentMetadata with format-aware filenames
    // ═══════════════════════════════════════════════════════════════

    public void testUploadedSegmentMetadataFromString_WithFormatDelimiter() {
        // Format: originalFilename::uploadedFilename::checksum::length::writtenByMajor
        // Where originalFilename uses "/" convention (e.g., "parquet/_0.parquet")
        String metadataString = "parquet/_0.parquet::_0.parquet__UUID1::checksum456::200::" + Version.LATEST.major;
        RemoteSegmentStoreDirectory.UploadedSegmentMetadata metadata = RemoteSegmentStoreDirectory.UploadedSegmentMetadata.fromString(
            metadataString
        );

        assertEquals("parquet/_0.parquet", metadata.getOriginalFilename());
        assertEquals("_0.parquet__UUID1", metadata.getUploadedFilename());
        assertEquals("checksum456", metadata.getChecksum());
        assertEquals(200, metadata.getLength());
    }

    public void testUploadedSegmentMetadataToString_WithFormatDelimiter() {
        RemoteSegmentStoreDirectory.UploadedSegmentMetadata metadata = new RemoteSegmentStoreDirectory.UploadedSegmentMetadata(
            "parquet/_0.parquet",
            "_0.parquet__UUID1",
            "checksum456",
            200
        );
        metadata.setWrittenByMajor(Version.LATEST.major);

        String result = metadata.toString();
        assertTrue("toString should contain parquet/", result.contains("parquet/_0.parquet"));
        assertTrue("toString should contain uploaded filename", result.contains("_0.parquet__UUID1"));

        // Verify round-trip
        RemoteSegmentStoreDirectory.UploadedSegmentMetadata parsed = RemoteSegmentStoreDirectory.UploadedSegmentMetadata.fromString(result);
        assertEquals("parquet/_0.parquet", parsed.getOriginalFilename());
        assertEquals("_0.parquet__UUID1", parsed.getUploadedFilename());
    }

    // ═══════════════════════════════════════════════════════════════
    // Tests for readLatestNMetadataFiles
    // ═══════════════════════════════════════════════════════════════

    public void testReadLatestNMetadataFiles_Empty() throws IOException {
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                3
            )
        ).thenReturn(new ArrayList<>());

        Map<String, RemoteSegmentMetadata> result = remoteSegmentStoreDirectory.readLatestNMetadataFiles(3);
        assertNotNull(result);
        assertEquals(0, result.size());
    }

    public void testReadLatestNMetadataFiles_SingleFile() throws IOException {
        populateMetadata();

        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                1
            )
        ).thenReturn(List.of(metadataFilename));

        Map<String, RemoteSegmentMetadata> result = remoteSegmentStoreDirectory.readLatestNMetadataFiles(1);
        assertNotNull(result);
        assertEquals(1, result.size());
        assertTrue(result.containsKey(metadataFilename));
    }

    public void testMarkMergedSegmentPendingDownload() {
        String localSegmentName1 = "_1.si";
        String remoteSegmentName1 = "_1.si__uuid";
        String localSegmentName2 = "_1.dvd";
        String remoteSegmentName2 = "_1.dvd__uuid";
        remoteSegmentStoreDirectory.markMergedSegmentsPendingDownload(
            Map.of(localSegmentName1, remoteSegmentName1, localSegmentName2, remoteSegmentName2)
        );

        assertTrue(remoteSegmentStoreDirectory.isMergedSegmentPendingDownload(localSegmentName1));
        assertTrue(remoteSegmentStoreDirectory.isMergedSegmentPendingDownload(localSegmentName2));
        assertFalse(remoteSegmentStoreDirectory.isMergedSegmentPendingDownload("_3.si"));
        assertEquals(remoteSegmentName1, remoteSegmentStoreDirectory.getExistingRemoteFilename(localSegmentName1));
        assertEquals(remoteSegmentName2, remoteSegmentStoreDirectory.getExistingRemoteFilename(localSegmentName2));

        remoteSegmentStoreDirectory.unmarkMergedSegmentsPendingDownload(Set.of(localSegmentName1));
        assertFalse(remoteSegmentStoreDirectory.isMergedSegmentPendingDownload(localSegmentName1));
        assertNull(remoteSegmentStoreDirectory.getExistingRemoteFilename(localSegmentName1));
    }

    private static class WrapperIndexOutput extends IndexOutput {
        public IndexOutput indexOutput;

        public WrapperIndexOutput(IndexOutput indexOutput) {
            super(indexOutput.toString(), indexOutput.getName());
            this.indexOutput = indexOutput;
        }

        @Override
        public final void writeByte(byte b) throws IOException {
            this.indexOutput.writeByte(b);
        }

        @Override
        public final void writeBytes(byte[] b, int offset, int length) throws IOException {
            this.indexOutput.writeBytes(b, offset, length);
        }

        @Override
        public void writeShort(short i) throws IOException {
            this.indexOutput.writeShort(i);
        }

        @Override
        public void writeInt(int i) throws IOException {
            this.indexOutput.writeInt(i);
        }

        @Override
        public void writeLong(long i) throws IOException {
            this.indexOutput.writeLong(i);
        }

        @Override
        public void close() throws IOException {
            this.indexOutput.close();
        }

        @Override
        public final long getFilePointer() {
            return this.indexOutput.getFilePointer();
        }

        @Override
        public long getChecksum() throws IOException {
            return this.indexOutput.getChecksum();
        }
    }

    /**
     * Verifies that {@code remoteDirectoryCleanup} with a non-null {@code IndexMetadata} having the
     * pluggable data format setting enabled constructs an {@link IndexSettings} with
     * {@code isPluggableDataFormatEnabled() == true} and passes it to the 8-arg {@code newDirectory}.
     * Guards against regressions where the IndexMetadata is not propagated through the cleanup path.
     */
    @LockFeatureFlag(FeatureFlags.PLUGGABLE_DATAFORMAT_EXPERIMENTAL_FLAG)
    public void testCleanupAsyncWithDataFormatAwareIndexMetadata() throws Exception {
        populateMetadata();
        RemoteSegmentStoreDirectoryFactory factory = mock(RemoteSegmentStoreDirectoryFactory.class);
        RemoteSegmentStoreDirectory remoteDir = new RemoteSegmentStoreDirectory(
            remoteDataDirectory,
            remoteMetadataDirectory,
            mdLockManager,
            threadPool,
            indexShard.shardId(),
            new HashMap<>()
        );
        when(factory.newDirectory(any(), any(), any(), any(), nullable(String.class), eq(false), eq(false), any())).thenReturn(remoteDir);

        String indexUUID = "test-idx-uuid";
        ShardId shardId = new ShardId(Index.UNKNOWN_INDEX_NAME, indexUUID, 0);
        RemoteStorePathStrategy pathStrategy = new RemoteStorePathStrategy(PathType.FIXED);

        IndexMetadata indexMetadata = IndexMetadata.builder("test-index")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, org.opensearch.Version.CURRENT)
                    .put(IndexMetadata.SETTING_INDEX_UUID, indexUUID)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put("index.pluggable.dataformat.enabled", true)
            )
            .build();

        RemoteSegmentStoreDirectory.remoteDirectoryCleanup(factory, "test-repo", indexUUID, shardId, pathStrategy, false, indexMetadata);

        ArgumentCaptor<IndexSettings> captor = ArgumentCaptor.forClass(IndexSettings.class);
        verify(factory).newDirectory(
            eq("test-repo"),
            eq(indexUUID),
            eq(shardId),
            eq(pathStrategy),
            eq(null),
            eq(false),
            eq(false),
            captor.capture()
        );
        assertTrue("IndexSettings should have pluggable data format enabled", captor.getValue().isPluggableDataFormatEnabled());
    }

    /**
     * Stubs a remote metadata prefix that holds {@code totalFiles} metadata files, newest first. A listing returns the
     * newest remaining files up to its limit. {@code deleteFile} removes the file from the prefix. Each file gets the
     * segments in {@code contentOverrides} if present, else distinct dummy segments.
     *
     * @return the live list of remaining metadata filenames, newest first
     */
    List<String> stubPagedMetadataPrefix(int totalFiles, Map<Integer, Map<String, String>> contentOverrides) throws IOException {
        final List<String> remaining = new ArrayList<>();
        for (int i = 0; i < totalFiles; i++) {
            final String filename = RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilename(
                100L,
                1000L - i,        // generation: descending, so lexicographic order is newest first
                34L,
                1L + i,
                1,
                "node-1",
                2_000_000L - i    // creationTimestamp: older files have smaller timestamps
            );
            remaining.add(filename);
            final Map<String, String> content = contentOverrides.getOrDefault(i, getDummyMetadata("_" + i, i + 1));
            when(remoteMetadataDirectory.getBlobStream(filename)).thenAnswer(
                I -> createMetadataFileBytes(content, indexShard.getLatestReplicationCheckpoint(), segmentInfos)
            );
        }
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                eq(RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX),
                anyInt()
            )
        ).thenAnswer(I -> new ArrayList<>(remaining.subList(0, Math.min((int) I.getArgument(1), remaining.size()))));
        Mockito.doAnswer(I -> remaining.remove((String) I.getArgument(0))).when(remoteMetadataDirectory).deleteFile(anyString());
        return remaining;
    }

    /**
     * The tests that call this expect no file to be kept by pinned timestamps. With pinned timestamps on, the last
     * fetch pins the newest metadata file; {@code RemoteSegmentStoreDirectoryWithPinnedTimestampTests} covers that.
     */
    private static void assumePinnedTimestampsDisabled() {
        assumeFalse("pinned timestamps keep the newest metadata file", RemoteStoreSettings.isPinnedTimestampsEnabled());
    }

    private static Set<String> uploadedFilenames(Map<String, String> segmentMetadata) {
        final Set<String> uploaded = new HashSet<>();
        for (String value : segmentMetadata.values()) {
            uploaded.add(RemoteSegmentStoreDirectory.UploadedSegmentMetadata.fromString(value).getUploadedFilename());
        }
        return uploaded;
    }

    /**
     * Asserts that the paged cleanup deletes every metadata file of a prefix larger than one page, lists only bounded
     * pages, and stops after the first page that is not truncated.
     */
    public void testDeleteStaleSegmentsInPages_deletesAllMetadataFilesAcrossPages() throws Exception {
        assumePinnedTimestampsDisabled();
        remoteSegmentStoreDirectory.init();
        final List<String> remaining = stubPagedMetadataPrefix(7, Map.of());
        final List<String> allFiles = new ArrayList<>(remaining);
        when(mdLockManager.fetchLockedMetadataFiles(any())).thenReturn(Collections.emptySet());

        remoteSegmentStoreDirectory.deleteStaleSegmentsInPages(3);

        assertTrue("every metadata file must be deleted, remaining: " + remaining, remaining.isEmpty());
        for (String filename : allFiles) {
            verify(remoteMetadataDirectory).deleteFile(filename);
        }
        // 7 files, page 3, one file kept per truncated page: [0,1,2] [2,3,4] [4,5,6] [6]
        verify(remoteMetadataDirectory, times(4)).listFilesByPrefixInLexicographicOrder(
            RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
            3
        );
        verify(remoteMetadataDirectory, Mockito.never()).listFilesByPrefixInLexicographicOrder(
            RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
            Integer.MAX_VALUE
        );
    }

    /**
     * Asserts that a prefix smaller than one page is cleaned in a single listing, the same as the unbounded call.
     */
    public void testDeleteStaleSegmentsInPages_prefixSmallerThanPage_listsOnce() throws Exception {
        assumePinnedTimestampsDisabled();
        remoteSegmentStoreDirectory.init();
        final List<String> remaining = stubPagedMetadataPrefix(2, Map.of());
        when(mdLockManager.fetchLockedMetadataFiles(any())).thenReturn(Collections.emptySet());

        remoteSegmentStoreDirectory.deleteStaleSegmentsInPages(3);

        assertTrue(remaining.isEmpty());
        verify(remoteMetadataDirectory, times(1)).listFilesByPrefixInLexicographicOrder(
            RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
            3
        );
    }

    /**
     * Asserts that locked metadata files survive the paged cleanup and that all other files are deleted.
     */
    public void testDeleteStaleSegmentsInPages_keepsLockedFilesAndDeletesTheRest() throws Exception {
        assumePinnedTimestampsDisabled();
        remoteSegmentStoreDirectory.init();
        final List<String> remaining = stubPagedMetadataPrefix(6, Map.of());
        final String locked = remaining.get(1);
        when(mdLockManager.fetchLockedMetadataFiles(any())).thenReturn(Set.of(locked));

        remoteSegmentStoreDirectory.deleteStaleSegmentsInPages(3);

        assertEquals(List.of(locked), remaining);
        verify(remoteMetadataDirectory, Mockito.never()).deleteFile(locked);
    }

    /**
     * Asserts that the paged cleanup stops when a page deletes nothing, here because every listed file is locked or
     * is the file kept at the end of a truncated page. Guards against an endless loop.
     */
    public void testDeleteStaleSegmentsInPages_stopsWhenPageDeletesNothing() throws Exception {
        remoteSegmentStoreDirectory.init();
        final List<String> remaining = stubPagedMetadataPrefix(5, Map.of());
        when(mdLockManager.fetchLockedMetadataFiles(any())).thenReturn(Set.of(remaining.get(0), remaining.get(1)));

        remoteSegmentStoreDirectory.deleteStaleSegmentsInPages(3);

        assertEquals(5, remaining.size());
        verify(remoteMetadataDirectory, times(1)).listFilesByPrefixInLexicographicOrder(
            RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
            3
        );
        verify(remoteMetadataDirectory, Mockito.never()).deleteFile(anyString());
    }

    /**
     * Asserts that the paged cleanup stops when segment deletes fail, so a persistent remote-store error cannot loop.
     */
    public void testDeleteStaleSegmentsInPages_stopsWhenSegmentDeletesFail() throws Exception {
        remoteSegmentStoreDirectory.init();
        final List<String> remaining = stubPagedMetadataPrefix(5, Map.of());
        when(mdLockManager.fetchLockedMetadataFiles(any())).thenReturn(Collections.emptySet());
        doThrow(new IOException("delete failed")).when(remoteDataDirectory).deleteFiles(any());

        remoteSegmentStoreDirectory.deleteStaleSegmentsInPages(3);

        assertEquals(5, remaining.size());
        verify(remoteMetadataDirectory, times(1)).listFilesByPrefixInLexicographicOrder(
            RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
            3
        );
        verify(remoteMetadataDirectory, Mockito.never()).deleteFile(anyString());
    }

    /**
     * Asserts that the paged cleanup stops when the lock files cannot be fetched, and deletes nothing.
     */
    public void testDeleteStaleSegmentsInPages_stopsWhenLockFetchFails() throws Exception {
        remoteSegmentStoreDirectory.init();
        final List<String> remaining = stubPagedMetadataPrefix(5, Map.of());
        when(mdLockManager.fetchLockedMetadataFiles(any())).thenThrow(new IOException("lock listing failed"));

        remoteSegmentStoreDirectory.deleteStaleSegmentsInPages(3);

        assertEquals(5, remaining.size());
        verify(remoteMetadataDirectory, times(1)).listFilesByPrefixInLexicographicOrder(
            RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
            3
        );
        verify(remoteDataDirectory, Mockito.never()).deleteFiles(any());
    }

    /**
     * Asserts that segments shared with a locked metadata file past the first page are never deleted. The listing of
     * the first page cannot see the locked file, so the oldest file of that page must protect the shared segments.
     */
    @SuppressWarnings("unchecked")
    public void testDeleteStaleSegmentsInPages_keepsSegmentsSharedWithLockedFilePastThePage() throws Exception {
        assumePinnedTimestampsDisabled();
        remoteSegmentStoreDirectory.init();
        final Map<String, String> shared = getDummyMetadata("_shared", 99);
        final Map<String, String> file2 = new HashMap<>(getDummyMetadata("_2", 3));
        file2.putAll(shared);
        final Map<String, String> file3 = new HashMap<>(getDummyMetadata("_3", 4));
        file3.putAll(shared);
        final List<String> remaining = stubPagedMetadataPrefix(4, Map.of(2, file2, 3, file3));
        final String lockedPastFirstPage = remaining.get(3);
        when(mdLockManager.fetchLockedMetadataFiles(any())).thenReturn(Set.of(lockedPastFirstPage));

        remoteSegmentStoreDirectory.deleteStaleSegmentsInPages(3);

        assertEquals(List.of(lockedPastFirstPage), remaining);
        final ArgumentCaptor<List<String>> deleted = ArgumentCaptor.forClass(List.class);
        verify(remoteDataDirectory, Mockito.atLeastOnce()).deleteFiles(deleted.capture());
        final Set<String> sharedUploaded = uploadedFilenames(shared);
        for (List<String> batch : deleted.getAllValues()) {
            for (String file : batch) {
                assertFalse("shared segment " + file + " must not be deleted", sharedUploaded.contains(file));
            }
        }
        // the unique segments of the deleted file 2 are deleted
        final Set<String> deletedAll = new HashSet<>();
        deleted.getAllValues().forEach(deletedAll::addAll);
        assertTrue(deletedAll.containsAll(uploadedFilenames(getUniqueEntries(file2, shared))));
    }

    private static Map<String, String> getUniqueEntries(Map<String, String> all, Map<String, String> shared) {
        final Map<String, String> unique = new HashMap<>(all);
        unique.keySet().removeAll(shared.keySet());
        return unique;
    }

    /**
     * Asserts that {@code remoteDirectoryCleanup} without force clean uses the paged listing with
     * {@link RemoteSegmentStoreDirectory#REMOTE_DIRECTORY_CLEANUP_LISTING_LIMIT}, never the unbounded listing, and then
     * deletes the empty directory.
     */
    public void testRemoteDirectoryCleanup_usesPagedListing() throws Exception {
        assumePinnedTimestampsDisabled();
        remoteSegmentStoreDirectory.init();
        final List<String> remaining = stubPagedMetadataPrefix(3, Map.of());
        when(mdLockManager.fetchLockedMetadataFiles(any())).thenReturn(Collections.emptySet());
        final RemoteSegmentStoreDirectoryFactory factory = mock(RemoteSegmentStoreDirectoryFactory.class);
        when(factory.newDirectory(any(), any(), any(), any(), nullable(String.class), eq(false), eq(false), any())).thenReturn(
            remoteSegmentStoreDirectory
        );
        final ShardId shardId = new ShardId(Index.UNKNOWN_INDEX_NAME, "test-idx-uuid", 0);

        RemoteSegmentStoreDirectory.remoteDirectoryCleanup(
            factory,
            "test-repository",
            "test-idx-uuid",
            shardId,
            new RemoteStorePathStrategy(PathType.FIXED),
            false,
            null
        );

        assertTrue(remaining.isEmpty());
        verify(remoteMetadataDirectory).listFilesByPrefixInLexicographicOrder(
            RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
            RemoteSegmentStoreDirectory.REMOTE_DIRECTORY_CLEANUP_LISTING_LIMIT
        );
        verify(remoteMetadataDirectory, Mockito.never()).listFilesByPrefixInLexicographicOrder(
            RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
            Integer.MAX_VALUE
        );
        verify(remoteMetadataDirectory).delete();
        verify(remoteDataDirectory).delete();
        verify(mdLockManager).delete();
    }
}
