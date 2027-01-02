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
import org.opensearch.common.CheckedFunction;
import org.opensearch.common.CheckedRunnable;
import org.opensearch.common.UUIDs;
import org.opensearch.common.blobstore.AsyncMultiStreamBlobContainer;
import org.opensearch.common.blobstore.stream.write.WriteContext;
import org.opensearch.common.io.VersionedCodecStreamWrapper;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.lucene.store.ByteArrayIndexInput;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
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
import org.opensearch.index.store.RemoteSegmentStoreDirectory.MetadataFilenameUtils;
import org.opensearch.index.store.lockmanager.RemoteStoreMetadataLockManager;
import org.opensearch.index.store.remote.metadata.RemoteSegmentMetadata;
import org.opensearch.index.store.remote.metadata.RemoteSegmentMetadataHandlerFactory;
import org.opensearch.indices.RemoteStoreSettings;
import org.opensearch.node.remotestore.RemoteStorePinnedTimestampService;
import org.opensearch.test.MockLogAppender;
import org.opensearch.test.junit.annotations.TestLogging;
import org.opensearch.threadpool.ThreadPool;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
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
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.startsWith;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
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

    /**
     * Stubs the commit-prefix lookup that {@code getMetadataFileForCommit} performs, so the given commit resolves to
     * the given metadata file(s).
     */
    private void stubCommitLookup(long primaryTerm, long generation, List<String> resolvesTo) throws IOException {
        when(
            remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.getMetadataFilePrefixForCommit(primaryTerm, generation),
                1
            )
        ).thenReturn(resolvesTo);
    }

    private Map<String, String> uploadedFilenamesSnapshot() {
        Map<String, String> snapshot = new HashMap<>();
        remoteSegmentStoreDirectory.getSegmentsUploadedToRemoteStore()
            .forEach((luceneName, metadata) -> snapshot.put(luceneName, metadata.getUploadedFilename()));
        return snapshot;
    }

    public void testReadSegmentsForCommitReturnsThatCommitsMapping() throws IOException {
        Map<String, Map<String, String>> contentByMetadataFile = populateMetadata();
        // metadataFilename2 is primary term 12, generation 13; metadataFilename is 12/23 and is the latest.
        stubCommitLookup(12, 13, List.of(metadataFilename2));

        Map<String, RemoteSegmentStoreDirectory.UploadedSegmentMetadata> resolved = remoteSegmentStoreDirectory.readSegmentsForCommit(
            12,
            13
        );

        Map<String, String> expected = contentByMetadataFile.get(metadataFilename2);
        assertEquals(expected.keySet(), resolved.keySet());
        for (Map.Entry<String, String> entry : expected.entrySet()) {
            RemoteSegmentStoreDirectory.UploadedSegmentMetadata expectedMetadata = RemoteSegmentStoreDirectory.UploadedSegmentMetadata
                .fromString(entry.getValue());
            RemoteSegmentStoreDirectory.UploadedSegmentMetadata actualMetadata = resolved.get(entry.getKey());
            // The uploaded blob name is the whole point: it is not derivable from the Lucene name.
            assertEquals(expectedMetadata.getUploadedFilename(), actualMetadata.getUploadedFilename());
            assertEquals(expectedMetadata.getChecksum(), actualMetadata.getChecksum());
            assertEquals(expectedMetadata.getLength(), actualMetadata.getLength());
        }
    }

    public void testReadSegmentsForCommitDisagreesWithTheLatestCommit() throws IOException {
        Map<String, Map<String, String>> contentByMetadataFile = populateMetadata();
        remoteSegmentStoreDirectory.init(); // initialises to metadataFilename, i.e. generation 23
        stubCommitLookup(12, 13, List.of(metadataFilename2));

        Map<String, RemoteSegmentStoreDirectory.UploadedSegmentMetadata> latest = remoteSegmentStoreDirectory
            .getSegmentsUploadedToRemoteStore();
        Map<String, RemoteSegmentStoreDirectory.UploadedSegmentMetadata> atCommit = remoteSegmentStoreDirectory.readSegmentsForCommit(
            12,
            13
        );

        // Confirm the premise of the method: the two views really do differ, so resolving an older commit through the
        // live map would address the wrong blobs.
        //
        // Note the fixture's two unrelated generation numbers. populateMetadata maps metadataFilename (whose *name*
        // encodes generation 23) to getDummyMetadata("_0", 1), so its *content* names segments_1; metadataFilename2
        // (name generation 13) carries segments_2. The assertions below are about the content.
        assertTrue("latest commit should carry its own segments file", latest.containsKey("segments_1"));
        assertTrue("the resolved commit should carry its own segments file", atCommit.containsKey("segments_2"));
        assertFalse("the resolved commit must not carry the latest commit's segments file", atCommit.containsKey("segments_1"));

        // Same Lucene name, different blob, because a fresh UUID is minted on every upload.
        String expectedAtCommit = RemoteSegmentStoreDirectory.UploadedSegmentMetadata.fromString(
            contentByMetadataFile.get(metadataFilename2).get("_0.cfs")
        ).getUploadedFilename();
        assertEquals(expectedAtCommit, atCommit.get("_0.cfs").getUploadedFilename());
        assertNotEquals(latest.get("_0.cfs").getUploadedFilename(), atCommit.get("_0.cfs").getUploadedFilename());
    }

    public void testReadSegmentsForCommitLeavesCurrentViewAlone() throws IOException {
        populateMetadata();
        remoteSegmentStoreDirectory.init(); // initialises to generation 23
        stubCommitLookup(12, 13, List.of(metadataFilename2));

        Map<String, String> before = uploadedFilenamesSnapshot();
        remoteSegmentStoreDirectory.readSegmentsForCommit(12, 13);
        Map<String, String> after = uploadedFilenamesSnapshot();

        // Unlike initializeToSpecificCommit, this must not replace the map that serves reads, uploads and
        // stale-segment deletion for the live shard.
        assertEquals(before, after);
    }

    public void testReadSegmentsForCommitTakesNoLock() throws IOException {
        populateMetadata();
        stubCommitLookup(12, 13, List.of(metadataFilename2));

        remoteSegmentStoreDirectory.readSegmentsForCommit(12, 13);

        // The whole reason this exists rather than initializeToSpecificCommit, which reads a *locked* metadata file.
        verifyNoInteractions(mdLockManager);
    }

    public void testReadSegmentsForCommitThrowsWhenCommitIsAbsent() throws IOException {
        populateMetadata();
        stubCommitLookup(12, 99, List.of());

        // Expected once a commit has aged out of the retention window; the caller falls back to streaming.
        assertThrows(NoSuchFileException.class, () -> remoteSegmentStoreDirectory.readSegmentsForCommit(12, 99));
    }

    public void testReadSegmentsForCommitThrowsWhenCommitIsAmbiguous() throws IOException {
        populateMetadata();
        stubCommitLookup(12, 13, List.of(metadataFilename2, metadataFilename3));

        assertThrows(IllegalStateException.class, () -> remoteSegmentStoreDirectory.readSegmentsForCommit(12, 13));
    }

    public void testReadSegmentsForCommitReturnsUnmodifiableMap() throws IOException {
        populateMetadata();
        stubCommitLookup(12, 13, List.of(metadataFilename2));

        Map<String, RemoteSegmentStoreDirectory.UploadedSegmentMetadata> resolved = remoteSegmentStoreDirectory.readSegmentsForCommit(
            12,
            13
        );

        assertThrows(UnsupportedOperationException.class, () -> resolved.remove("_0.cfs"));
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

    /** The remote segment store of one shard, in memory, behind mocked remote directories. */
    final class FakeRemoteSegmentStore {
        final TreeMap<String, Map<String, String>> metadata = new TreeMap<>();
        final Set<String> segments = new HashSet<>();
        final Set<String> locks = new HashSet<>();
        final List<long[]> params = new ArrayList<>();
        int maxPageSize = 1000;
        boolean reverseListing;
        int failListingAtPage = -1;
        String failDeleteOfSegment;
        CheckedFunction<Integer, Set<String>, IOException> lockFetch = call -> new HashSet<>(locks);
        int pagedListings;
        int lockFetches;
        final List<String> segmentDeleteRequests = new ArrayList<>();

        FakeRemoteSegmentStore copy() {
            final FakeRemoteSegmentStore copy = new FakeRemoteSegmentStore();
            metadata.forEach((name, content) -> copy.metadata.put(name, new HashMap<>(content)));
            copy.segments.addAll(segments);
            copy.locks.addAll(locks);
            copy.params.addAll(params);
            return copy;
        }

        RemoteSegmentStoreDirectory directory() throws IOException {
            final RemoteDirectory data = mock(RemoteDirectory.class);
            final RemoteDirectory meta = mock(RemoteDirectory.class);
            final RemoteStoreMetadataLockManager lockManager = mock(RemoteStoreMetadataLockManager.class);
            when(meta.listFilesByPrefixInLexicographicOrder(eq(MetadataFilenameUtils.METADATA_PREFIX), anyInt())).thenAnswer(
                i -> metadata.keySet().stream().limit(i.<Integer>getArgument(1)).collect(Collectors.toList())
            );
            when(meta.listFilesByPrefixInLexicographicOrderByPage(eq(MetadataFilenameUtils.METADATA_PREFIX), nullable(String.class), any()))
                .thenAnswer(i -> {
                    pagedListings++;
                    final String startAfter = i.getArgument(1);
                    final CheckedFunction<List<String>, Boolean, IOException> consumer = i.getArgument(2);
                    final var listed = startAfter == null ? metadata : metadata.tailMap(startAfter, false);
                    final List<String> names = new ArrayList<>(reverseListing ? listed.descendingKeySet() : listed.keySet());
                    for (int from = 0, page = 0; from < names.size(); page++) {
                        if (page == failListingAtPage) {
                            throw new IOException("injected listing failure");
                        }
                        final int to = Math.min(names.size(), from + randomIntBetween(1, maxPageSize));
                        if (consumer.apply(new ArrayList<>(names.subList(from, to))) == false) {
                            break;
                        }
                        from = to;
                    }
                    return true;
                });
            when(meta.getBlobStream(anyString())).thenAnswer(
                i -> createMetadataFileBytes(metadata.get(i.getArgument(0)), indexShard.getLatestReplicationCheckpoint(), segmentInfos)
            );
            doAnswer(i -> metadata.remove((String) i.getArgument(0))).when(meta).deleteFile(anyString());
            doAnswer(i -> {
                final List<String> names = i.getArgument(0);
                if (names.contains(failDeleteOfSegment)) {
                    throw new IOException("injected segment delete failure");
                }
                segmentDeleteRequests.addAll(names);
                segments.removeAll(names);
                return null;
            }).when(data).deleteFiles(anyList());
            when(lockManager.fetchLockedMetadataFiles(any())).thenAnswer(i -> lockFetch.apply(lockFetches++));
            return new RemoteSegmentStoreDirectory(data, meta, lockManager, threadPool, indexShard.shardId());
        }

        /** Adds a file of another node with the primary term and generations of an existing file. */
        void addFileOfOtherWriter(int creationIndex) {
            final long[] p = params.get(creationIndex);
            metadata.put(
                MetadataFilenameUtils.getMetadataFilename(p[0], p[1], 1, p[2], 1, "node-other", p[3]),
                new HashMap<>(metadata.firstEntry().getValue())
            );
        }
    }

    private static String segmentEntry(String localName) {
        return localName + "::" + localName + "__" + UUIDs.base64UUID() + "::1000::100::" + Version.LATEST.major;
    }

    /** One node per primary term, so a segment is in consecutive files. The newest {@code recentFiles} are too new for pinned cleanup. */
    FakeRemoteSegmentStore randomFakeStore(int files, int recentFiles) {
        final FakeRemoteSegmentStore store = new FakeRemoteSegmentStore();
        final Map<String, String> live = new HashMap<>();
        final long lastFetch = RemoteStorePinnedTimestampService.getPinnedTimestamps().v1();
        long timestamp = System.currentTimeMillis() - TimeValue.timeValueHours(3).millis();
        long term = 1;
        long generation = 1;
        for (int i = 0; i < files; i++) {
            timestamp += randomIntBetween(0, 1000);
            long fileTimestamp = rarely() ? timestamp + randomLongBetween(-600_000, 600_000) : timestamp;
            if (i >= files - recentFiles) {
                fileTimestamp = lastFetch - (files - i) * 40_000L;
            }
            term += rarely() ? 1 : 0;
            generation += randomBoolean() ? 1 : 0;
            live.keySet().removeIf(name -> randomInt(4) == 0);
            for (int n = randomIntBetween(live.isEmpty() ? 1 : 0, 2); n > 0; n--) {
                final String local = "_" + i + "_" + n + ".cfs";
                live.put(local, segmentEntry(local));
            }
            store.params.add(new long[] { term, generation, i, fileTimestamp });
            store.metadata.put(
                MetadataFilenameUtils.getMetadataFilename(term, generation, 1, i, 1, "node-" + term, fileTimestamp),
                new HashMap<>(live)
            );
        }
        store.metadata.values().forEach(content -> content.values().forEach(value -> store.segments.add(value.split("::")[1])));
        store.metadata.keySet().stream().filter(file -> rarely()).forEach(store.locks::add);
        if (files > 0 && randomBoolean()) {
            store.locks.add(store.metadata.lastKey());
        }
        return store;
    }

    /** Same files and segments left, and no locked file lost a segment. */
    static void assertSameRemoteState(FakeRemoteSegmentStore expected, FakeRemoteSegmentStore actual) {
        assertEquals(expected.metadata.keySet(), actual.metadata.keySet());
        assertEquals(expected.segments, actual.segments);
        for (FakeRemoteSegmentStore store : List.of(expected, actual)) {
            for (String locked : store.locks) {
                for (String value : store.metadata.getOrDefault(locked, Map.of()).values()) {
                    assertTrue(locked + " lost " + value, store.segments.contains(value.split("::")[1]));
                }
            }
        }
    }

    /** @return the message of the writer-conflict failure of the cleanup, or null if it succeeded */
    static String failure(CheckedRunnable<IOException> cleanup) throws IOException {
        try {
            cleanup.run();
            return null;
        } catch (IllegalStateException e) {
            return e.getMessage();
        }
    }

    /** Random histories, some with a writer conflict, with whole listings or one file per listing. */
    public void testDeletedIndexCleanupDeletesSameAsFullList() throws IOException {
        for (int iteration = 0; iteration < 1000; iteration++) {
            final FakeRemoteSegmentStore expected = randomFakeStore(iteration == 0 ? 0 : randomIntBetween(1, 30), 0);
            final boolean conflict = expected.params.size() > 10 && rarely();
            if (conflict) {
                expected.addFileOfOtherWriter(randomIntBetween(0, expected.params.size() - 11));
            }
            final FakeRemoteSegmentStore actual = expected.copy();
            actual.maxPageSize = randomIntBetween(1, 10);
            final long planBytesLimit = iteration > 0 && randomBoolean() ? 1 : Long.MAX_VALUE;
            final int files = expected.metadata.size();
            final String expectedFailure = failure(() -> expected.directory().deleteStaleSegments(0));
            assertEquals(expectedFailure, failure(() -> assertTrue(actual.directory().deleteStaleSegmentsOfDeletedIndex(planBytesLimit))));
            assertSameRemoteState(expected, actual);
            final int deleted = files - expected.metadata.size();
            assertEquals(planBytesLimit == 1 ? Math.max(1, deleted) : 1, actual.pagedListings);
            if (expectedFailure == null && planBytesLimit != 1) {
                assertEquals(expected.lockFetches + (deleted > 0 ? 1 : 0), actual.lockFetches);
                if (conflict == false) {
                    assertEquals(new HashSet<>(actual.segmentDeleteRequests).size(), actual.segmentDeleteRequests.size());
                }
            }
        }
    }

    public void testDeletedIndexCleanupInSeveralPassesDeletesSameAsFullList() throws IOException {
        final FakeRemoteSegmentStore expected = randomFakeStore(randomIntBetween(9000, 12000), 0);
        final FakeRemoteSegmentStore actual = expected.copy();
        actual.maxPageSize = randomIntBetween(100, 1000);
        expected.directory().deleteStaleSegments(0);
        assertTrue(actual.directory().deleteStaleSegmentsOfDeletedIndex(randomIntBetween(3, 1_000)));
        assertSameRemoteState(expected, actual);
        assertTrue("listings " + actual.pagedListings, actual.pagedListings >= 2);
    }

    /** Cases: {lock read, from 0, that fails or first returns a new lock; 1 if that read fails; files deleted}. One file per listing. */
    public void testDeletedIndexCleanupStopsWhenLocksCannotBeReadOrAreAdded() throws IOException {
        for (int[] lockReadFailsDeleted : new int[][] { { 0, 1, 0 }, { 1, 1, 0 }, { 1, 0, 0 }, { 2, 0, 1 } }) {
            final int lockRead = lockReadFailsDeleted[0];
            final FakeRemoteSegmentStore store = randomFakeStore(randomIntBetween(11, 50), 0);
            store.locks.clear();
            final String newlyLocked = store.metadata.lastKey();
            store.lockFetch = call -> {
                if (call == lockRead && lockReadFailsDeleted[1] == 1) {
                    throw new IOException("injected lock read failure");
                }
                return call >= lockRead ? new HashSet<>(Set.of(newlyLocked)) : new HashSet<>();
            };
            final int files = store.metadata.size();
            assertTrue(store.directory().deleteStaleSegmentsOfDeletedIndex(1));
            assertEquals(files - lockReadFailsDeleted[2], store.metadata.size());
        }
    }

    public void testDeletedIndexCleanupDeletesNothingWhenListingFailsOrIsNotSorted() throws IOException {
        for (boolean sorted : new boolean[] { true, false }) {
            final FakeRemoteSegmentStore store = randomFakeStore(randomIntBetween(11, 100), 0);
            store.maxPageSize = 3;
            store.reverseListing = sorted == false;
            store.failListingAtPage = sorted ? randomIntBetween(0, 3) : -1;
            final FakeRemoteSegmentStore before = store.copy();
            final RemoteSegmentStoreDirectory directory = store.directory();
            final long planBytesLimit = randomFrom(1L, Long.MAX_VALUE);
            final Class<? extends Exception> failure = sorted ? IOException.class : IllegalStateException.class;
            expectThrows(failure, () -> directory.deleteStaleSegmentsOfDeletedIndex(planBytesLimit));
            assertSameRemoteState(before, store);
        }
    }

    public void testDeletedIndexCleanupStopsAfterAPassThatDeletesNothing() throws IOException {
        final FakeRemoteSegmentStore store = randomFakeStore(randomIntBetween(11, 60), 0);
        store.locks.clear();
        final FakeRemoteSegmentStore reference = store.copy();
        reference.directory().deleteStaleSegments(0);
        final Map<String, String> firstToDelete = store.metadata.get(
            store.metadata.keySet().stream().filter(file -> reference.metadata.containsKey(file) == false).findFirst().orElseThrow()
        );
        firstToDelete.put("_own.cfs", segmentEntry("_own.cfs"));
        store.failDeleteOfSegment = firstToDelete.get("_own.cfs").split("::")[1];
        store.segments.add(store.failDeleteOfSegment);
        final int files = store.metadata.size();
        assertTrue(store.directory().deleteStaleSegmentsOfDeletedIndex(1));
        assertEquals(files, store.metadata.size());
        assertEquals(1, store.pagedListings);
    }
}
