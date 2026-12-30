/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.indices.recovery;

import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.tests.store.BaseDirectoryWrapper;
import org.apache.lucene.util.Version;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.UUIDs;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.store.Store;
import org.opensearch.index.store.StoreFileMetadata;
import org.opensearch.indices.replication.common.ReplicationLuceneIndex;
import org.opensearch.test.DummyShardLock;
import org.opensearch.test.IndexSettingsModule;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;

public class MultiFileWriterTests extends OpenSearchTestCase {

    private static final ShardId SHARD_ID = new ShardId(new Index("test", "_na_"), 0);
    private static final IndexSettings INDEX_SETTINGS = IndexSettingsModule.newIndexSettings(
        "test",
        Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, org.opensearch.Version.CURRENT).build()
    );

    private Store newFsStore(Path path) throws IOException {
        BaseDirectoryWrapper dir = newFSDirectory(path);
        dir.setCheckIndexOnClose(false);
        return new Store(SHARD_ID, INDEX_SETTINGS, dir, new DummyShardLock(SHARD_ID));
    }

    public void testGetTempNamePreservesShortAndBoundaryNames() throws IOException {
        String prefix = "recovery." + UUIDs.randomBase64UUID() + ".";
        assertEquals(32, prefix.getBytes(StandardCharsets.UTF_8).length);

        try (Store store = newFsStore(createTempDir())) {
            MultiFileWriter writer = new MultiFileWriter(store, new ReplicationLuceneIndex(), prefix, logger, () -> {});
            try {
                // Short filename stays unhashed.
                assertEquals(prefix + "_0.cfs", writer.getTempNameForFile("_0.cfs"));

                // Exact 255-byte prefixed name stays unhashed.
                String maxUnhashedName = "a".repeat(MultiFileWriter.MAX_TEMP_FILE_NAME_BYTES - prefix.length());
                assertEquals(prefix + maxUnhashedName, writer.getTempNameForFile(maxUnhashedName));

                // 256-byte prefixed name switches to bounded hashed name starting with prefix.
                String oneOverName = maxUnhashedName + "b";
                String hashedTempName = writer.getTempNameForFile(oneOverName);
                assertTrue(hashedTempName.startsWith(prefix + "hashed."));
                assertTrue(hashedTempName.getBytes(StandardCharsets.UTF_8).length <= MultiFileWriter.MAX_TEMP_FILE_NAME_BYTES);
                // Deterministic across repeated calls.
                assertEquals(hashedTempName, writer.getTempNameForFile(oneOverName));
                // Distinct long names map to distinct temp names.
                String otherLongName = maxUnhashedName + "c";
                assertNotEquals(hashedTempName, writer.getTempNameForFile(otherLongName));
            } finally {
                writer.close();
            }
        }
    }

    public void testGetTempNameBoundsMultiByteUtf8NamesAndPreservesParent() throws IOException {
        String prefix = "replication." + UUIDs.randomBase64UUID() + ".";
        try (Store store = newFsStore(createTempDir())) {
            MultiFileWriter writer = new MultiFileWriter(store, new ReplicationLuceneIndex(), prefix, logger, () -> {});
            try {
                // 120 2-byte UTF-8 chars = 240 bytes (+ 35-byte prefix = 275 bytes > 255, even though char count is 155).
                String multiByteName = "\u00e9".repeat(120);
                String tempName = writer.getTempNameForFile(multiByteName);
                assertTrue(tempName.startsWith(prefix + "hashed."));
                assertTrue(tempName.getBytes(StandardCharsets.UTF_8).length <= MultiFileWriter.MAX_TEMP_FILE_NAME_BYTES);

                // Subdirectory path is preserved while the leaf file name is bounded.
                String subDirLongFile = Path.of("parquet", "x".repeat(235) + ".pqt").toString();
                String subDirTemp = writer.getTempNameForFile(subDirLongFile);
                Path subDirTempPath = Path.of(subDirTemp);
                assertEquals(Path.of("parquet"), subDirTempPath.getParent());
                assertTrue(subDirTempPath.getFileName().toString().startsWith(prefix + "hashed."));
                assertTrue(
                    subDirTempPath.getFileName()
                        .toString()
                        .getBytes(StandardCharsets.UTF_8).length <= MultiFileWriter.MAX_TEMP_FILE_NAME_BYTES
                );
            } finally {
                writer.close();
            }
        }
    }

    public void testGetTempNameWithEmptyPrefixUnchanged() throws IOException {
        try (Store store = newFsStore(createTempDir())) {
            MultiFileWriter writer = new MultiFileWriter(store, new ReplicationLuceneIndex(), "", logger, () -> {});
            try {
                String longName = "_0_" + "f".repeat(235) + ".vec";
                assertEquals(longName, writer.getTempNameForFile(longName));
            } finally {
                writer.close();
            }
        }
    }

    public void testWriteAndRenameLongFilenameOnRealFilesystem() throws IOException {
        String longFileName = "_0_" + "k".repeat(230) + ".knn";
        assertTrue(longFileName.getBytes(StandardCharsets.UTF_8).length < MultiFileWriter.MAX_TEMP_FILE_NAME_BYTES);

        String prefix = "recovery." + UUIDs.randomBase64UUID() + ".";
        assertTrue((prefix + longFileName).getBytes(StandardCharsets.UTF_8).length > MultiFileWriter.MAX_TEMP_FILE_NAME_BYTES);

        byte[] fileBytes;
        StoreFileMetadata metadata;
        try (Store sourceStore = newFsStore(createTempDir())) {
            try (IndexOutput out = sourceStore.directory().createOutput(longFileName, IOContext.DEFAULT)) {
                CodecUtil.writeHeader(out, "test_codec", 0);
                out.writeString("payload-for-long-segment-file");
                CodecUtil.writeFooter(out);
            }
            long length = sourceStore.directory().fileLength(longFileName);
            fileBytes = new byte[Math.toIntExact(length)];
            String checksum;
            try (IndexInput in = sourceStore.directory().openInput(longFileName, IOContext.READONCE)) {
                in.readBytes(fileBytes, 0, fileBytes.length);
                checksum = Store.digestToString(CodecUtil.retrieveChecksum(in));
            }
            metadata = new StoreFileMetadata(longFileName, length, checksum, Version.LATEST);
        }

        try (Store targetStore = newFsStore(createTempDir())) {
            ReplicationLuceneIndex luceneIndex = new ReplicationLuceneIndex();
            luceneIndex.addFileDetail(longFileName, metadata.length(), false);

            MultiFileWriter writer = new MultiFileWriter(targetStore, luceneIndex, prefix, logger, () -> {});
            try {
                int split = fileBytes.length / 2;
                writer.writeFileChunk(metadata, 0, new BytesArray(fileBytes, 0, split), false);
                writer.writeFileChunk(metadata, split, new BytesArray(fileBytes, split, fileBytes.length - split), true);

                String tempName = writer.getTempNameForFile(longFileName);
                assertTrue(writer.getTempFileNames().containsKey(tempName));
                assertEquals(longFileName, writer.getTempFileNames().get(tempName));

                writer.renameAllTempFiles();
                assertTrue(writer.getTempFileNames().isEmpty());
                assertTrue(Arrays.asList(targetStore.directory().listAll()).contains(longFileName));
                assertFalse(Arrays.asList(targetStore.directory().listAll()).contains(tempName));

                byte[] recoveredBytes = new byte[fileBytes.length];
                try (IndexInput in = targetStore.directory().openInput(longFileName, IOContext.READONCE)) {
                    in.readBytes(recoveredBytes, 0, recoveredBytes.length);
                }
                assertArrayEquals(fileBytes, recoveredBytes);
            } finally {
                writer.close();
            }
        }
    }

    public void testCloseDeletesHashedTempFileOnAbort() throws IOException {
        String longFileName = "_1_" + "m".repeat(230) + ".knn";
        String prefix = "recovery." + UUIDs.randomBase64UUID() + ".";

        try (Store targetStore = newFsStore(createTempDir())) {
            ReplicationLuceneIndex luceneIndex = new ReplicationLuceneIndex();
            StoreFileMetadata metadata = new StoreFileMetadata(longFileName, 100L, "0", Version.LATEST);
            luceneIndex.addFileDetail(longFileName, metadata.length(), false);

            MultiFileWriter writer = new MultiFileWriter(targetStore, luceneIndex, prefix, logger, () -> {});
            String tempName = writer.getTempNameForFile(longFileName);
            writer.writeFileChunk(metadata, 0, new BytesArray(new byte[10]), false);
            assertTrue(Arrays.asList(targetStore.directory().listAll()).contains(tempName));

            writer.close();
            assertFalse(Arrays.asList(targetStore.directory().listAll()).contains(tempName));
        }
    }
}
