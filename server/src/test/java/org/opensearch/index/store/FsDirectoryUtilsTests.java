/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.store;

import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.FSLockFactory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.store.NIOFSDirectory;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.IndexModule;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.shard.ShardPath;
import org.opensearch.test.IndexSettingsModule;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;

public class FsDirectoryUtilsTests extends OpenSearchTestCase {

    public void testIsMemoryMapped() throws IOException {
        Settings hybrid = Settings.builder()
            .put(IndexModule.INDEX_STORE_TYPE_SETTING.getKey(), IndexModule.Type.HYBRIDFS.name().toLowerCase(Locale.ROOT))
            .build();
        try (Directory directory = newDirectory(hybrid)) {
            FSDirectory fsDirectory = (FSDirectory) directory;
            // hybrid: the extension decides, by the same rule openInput applies
            assertEquals(Boolean.FALSE, FsDirectoryUtils.isMemoryMapped(fsDirectory, "foo.fdt"));
            assertEquals(Boolean.FALSE, FsDirectoryUtils.isMemoryMapped(fsDirectory, "foo.pos"));
            assertEquals(Boolean.TRUE, FsDirectoryUtils.isMemoryMapped(fsDirectory, "foo.faiss"));
            assertEquals(Boolean.TRUE, FsDirectoryUtils.isMemoryMapped(fsDirectory, "foo.nvd"));
        }
        Path tempDir = createTempDir();
        try (MMapDirectory mmap = new MMapDirectory(tempDir)) {
            assertEquals(Boolean.TRUE, FsDirectoryUtils.isMemoryMapped(mmap, "foo.fdt"));
        }
        try (NIOFSDirectory nio = new NIOFSDirectory(tempDir)) {
            assertEquals(Boolean.FALSE, FsDirectoryUtils.isMemoryMapped(nio, "foo.faiss"));
            // any other type: not known from the type alone
            try (FSDirectory other = new FSDirectory(tempDir, FSLockFactory.getDefault()) {
                @Override
                public IndexInput openInput(String name, IOContext context) throws IOException {
                    return nio.openInput(name, context);
                }
            }) {
                assertNull(FsDirectoryUtils.isMemoryMapped(other, "foo.faiss"));
            }
        }
    }

    private Directory newDirectory(Settings settings) throws IOException {
        IndexSettings idxSettings = IndexSettingsModule.newIndexSettings("foo", settings);
        Path tempDir = createTempDir().resolve(idxSettings.getUUID()).resolve("0");
        Files.createDirectories(tempDir);
        ShardPath path = new ShardPath(false, tempDir, tempDir, new ShardId(idxSettings.getIndex(), 0));
        return new FsDirectoryFactory().newDirectory(idxSettings, path);
    }
}
