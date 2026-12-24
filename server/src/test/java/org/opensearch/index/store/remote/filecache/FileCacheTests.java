/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.store.remote.filecache;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.opensearch.common.SetOnce;
import org.opensearch.common.SuppressForbidden;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.env.NodeEnvironment;
import org.opensearch.index.store.remote.directory.RemoteSnapshotDirectoryFactory;
import org.opensearch.index.store.remote.file.CleanerDaemonThreadLeakFilter;
import org.opensearch.index.store.remote.utils.FileTypeUtils;
import org.opensearch.node.Node;
import org.opensearch.test.OpenSearchTestCase;
import org.junit.Before;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinTask;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

@ThreadLeakFilters(filters = CleanerDaemonThreadLeakFilter.class)
public class FileCacheTests extends OpenSearchTestCase {
    // need concurrency level to be static to make these tests more deterministic because capacity per segment is dependent on
    // (total capacity) / (concurrency level) so having high concurrency level might trigger early evictions which is tolerable in real life
    // but fatal to these tests
    private final static int CONCURRENCY_LEVEL = 16;
    private final static int MEGA_BYTES = 1024 * 1024;
    private final static int BLOCK_SIZE = 8 * MEGA_BYTES;
    private final static String FAKE_PATH_SUFFIX = "Suffix";
    private Path path;

    @Before
    public void init() throws Exception {
        path = createTempDir("FileCacheTests");
    }

    private FileCache createFileCache(long capacity) {
        return FileCacheFactory.createConcurrentLRUFileCache(capacity, CONCURRENCY_LEVEL);
    }

    private Path createPath(String middle) {
        return path.resolve(middle).resolve(FAKE_PATH_SUFFIX);
    }

    @SuppressForbidden(reason = "creating a test file for cache")
    private void createFile(String indexName, String shardId, String fileName) throws IOException {
        Path folderPath = path.resolve(NodeEnvironment.CACHE_FOLDER)
            .resolve(indexName)
            .resolve(shardId)
            .resolve(RemoteSnapshotDirectoryFactory.LOCAL_STORE_LOCATION);
        Path filePath = folderPath.resolve(fileName);
        Files.createDirectories(folderPath);
        Files.createFile(filePath);
        Files.write(filePath, "test-data".getBytes());
    }

    @SuppressForbidden(reason = "creating a test file for cache")
    private void createWarmIndexFile(String indexName, String shardId, String fileName) throws IOException {
        Path folderPath = path.resolve(NodeEnvironment.INDICES_FOLDER)
            .resolve(indexName)
            .resolve(shardId)
            .resolve(FileTypeUtils.INDICES_FOLDER_IDENTIFIER);
        Path filePath = folderPath.resolve(fileName);
        Files.createDirectories(folderPath);
        Files.createFile(filePath);
        Files.write(filePath, "test-data".getBytes());
    }

    // test get method
    public void testGet() {
        FileCache fileCache = createFileCache(BLOCK_SIZE);
        for (int i = 0; i < 4; i++) {
            fileCache.put(createPath(Integer.toString(i)), new StubCachedIndexInput(BLOCK_SIZE));
        }
        // verify all blocks are put into file cache
        for (int i = 0; i < 4; i++) {
            assertNotNull(fileCache.get(createPath(Integer.toString(i))));
        }
    }

    public void testGetWithCachedFullFileIndexInput() throws IOException {
        FileCache fileCache = createFileCache(1 * 1000);
        for (int i = 0; i < 4; i++) {
            Path filePath = path.resolve(NodeEnvironment.CACHE_FOLDER)
                .resolve("indexName")
                .resolve("shardId")
                .resolve(Integer.toString(i))
                .resolve(RemoteSnapshotDirectoryFactory.LOCAL_STORE_LOCATION);
            createFile("indexName", "shardId/".concat(Integer.toString(i)), "test_file");
            FSDirectory fsDirectory = FSDirectory.open(filePath);
            FileCachedIndexInput fileCachedIndexInput = new FileCachedIndexInput(
                fileCache,
                filePath,
                fsDirectory.openInput("test_file", IOContext.DEFAULT)
            );
            fileCache.put(filePath.resolve("test_file"), new CachedFullFileIndexInput(fileCache, filePath, fileCachedIndexInput));
        }
        // verify all files are put into file cache
        for (int i = 0; i < 4; i++) {
            Path filePath = path.resolve(NodeEnvironment.CACHE_FOLDER)
                .resolve("indexName")
                .resolve("shardId")
                .resolve(Integer.toString(i))
                .resolve(RemoteSnapshotDirectoryFactory.LOCAL_STORE_LOCATION);
            assertNotNull(fileCache.get(filePath.resolve("test_file")));

            fileCache.decRef(filePath);
            fileCache.decRef(filePath);
        }

        // Test eviction by adding more files to exceed cache capacity
        for (int i = 4; i < 8000; i++) {
            Path filePath = path.resolve(NodeEnvironment.CACHE_FOLDER)
                .resolve("indexName")
                .resolve("shardId")
                .resolve(Integer.toString(i))
                .resolve(RemoteSnapshotDirectoryFactory.LOCAL_STORE_LOCATION);
            createFile("indexName", "shardId/".concat(Integer.toString(i)), "test_file");
            FSDirectory fsDirectory = FSDirectory.open(filePath);
            FileCachedIndexInput fileCachedIndexInput = new FileCachedIndexInput(
                fileCache,
                filePath,
                fsDirectory.openInput("test_file", IOContext.DEFAULT)
            );
            fileCache.put(filePath.resolve("test_file"), new CachedFullFileIndexInput(fileCache, filePath, fileCachedIndexInput));
        }

        // Verify some of the original files were evicted
        boolean someEvicted = false;
        for (int i = 0; i < 8000; i++) {
            Path filePath = path.resolve(NodeEnvironment.CACHE_FOLDER)
                .resolve("indexName")
                .resolve("shardId")
                .resolve(Integer.toString(i))
                .resolve(RemoteSnapshotDirectoryFactory.LOCAL_STORE_LOCATION);
            if (fileCache.get(filePath) == null) {
                someEvicted = true;
                break;
            }
        }
        assertTrue("Expected some files to be evicted", someEvicted);
    }

    public void testGetThrowException() {
        assertThrows(NullPointerException.class, () -> {
            FileCache fileCache = createFileCache(MEGA_BYTES);
            fileCache.get(null);
        });
    }

    public void testPutThrowException() {
        assertThrows(NullPointerException.class, () -> {
            FileCache fileCache = createFileCache(MEGA_BYTES);
            fileCache.put(null, null);
        });
    }

    public void testCompute() {
        FileCache fileCache = createFileCache(MEGA_BYTES);
        Path path = createPath("0");
        fileCache.put(path, new StubCachedIndexInput(BLOCK_SIZE));
        fileCache.incRef(path);
        fileCache.compute(path, (p, i) -> null);
        // item will be removed
        assertEquals(fileCache.size(), 0);
    }

    public void testComputeThrowException() {
        assertThrows(NullPointerException.class, () -> {
            FileCache fileCache = createFileCache(MEGA_BYTES);
            fileCache.compute(null, null);
        });
    }

    public void testRemove() {
        FileCache fileCache = createFileCache(MEGA_BYTES);
        for (int i = 0; i < 4; i++) {
            fileCache.put(createPath(Integer.toString(i)), new StubCachedIndexInput(BLOCK_SIZE));
        }

        fileCache.remove(createPath("0"));
        fileCache.remove(createPath("0"));
        fileCache.remove(createPath("1"));
        assertEquals(fileCache.size(), 2);
        assertNotNull(fileCache.get(createPath("2")));
        assertNotNull(fileCache.get(createPath("3")));
    }

    public void testRemoveThrowException() {
        assertThrows(NullPointerException.class, () -> {
            FileCache fileCache = createFileCache(MEGA_BYTES);
            fileCache.remove(null);
        });
    }

    public void testIncDecRef() {
        FileCache fileCache = createFileCache(1024 * MEGA_BYTES);
        for (int i = 0; i < 4; i++) {
            fileCache.put(createPath(Integer.toString(i)), new StubCachedIndexInput(BLOCK_SIZE));
        }

        // try to evict previous IndexInput
        for (int i = 1000; i < 3000; i++) {
            putAndDecRef(fileCache, i, BLOCK_SIZE);
        }

        // IndexInput with refcount greater than 0 will not be evicted
        for (int i = 0; i < 4; i++) {
            assertNotNull(fileCache.get(createPath(Integer.toString(i))));
            assertNotNull(fileCache.getRef(createPath(Integer.toString(i))));
            assertEquals(2, (int) fileCache.getRef(createPath(Integer.toString(i))));
            fileCache.decRef(createPath(Integer.toString(i)));
        }

        // decrease ref
        for (int i = 0; i < 4; i++) {
            fileCache.decRef(createPath(Integer.toString(i)));
            assertNotNull(fileCache.getRef(createPath(Integer.toString(i))));
            assertEquals(0, (int) fileCache.getRef(createPath(Integer.toString(i))));
        }

        // try to evict previous IndexInput again
        for (int i = 3000; i < 5000; i++) {
            putAndDecRef(fileCache, i, BLOCK_SIZE);
        }

        for (int i = 0; i < 4; i++) {
            assertNull(fileCache.get(createPath(Integer.toString(i))));
            assertNull(fileCache.getRef(createPath(Integer.toString(i))));
        }
    }

    public void testIncRefThrowException() {
        assertThrows(NullPointerException.class, () -> {
            FileCache fileCache = createFileCache(MEGA_BYTES);
            fileCache.incRef(null);
        });

    }

    public void testDecRefThrowException() {
        assertThrows(NullPointerException.class, () -> {
            FileCache fileCache = createFileCache(MEGA_BYTES);
            fileCache.decRef(null);
        });

    }

    public void testCapacity() {
        FileCache fileCache = createFileCache(MEGA_BYTES);
        assertEquals(fileCache.capacity(), MEGA_BYTES);
    }

    public void testSize() {
        FileCache fileCache = createFileCache(MEGA_BYTES);
        for (int i = 0; i < 4; i++) {
            fileCache.put(createPath(Integer.toString(i)), new StubCachedIndexInput(BLOCK_SIZE));
        }
        // test file cache size
        assertEquals(fileCache.size(), 4);
    }

    public void testPrune() {
        FileCache fileCache = createFileCache(1024 * MEGA_BYTES);
        for (int i = 0; i < 4; i++) {
            putAndDecRef(fileCache, i, BLOCK_SIZE);
        }
        // before prune
        assertTrue(fileCache.size() >= 1);

        fileCache.prune();
        // after prune
        assertEquals(0, fileCache.size());
    }

    public void testPruneWithPredicate() {
        FileCache fileCache = createFileCache(1024 * MEGA_BYTES);
        for (int i = 0; i < 4; i++) {
            putAndDecRef(fileCache, i, BLOCK_SIZE);
        }

        // before prune
        assertTrue(fileCache.size() >= 1);

        // after prune with false predicate
        fileCache.prune(path -> false);
        assertTrue(fileCache.size() >= 1);

        // after prune with true predicate
        fileCache.prune(path -> true);
        assertEquals(0, fileCache.size());
    }

    public void testUsage() {
        FileCache fileCache = FileCacheFactory.createConcurrentLRUFileCache(24 * MEGA_BYTES, 1);
        putAndDecRef(fileCache, 0, 16 * MEGA_BYTES);

        long expectedCacheUsage = 16 * MEGA_BYTES;
        long expectedActiveCacheUsage = 0;
        long realCacheUsage = fileCache.usage();
        long realActiveCacheUsage = fileCache.activeUsage();

        assertEquals(expectedCacheUsage, realCacheUsage);
        assertEquals(expectedActiveCacheUsage, realActiveCacheUsage);
    }

    /** An entry whose owner deletes its file, as {@link CachedIndexInput#isFileReleasedByOwner()} describes. */
    private static CachedIndexInput ownerReleasedEntry(long length, AtomicBoolean closed) {
        return ownerReleasedEntry(length, closed, new AtomicReference<>());
    }

    private static CachedIndexInput ownerReleasedEntry(long length, AtomicBoolean closed, AtomicReference<Path> retired) {
        return new CachedIndexInput() {
            @Override
            public IndexInput getIndexInput() {
                throw new UnsupportedOperationException();
            }

            @Override
            public long length() {
                return length;
            }

            @Override
            public boolean isClosed() {
                return closed.get();
            }

            @Override
            public boolean isFileReleasedByOwner() {
                return true;
            }

            @Override
            public void onFileRetired(Path path) {
                assertFalse("told before the close", closed.get());
                retired.set(path);
            }

            @Override
            public void close() {
                closed.set(true);
            }
        };
    }

    public void testAFileItsOwnerDeletesStaysOnDiskAndCountedUntilReleased() throws IOException {
        // The cache drops the entry of a file that its owner deletes later: the file is renamed out of the way, the
        // entry is told where and closed, and the bytes stay in the usage until the owner reports them released.
        FileCache fileCache = FileCacheFactory.createConcurrentLRUFileCache(24 * MEGA_BYTES, 1);
        Path file = path.resolve("_0.faiss");
        Files.createFile(file);
        AtomicBoolean closed = new AtomicBoolean();
        AtomicReference<Path> retired = new AtomicReference<>();
        fileCache.put(file, ownerReleasedEntry(16 * MEGA_BYTES, closed, retired));
        fileCache.decRef(file);
        assertEquals(16 * MEGA_BYTES, fileCache.usage());

        fileCache.remove(file);

        assertTrue("the entry is closed", closed.get());
        assertNull(fileCache.get(file));
        assertFalse("the file's name is free", Files.exists(file));
        assertNotNull(retired.get());
        assertTrue("the file is left to its owner", Files.exists(retired.get()));
        assertEquals(file.getParent(), retired.get().getParent());
        assertTrue(FileTypeUtils.isRetiredFile(retired.get().getFileName().toString()));
        assertEquals("still counted", 16 * MEGA_BYTES, fileCache.usage());
        assertEquals("the statistics count entries only", 0L, fileCache.stats().usage());

        fileCache.releaseOwed(file, 16 * MEGA_BYTES);
        assertEquals(0L, fileCache.usage());
        fileCache.releaseOwed(file, 16 * MEGA_BYTES);
        assertEquals("never below zero", 0L, fileCache.usage());
    }

    public void testOwedBytesKeepTheirRoomFromNewEntriesUntilReleased() {
        // An evicted file its owner has not deleted yet still fills the disk, so the cache keeps evicting for the
        // room it does not have; once the bytes are released a new entry stays.
        FileCache fileCache = FileCacheFactory.createConcurrentLRUFileCache(24 * MEGA_BYTES, 1);
        Path owed = createPath("owed");
        fileCache.put(owed, ownerReleasedEntry(16 * MEGA_BYTES, new AtomicBoolean()));
        fileCache.decRef(owed);

        putAndDecRef(fileCache, 1, 16 * MEGA_BYTES);

        assertNull("evicted for capacity", fileCache.get(owed));
        assertNull("no room for the new entry either while the bytes are owed", fileCache.get(createPath("1")));
        assertEquals(16 * MEGA_BYTES, fileCache.usage());

        fileCache.releaseOwed(owed, 16 * MEGA_BYTES);
        putAndDecRef(fileCache, 2, 16 * MEGA_BYTES);
        assertNotNull(fileCache.get(createPath("2")));
        fileCache.decRef(createPath("2"));
        assertEquals(16 * MEGA_BYTES, fileCache.usage());
    }

    public void testOneOverflowEvictsOneFileItsOwnerDeletesAndTakesTheRestFromOtherEntries() {
        // Three idle files whose owners delete them are the least recently used entries, then two blocks. A new entry
        // pushes the cache over. Evicting the first file frees nothing until its owner releases it, but its bytes are
        // on their way back, so the other two are left alone and the room is made by evicting blocks.
        FileCache fileCache = FileCacheFactory.createConcurrentLRUFileCache(24 * MEGA_BYTES, 1);
        for (String name : List.of("w1", "w2", "w3")) {
            fileCache.put(createPath(name), ownerReleasedEntry(4 * MEGA_BYTES, new AtomicBoolean()));
            fileCache.decRef(createPath(name));
        }
        putAndDecRef(fileCache, 1, 4 * MEGA_BYTES);
        putAndDecRef(fileCache, 2, 4 * MEGA_BYTES);
        assertEquals(20 * MEGA_BYTES, fileCache.usage());

        putAndDecRef(fileCache, 3, 8 * MEGA_BYTES);

        assertNull("the least recently used file was evicted", fileCache.getRef(createPath("w1")));
        assertNotNull("the second was left: the first one's bytes are on their way back", fileCache.getRef(createPath("w2")));
        assertNotNull(fileCache.getRef(createPath("w3")));
        assertNull("room was made from the blocks", fileCache.getRef(createPath("1")));
        assertNull(fileCache.getRef(createPath("2")));
        assertNotNull("the new entry stays", fileCache.getRef(createPath("3")));
        assertEquals("two files, the new entry, and the bytes still owed", 20 * MEGA_BYTES, fileCache.usage());

        // While those bytes are owed, another overflow evicts no further file of that kind.
        putAndDecRef(fileCache, 4, 4 * MEGA_BYTES);
        assertNotNull(fileCache.getRef(createPath("w2")));
        assertNotNull(fileCache.getRef(createPath("w3")));

        // Once they are released, the next overflow can evict the next such file.
        fileCache.releaseOwed(createPath("w1"), 4 * MEGA_BYTES);
        putAndDecRef(fileCache, 5, 12 * MEGA_BYTES);
        assertNull("evicted, now that nothing is owed", fileCache.getRef(createPath("w2")));
    }

    public void testAnUploadFinishingWhileBytesAreOwedEvictsTheUploadedFileAndNotAFileItsOwnerDeletes() {
        // Two idle files whose owners delete them, a file still being uploaded, which is pinned, and a block in use.
        // The block pushes the cache over: the first file is evicted and its bytes stay owed, and nothing else can
        // leave. When the upload finishes the file is unpinned, which evicts for the room still missing. The second
        // file is passed over, since the owed bytes are on their way back, and the uploaded file makes the room.
        FileCache fileCache = FileCacheFactory.createConcurrentLRUFileCache(22 * MEGA_BYTES, 1);
        for (String name : List.of("w1", "w2")) {
            fileCache.put(createPath(name), ownerReleasedEntry(4 * MEGA_BYTES, new AtomicBoolean()));
            fileCache.decRef(createPath(name));
        }
        Path uploading = createPath("uploading");
        fileCache.put(uploading, new StubCachedIndexInput(8 * MEGA_BYTES));
        fileCache.pin(uploading);
        fileCache.decRef(uploading);
        Path blockInUse = createPath("1");
        fileCache.put(blockInUse, new StubCachedIndexInput(8 * MEGA_BYTES));

        assertNull("the least recently used file was evicted", fileCache.getRef(createPath("w1")));
        assertNotNull("the second was left: the first one's bytes are on their way back", fileCache.getRef(createPath("w2")));
        assertNotNull("a pinned file is not evicted", fileCache.getRef(uploading));
        assertEquals("the second file, the upload, the block, and the bytes still owed", 24 * MEGA_BYTES, fileCache.usage());

        fileCache.unpin(uploading);

        assertNull("the uploaded file made the room", fileCache.getRef(uploading));
        assertNotNull("still left while the bytes are owed", fileCache.getRef(createPath("w2")));
        assertEquals("the second file, the block, and the bytes still owed", 16 * MEGA_BYTES, fileCache.usage());

        fileCache.releaseOwed(createPath("w1"), 4 * MEGA_BYTES);
        assertEquals(12 * MEGA_BYTES, fileCache.usage());
        fileCache.decRef(blockInUse);
    }

    public void testUsageAtFullActiveCapacity() throws IOException {
        FileCache fileCache = FileCacheFactory.createConcurrentLRUFileCache(16 * MEGA_BYTES, 1);
        // Add some entries to cache
        int numEntries = 2;
        Path tempDir = createTempDir();
        Path path1 = tempDir.resolve("test1.tmp");
        Path path2 = tempDir.resolve("test2.tmp");
        Path path3 = tempDir.resolve("test3.tmp");

        // Create the files
        Files.createFile(path1);
        Files.createFile(path2);
        Files.createFile(path3);

        try {
            fileCache.put(path1, new StubCachedIndexInput(BLOCK_SIZE));
            fileCache.put(path2, new StubCachedIndexInput(BLOCK_SIZE));
            fileCache.put(path3, new StubCachedIndexInput(BLOCK_SIZE));
            fileCache.decRef(path1); // Decrease reference count
        } finally {
            Files.deleteIfExists(path1);
            Files.deleteIfExists(path2);
            Files.deleteIfExists(path3);
        }

        long expectedCacheUsage = 16 * MEGA_BYTES;
        long expectedActiveCacheUsage = 16 * MEGA_BYTES;
        long realCacheUsage = fileCache.usage();
        long realActiveCacheUsage = fileCache.activeUsage();

        assertEquals(expectedCacheUsage, realCacheUsage);
        assertEquals(expectedActiveCacheUsage, realActiveCacheUsage);
    }

    public void testStats() {
        FileCache fileCache = createFileCache(MEGA_BYTES);
        for (int i = 0; i < 4; i++) {
            fileCache.put(createPath(Integer.toString(i)), new StubCachedIndexInput(BLOCK_SIZE));
        }
        // cache hits
        fileCache.get(createPath("0"));
        fileCache.get(createPath("1"));
        // cache misses
        fileCache.get(createPath("-1"));
        fileCache.get(createPath("-2"));

        assertEquals(fileCache.stats().hitCount(), 2);

        // do some eviction here
        for (int i = 0; i < 2000; i++) {
            putAndDecRef(fileCache, i, BLOCK_SIZE);
        }
        assertTrue(fileCache.stats().evictionCount() > 0);
        assertTrue(fileCache.stats().evictionWeight() > 0);

    }

    public void testOverallActivePercentStats() {
        FileCache fileCache = createFileCache(10 * BLOCK_SIZE);
        for (int i = 0; i < 5; i++) {
            fileCache.put(createPath(Integer.toString(i)), new StubCachedIndexInput(BLOCK_SIZE));
        }
        assertEquals(new ByteSizeValue(5 * BLOCK_SIZE), fileCache.fileCacheStats().getActive());
        assertEquals(new ByteSizeValue(5 * BLOCK_SIZE), fileCache.fileCacheStats().getUsed());
        assertEquals(new ByteSizeValue(10 * BLOCK_SIZE), fileCache.fileCacheStats().getTotal());
        assertEquals(100, fileCache.fileCacheStats().getActivePercent());
        assertEquals(50.0, fileCache.fileCacheStats().getOverallActivePercent(), 0.0);
        fileCache.put(createPath(Integer.toString(10)), new StubCachedIndexInput(3 * MEGA_BYTES));
        assertEquals(53.75, fileCache.fileCacheStats().getOverallActivePercent(), 0.0);
    }

    public void testCacheRestore() throws IOException {
        String indexName = "test-index";
        String shardId = "0";
        createFile(indexName, shardId, "test.0");
        FileCache fileCache = createFileCache(MEGA_BYTES);
        assertEquals(0, fileCache.usage());
        Path fileCachePath = path.resolve(NodeEnvironment.CACHE_FOLDER).resolve(indexName).resolve(shardId);
        fileCache.restoreFromDirectory(List.of(fileCachePath));
        assertTrue(fileCache.usage() > 0);
        assertEquals(0, fileCache.activeUsage());
    }

    public void testCloseIndexInputReferences() throws IOException {
        FileCache fileCache = createFileCache(MEGA_BYTES);
        // Add some entries to cache
        int numEntries = 2;
        Path tempDir = createTempDir();
        Path path1 = tempDir.resolve("test1.tmp");
        Path path2 = tempDir.resolve("test2.tmp");

        // Create the files
        Files.createFile(path1);
        Files.createFile(path2);

        try {
            fileCache.put(path1, new StubCachedIndexInput(BLOCK_SIZE));
            fileCache.incRef(path1); // Increase reference count
            fileCache.put(path2, new StubCachedIndexInput(BLOCK_SIZE));
            fileCache.incRef(path2); // Increase reference count
            // Verify initial state
            assertEquals(numEntries, fileCache.size());
            // Close all references
            assertFalse(fileCache.isClosedForRestart());
            fileCache.closeIndexInputReferences();
            assertTrue(fileCache.isClosedForRestart());
            // Verify cache is empty
            assertEquals(0, fileCache.size());
            // Verify all entries are removed
            assertNull(fileCache.get(path1));
            assertNull(fileCache.get(path2));
            // Verify path still exists
            assertTrue(Files.exists(path1));
            assertTrue(Files.exists(path2));
        } finally {
            Files.deleteIfExists(path1);
            Files.deleteIfExists(path2);
        }
    }

    public void testRestoreFromEmptyDirectory() throws IOException {
        FileCache fileCache = createFileCache(MEGA_BYTES);
        Path emptyDir = createTempDir();
        fileCache.restoreFromDirectory(List.of(emptyDir));
        assertEquals(0, fileCache.usage());
        assertEquals(0, fileCache.activeUsage());
    }

    public void testRestoreWithNonExistentDirectory() {
        FileCache fileCache = createFileCache(MEGA_BYTES);
        Path nonExistentPath = path.resolve("non-existent");

        fileCache.restoreFromDirectory(List.of(nonExistentPath));
        assertEquals(0, fileCache.usage());
    }

    public void testWarmIndexCacheRestore() throws IOException {
        String indexName = "test-warm-index";
        String shardId = "0";
        createWarmIndexFile(indexName, shardId, "test.0");
        FileCache fileCache = createFileCache(MEGA_BYTES);
        assertEquals(0, fileCache.usage());
        Path indicesCachePath = path.resolve(NodeEnvironment.INDICES_FOLDER).resolve(indexName).resolve(shardId);
        fileCache.restoreFromDirectory(List.of(indicesCachePath));
        assertTrue(fileCache.usage() > 0);
        assertEquals(0, fileCache.activeUsage());
    }

    public void testRestoreDeletesPartialDownloadsInsteadOfRegisteringThem() throws IOException {
        // A download that never reached its rename is incomplete and never served: the restore scan deletes it and
        // registers only the complete files next to it.
        String indexName = "test-warm-index";
        String shardId = "0";
        createWarmIndexFile(indexName, shardId, "_0.faiss");
        createWarmIndexFile(indexName, shardId, "_0.faiss" + FileTypeUtils.PARTIAL_DOWNLOAD_SUFFIX);
        Path shardPath = path.resolve(NodeEnvironment.INDICES_FOLDER).resolve(indexName).resolve(shardId);
        Path indexPath = shardPath.resolve(FileTypeUtils.INDICES_FOLDER_IDENTIFIER);
        Path partial = indexPath.resolve("_0.faiss" + FileTypeUtils.PARTIAL_DOWNLOAD_SUFFIX);
        long completeSize = Files.size(indexPath.resolve("_0.faiss"));

        FileCache fileCache = createFileCache(MEGA_BYTES);
        fileCache.restoreFromDirectory(List.of(shardPath));

        assertFalse("the partial download is deleted", Files.exists(partial));
        assertNull("and not registered", fileCache.get(partial.toAbsolutePath()));
        assertNotNull(fileCache.get(indexPath.resolve("_0.faiss").toAbsolutePath()));
        fileCache.decRef(indexPath.resolve("_0.faiss").toAbsolutePath());
        assertEquals("only the complete file is charged", completeSize, fileCache.usage());
    }

    public void testRestoreDeletesRetiredFilesInsteadOfRegisteringThem() throws IOException {
        // A file renamed out of the way for its owner to delete, left behind by a node that stopped first: the restore
        // scan deletes it and registers only the files next to it.
        String indexName = "test-warm-index";
        String shardId = "0";
        String retiredName = "_0.faiss.r4nd0m" + FileTypeUtils.RETIRED_FILE_SUFFIX;
        createWarmIndexFile(indexName, shardId, "_1.faiss");
        createWarmIndexFile(indexName, shardId, retiredName);
        Path shardPath = path.resolve(NodeEnvironment.INDICES_FOLDER).resolve(indexName).resolve(shardId);
        Path indexPath = shardPath.resolve(FileTypeUtils.INDICES_FOLDER_IDENTIFIER);
        Path retired = indexPath.resolve(retiredName);
        long keptSize = Files.size(indexPath.resolve("_1.faiss"));

        FileCache fileCache = createFileCache(MEGA_BYTES);
        fileCache.restoreFromDirectory(List.of(shardPath));

        assertFalse("the retired file is deleted", Files.exists(retired));
        assertNull("and not registered", fileCache.get(retired.toAbsolutePath()));
        assertEquals("only the other file is charged", keptSize, fileCache.usage());
    }

    public void testRestoreFromMultipleDirectories() throws IOException {
        String index1 = "test-index-1";
        String index2 = "test-warm-index-2";
        String shardId = "0";

        // Create files in both cache and indices directories
        createFile(index1, shardId, "test1.0");
        createWarmIndexFile(index2, shardId, "test2.0");

        FileCache fileCache = createFileCache(MEGA_BYTES);
        Path cachePath = path.resolve(NodeEnvironment.CACHE_FOLDER).resolve(index1).resolve(shardId);
        Path indicesPath = path.resolve(NodeEnvironment.INDICES_FOLDER).resolve(index2).resolve(shardId);

        fileCache.restoreFromDirectory(List.of(cachePath, indicesPath));
        assertTrue(fileCache.usage() > 0);
        assertEquals(0, fileCache.activeUsage());
    }

    public void testRestoreWithInvalidWarmIndexFiles() throws IOException {
        String indexName = "test-warm-index";
        String shardId = "0";

        // Create a valid warm index file
        createWarmIndexFile(indexName, shardId, "valid.0");

        // Create an invalid/corrupt warm index file
        Path invalidFilePath = path.resolve(NodeEnvironment.INDICES_FOLDER)
            .resolve(indexName)
            .resolve(shardId)
            .resolve(FileTypeUtils.INDICES_FOLDER_IDENTIFIER)
            .resolve("invalid.0");
        Files.createDirectories(invalidFilePath.getParent());
        Files.createFile(invalidFilePath);
        // Make file unreadable
        Files.setPosixFilePermissions(invalidFilePath, PosixFilePermissions.fromString("---------"));

        FileCache fileCache = createFileCache(MEGA_BYTES);
        Path indicesPath = path.resolve(NodeEnvironment.INDICES_FOLDER).resolve(indexName).resolve(shardId);

        // Should handle the invalid file gracefully
        fileCache.restoreFromDirectory(List.of(indicesPath));
        assertTrue("File cache should contain at least the valid file", fileCache.usage() > 0);
        assertEquals("No files should be actively used", 0, fileCache.activeUsage());
    }

    private void putAndDecRef(FileCache cache, int path, long indexInputSize) {
        final Path key = createPath(Integer.toString(path));
        cache.put(key, new StubCachedIndexInput(indexInputSize));
        cache.decRef(key);
    }

    public void testConcurrentRestore() throws IOException {
        String index = "test-index-";
        String warmIndex = "test-warm-index-";

        for (int i = 1; i <= 100; i++) {
            for (int j = 0; j < 10; j++) {
                createFile(index + i, String.valueOf(j), "_" + j + "_block_" + j);
                createWarmIndexFile(warmIndex + i, String.valueOf(j), "_" + j + "_block_" + j);
                Files.deleteIfExists(
                    path.resolve(NodeEnvironment.CACHE_FOLDER)
                        .resolve(index + i)
                        .resolve(String.valueOf(j))
                        .resolve(RemoteSnapshotDirectoryFactory.LOCAL_STORE_LOCATION)
                        .resolve("extra0")
                );
                // Remove known extra files - "extra0" file is added by the ExtrasFS, which is part of Lucene's test framework
                Files.deleteIfExists(
                    path.resolve(NodeEnvironment.INDICES_FOLDER)
                        .resolve(warmIndex + i)
                        .resolve(String.valueOf(j))
                        .resolve(FileTypeUtils.INDICES_FOLDER_IDENTIFIER)
                        .resolve("extra0")
                );
            }
        }
        FileCache fileCache = createFileCache(MEGA_BYTES);
        assertEquals(0, fileCache.size());
        Path cachePath = path.resolve(NodeEnvironment.CACHE_FOLDER);
        Path indicesPath = path.resolve(NodeEnvironment.INDICES_FOLDER);
        ForkJoinPool pool = new ForkJoinPool(Runtime.getRuntime().availableProcessors(), Node.CustomForkJoinWorkerThread::new, null, false);
        SetOnce<UncheckedIOException> exception = new SetOnce<>();
        ForkJoinTask<Void> task1 = pool.submit(new FileCache.LoadTask(indicesPath, fileCache, exception));
        ForkJoinTask<Void> task2 = pool.submit(new FileCache.LoadTask(cachePath, fileCache, exception));
        task2.join();
        task1.join();
        pool.shutdown();
        logger.info(fileCache);
        assertEquals(2000, fileCache.size());
    }

    public static class StubCachedIndexInput implements CachedIndexInput {

        private final long length;

        public StubCachedIndexInput(long length) {
            this.length = length;
        }

        @Override
        public IndexInput getIndexInput() {
            return null;
        }

        @Override
        public long length() {
            return length;
        }

        @Override
        public boolean isClosed() {
            return false;
        }

        @Override
        public void close() throws Exception {

        }
    }
}
