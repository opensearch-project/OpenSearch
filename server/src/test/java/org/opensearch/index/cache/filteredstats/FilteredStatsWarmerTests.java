/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.cache.filteredstats;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.FixedBitSet;
import org.opensearch.common.lucene.index.OpenSearchDirectoryReader;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.breaker.NoopCircuitBreaker;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.IndexWarmer;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.test.IndexSettingsModule;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class FilteredStatsWarmerTests extends OpenSearchTestCase {

    private static final Query FILTER = new TermQuery(new Term("dept", "cardiology"));

    private ThreadPool threadPool;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        threadPool = new TestThreadPool(getTestName());
    }

    @Override
    public void tearDown() throws Exception {
        terminate(threadPool);
        super.tearDown();
    }

    private static FilteredStatsCache newCache() {
        return new FilteredStatsCache(
            IndexSettingsModule.newIndexSettings("idx", Settings.EMPTY),
            new IndicesFilteredStatsCache(Settings.EMPTY, new NoopCircuitBreaker(CircuitBreaker.FIELDDATA))
        );
    }

    /** Two segments of three documents each. */
    private static Directory writeTwoSegments() throws IOException {
        final Directory dir = newDirectory();
        try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
            for (int segment = 0; segment < 2; segment++) {
                for (int i = 0; i < 3; i++) {
                    final Document doc = new Document();
                    doc.add(new StringField("dept", i == 0 ? "cardiology" : "oncology", Field.Store.NO));
                    writer.addDocument(doc);
                }
                writer.commit();
            }
        }
        return dir;
    }

    /** Records {@link #FILTER} as in use, the way a first query on another segment does. */
    private static void recordInUse(FilteredStatsCache cache) throws IOException {
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                writer.addDocument(new Document());
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final LeafReaderContext leaf = reader.leaves().get(0);
                cache.getOrComputeVisibleBitSet(leaf, FILTER, () -> new FixedBitSet(leaf.reader().maxDoc()));
            }
        }
    }

    public void testWarmLeavesWarmsOnlyTheGivenSegments() throws Exception {
        final FilteredStatsCache cache = newCache();
        recordInUse(cache);
        try (Directory dir = writeTwoSegments(); DirectoryReader reader = DirectoryReader.open(dir)) {
            assertEquals(2, reader.leaves().size());
            final IndexSearcher searcher = new IndexSearcher(reader);
            searcher.setQueryCache(null);
            final FilteredStatsWarmer warmer = new FilteredStatsWarmer(threadPool, cache);

            warmer.warmLeaves(searcher, List.of(reader.leaves().get(0))).awaitTermination();

            final AtomicInteger builds = new AtomicInteger();
            cache.getOrComputeVisibleBitSet(reader.leaves().get(0), FILTER, () -> {
                builds.incrementAndGet();
                return new FixedBitSet(1);
            });
            assertEquals("the given segment is warm", 0, builds.get());
            cache.getOrComputeVisibleBitSet(reader.leaves().get(1), FILTER, () -> {
                builds.incrementAndGet();
                return new FixedBitSet(1);
            });
            assertEquals("the other segment is not", 1, builds.get());
            assertEquals(0, warmer.failedFilterWarms());
        }
    }

    public void testWarmReaderDoesNothingWhenTheSettingIsOff() throws Exception {
        final FilteredStatsCache cache = newCache();
        recordInUse(cache);
        final IndexSettings off = IndexSettingsModule.newIndexSettings("idx", Settings.EMPTY);
        final IndexShard shard = mock(IndexShard.class);
        when(shard.indexSettings()).thenReturn(off);
        try (
            Directory dir = writeTwoSegments();
            OpenSearchDirectoryReader reader = OpenSearchDirectoryReader.wrap(DirectoryReader.open(dir), new ShardId("idx", "_na_", 0))
        ) {
            final IndexWarmer.TerminationHandle handle = new FilteredStatsWarmer(threadPool, cache).warmReader(shard, reader);
            assertSame(IndexWarmer.TerminationHandle.NO_WAIT, handle);
            final AtomicInteger builds = new AtomicInteger();
            cache.getOrComputeVisibleBitSet(reader.leaves().get(0), FILTER, () -> {
                builds.incrementAndGet();
                return new FixedBitSet(1);
            });
            assertEquals("nothing was warmed", 1, builds.get());
        }
    }

    public void testWarmReaderDoesNothingWithoutTheFeatureFlag() throws Exception {
        final FilteredStatsCache cache = newCache();
        recordInUse(cache);
        final IndexSettings on = IndexSettingsModule.newIndexSettings(
            "idx",
            Settings.builder().put(FilteredStatsWarmer.INDEX_WARM_FILTERED_STATS_SETTING.getKey(), true).build()
        );
        final IndexShard shard = mock(IndexShard.class);
        when(shard.indexSettings()).thenReturn(on);
        try (
            Directory dir = writeTwoSegments();
            OpenSearchDirectoryReader reader = OpenSearchDirectoryReader.wrap(DirectoryReader.open(dir), new ShardId("idx", "_na_", 0))
        ) {
            assertSame(IndexWarmer.TerminationHandle.NO_WAIT, new FilteredStatsWarmer(threadPool, cache).warmReader(shard, reader));
        }
    }

    @LockFeatureFlag(FeatureFlags.VISIBLE_SUBSET_STATISTICS)
    public void testWarmReaderWarmsEverySegmentWhenTheSettingIsOn() throws Exception {
        final FilteredStatsCache cache = newCache();
        recordInUse(cache);
        final IndexSettings on = IndexSettingsModule.newIndexSettings(
            "idx",
            Settings.builder().put(FilteredStatsWarmer.INDEX_WARM_FILTERED_STATS_SETTING.getKey(), true).build()
        );
        final IndexShard shard = mock(IndexShard.class);
        when(shard.indexSettings()).thenReturn(on);
        try (
            Directory dir = writeTwoSegments();
            OpenSearchDirectoryReader reader = OpenSearchDirectoryReader.wrap(DirectoryReader.open(dir), new ShardId("idx", "_na_", 0))
        ) {
            new FilteredStatsWarmer(threadPool, cache).warmReader(shard, reader).awaitTermination();
            for (LeafReaderContext leaf : reader.leaves()) {
                assertNotNull(cache.getOrComputeVisibleBitSet(leaf, FILTER, () -> { throw new AssertionError("segment should be warm"); }));
            }
        }
    }

    @LockFeatureFlag(FeatureFlags.VISIBLE_SUBSET_STATISTICS)
    public void testWarmedSegmentsAreNotServedToAReaderThatHidesTheFilterField() throws Exception {
        final FilteredStatsCache cache = newCache();
        recordInUse(cache);
        final IndexSettings on = IndexSettingsModule.newIndexSettings(
            "idx",
            Settings.builder().put(FilteredStatsWarmer.INDEX_WARM_FILTERED_STATS_SETTING.getKey(), true).build()
        );
        final IndexShard shard = mock(IndexShard.class);
        when(shard.indexSettings()).thenReturn(on);
        try (
            Directory dir = writeTwoSegments();
            OpenSearchDirectoryReader reader = OpenSearchDirectoryReader.wrap(DirectoryReader.open(dir), new ShardId("idx", "_na_", 0))
        ) {
            new FilteredStatsWarmer(threadPool, cache).warmReader(shard, reader).awaitTermination();
            final AtomicInteger builds = new AtomicInteger();
            for (LeafReaderContext leaf : hidingDept(reader).leaves()) {
                assertNull("the reader computes its own visible documents", cache.getOrComputeVisibleBitSet(leaf, FILTER, () -> {
                    builds.incrementAndGet();
                    return null;
                }));
            }
            assertEquals(2, builds.get());
        }
    }

    /** Wraps a reader so it shows no terms of the filter's field, while it keeps the segment's cache helpers. */
    private static DirectoryReader hidingDept(DirectoryReader reader) throws IOException {
        return new FilterDirectoryReader(reader, new FilterDirectoryReader.SubReaderWrapper() {
            @Override
            public LeafReader wrap(LeafReader leaf) {
                return new FilterLeafReader(leaf) {
                    @Override
                    public Terms terms(String field) throws IOException {
                        return "dept".equals(field) ? null : in.terms(field);
                    }

                    @Override
                    public CacheHelper getCoreCacheHelper() {
                        return in.getCoreCacheHelper();
                    }

                    @Override
                    public CacheHelper getReaderCacheHelper() {
                        return in.getReaderCacheHelper();
                    }
                };
            }
        }) {
            @Override
            protected DirectoryReader doWrapDirectoryReader(DirectoryReader in) {
                throw new UnsupportedOperationException();
            }

            @Override
            public CacheHelper getReaderCacheHelper() {
                return in.getReaderCacheHelper();
            }
        };
    }

    public void testAFilterThatCannotBeWarmedIsCounted() throws Exception {
        final FilteredStatsCache cache = newCache();
        final Query broken = new TermQuery(new Term("dept", "cardiology")) {
            @Override
            public org.apache.lucene.search.Weight createWeight(
                IndexSearcher searcher,
                org.apache.lucene.search.ScoreMode scoreMode,
                float boost
            ) {
                throw new IllegalStateException("cannot weigh");
            }
        };
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                writer.addDocument(new Document());
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final LeafReaderContext leaf = reader.leaves().get(0);
                cache.getOrComputeVisibleBitSet(leaf, broken, () -> new FixedBitSet(leaf.reader().maxDoc()));
            }
        }
        try (Directory dir = writeTwoSegments(); DirectoryReader reader = DirectoryReader.open(dir)) {
            final IndexSearcher searcher = new IndexSearcher(reader);
            searcher.setQueryCache(null);
            assertEquals(new FilteredStatsCache.WarmResult(0, 1), cache.warm(searcher, reader.leaves().get(0)));
            final FilteredStatsWarmer warmer = new FilteredStatsWarmer(threadPool, cache);
            warmer.warmLeaves(searcher, reader.leaves()).awaitTermination();
            assertEquals(2, warmer.failedFilterWarms());
        }
    }
}
