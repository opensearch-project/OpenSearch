/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.be.lucene;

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
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LRUQueryCache;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryCachingPolicy;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.opensearch.analytics.backend.ShardScanExecutionContext;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Checks the reader that the Lucene backend searches for a request, see {@link LuceneReader#readerForRequest}: wrapped with the
 * shard's index reader wrapper, and with the query cache only for requests without read-access restrictions.
 */
public class LuceneReaderWrappingTests extends OpenSearchTestCase {

    private static final QueryCachingPolicy ALWAYS_CACHE = new QueryCachingPolicy() {
        @Override
        public void onUse(Query query) {}

        @Override
        public boolean shouldCache(Query query) {
            return true;
        }
    };

    private Directory directory;
    private IndexWriter writer;
    private DirectoryReader reader;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        directory = new ByteBuffersDirectory();
        writer = new IndexWriter(directory, new IndexWriterConfig());
        Document document = new Document();
        document.add(new StringField("visible", "shown", Field.Store.NO));
        document.add(new StringField("secret", "hidden", Field.Store.NO));
        writer.addDocument(document);
        writer.commit();
        reader = DirectoryReader.open(writer);
    }

    @Override
    public void tearDown() throws Exception {
        reader.close();
        writer.close();
        directory.close();
        super.tearDown();
    }

    public void testWithoutWrapperTheDirectoryReaderOfTheShardIsSearched() throws IOException {
        LuceneReader luceneReader = new LuceneReader(reader, Map.of(1L, "segment"));
        ShardScanExecutionContext context = new ShardScanExecutionContext("index", null, null);
        int refCount = reader.getRefCount();

        LuceneReader requestReader = luceneReader.readerForRequest(context);
        context.close();

        assertNotSame(luceneReader, requestReader);
        assertSame(reader, requestReader.directoryReader());
        assertEquals(luceneReader.generationToSegmentName(), requestReader.generationToSegmentName());
        assertEquals("closing the context must not close the reader of the shard", refCount, reader.getRefCount());
    }

    /** A field hidden by the wrapper, for example by field-level security, cannot be matched by any query. */
    public void testReaderForRequestAppliesTheWrapper() throws IOException {
        LuceneReader luceneReader = new LuceneReader(reader, Map.of(1L, "segment"));
        ShardScanExecutionContext context = new ShardScanExecutionContext("index", null, null);
        context.setDirectoryReaderWrapper(LuceneReaderWrappingTests::hideSecret);

        LuceneReader requestReader = luceneReader.readerForRequest(context);

        assertEquals(luceneReader.generationToSegmentName(), requestReader.generationToSegmentName());
        IndexSearcher searcher = requestReader.searcher(null, null);
        assertEquals(1, searcher.count(new TermQuery(new Term("visible", "shown"))));
        assertEquals(0, searcher.count(new TermQuery(new Term("secret", "hidden"))));
        assertEquals(1, luceneReader.searcher(null, null).count(new TermQuery(new Term("secret", "hidden"))));
    }

    /** All operators of a fragment share one reader, and so one searcher. */
    public void testReaderForRequestIsSharedWithinTheContext() throws IOException {
        LuceneReader luceneReader = new LuceneReader(reader, Map.of());
        ShardScanExecutionContext context = new ShardScanExecutionContext("index", null, null);
        AtomicInteger wraps = new AtomicInteger();
        context.setDirectoryReaderWrapper(directoryReader -> {
            wraps.incrementAndGet();
            return hideSecret(directoryReader);
        });

        LuceneReader first = luceneReader.readerForRequest(context);
        LuceneReader second = luceneReader.readerForRequest(context);

        assertSame(first, second);
        assertSame(first.searcher(null, null), second.searcher(null, null));
        assertEquals(1, wraps.get());

        ShardScanExecutionContext otherContext = new ShardScanExecutionContext("index", null, null);
        otherContext.setDirectoryReaderWrapper(LuceneReaderWrappingTests::hideSecret);
        assertNotSame(first, luceneReader.readerForRequest(otherContext));
    }

    /** Closing the context closes the wrapped reader, but not the reader of the shard. */
    public void testClosingTheContextClosesTheWrappedReader() throws IOException {
        LuceneReader luceneReader = new LuceneReader(reader, Map.of());
        ShardScanExecutionContext context = new ShardScanExecutionContext("index", null, null);
        context.setDirectoryReaderWrapper(directoryReader -> {
            // Like IndexShard#wrapReader, which wraps a reader that is not closed with the wrapper.
            directoryReader.incRef();
            return hideSecret(directoryReader);
        });
        int refCount = reader.getRefCount();

        LuceneReader requestReader = luceneReader.readerForRequest(context);
        context.close();

        assertEquals(0, requestReader.directoryReader().getRefCount());
        assertEquals(refCount, reader.getRefCount());
    }

    /**
     * A request subject to read-access restrictions searches without the query cache of the shard. The cache is shared
     * by all users, and its entries only depend on the query and the segment: a match cached for a user without
     * restrictions would reveal the values of hidden fields to a restricted user.
     */
    public void testRestrictedRequestDoesNotUseTheQueryCache() throws IOException {
        LRUQueryCache queryCache = new LRUQueryCache(100, 10 * 1024 * 1024, leaf -> true, 256);
        LuceneReader luceneReader = new LuceneReader(reader, Map.of());
        Query query = new TermQuery(new Term("secret", "hidden"));
        assertEquals(1, countMatches(luceneReader.searcher(queryCache, ALWAYS_CACHE), luceneReader, query));
        assertEquals(1, queryCache.getCacheCount());

        ShardScanExecutionContext context = new ShardScanExecutionContext("index", null, null);
        context.setDirectoryReaderWrapper(LuceneReaderWrappingTests::hideSecret);
        context.setQueryCacheAllowed(false);
        LuceneReader requestReader = luceneReader.readerForRequest(context);

        assertEquals(0, countMatches(requestReader.searcher(queryCache, ALWAYS_CACHE), requestReader, query));
        assertEquals(0, queryCache.getHitCount());
    }

    /**
     * Requests without restrictions share the query cache of the shard, although each fragment, for example each branch
     * of a self-union, gets its own reader and searcher: each weight is evaluated on the leaves of its own searcher's reader.
     */
    public void testUnrestrictedRequestsShareTheQueryCache() throws IOException {
        LRUQueryCache queryCache = new LRUQueryCache(100, 10 * 1024 * 1024, leaf -> true, 256);
        LuceneReader luceneReader = new LuceneReader(reader, Map.of());
        Query query = new TermQuery(new Term("visible", "shown"));
        List<LuceneReader> requestReaders = new ArrayList<>();
        List<Weight> weights = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            ShardScanExecutionContext context = new ShardScanExecutionContext("index", null, null);
            context.setDirectoryReaderWrapper(LuceneReaderWrappingTests::hideSecret);
            context.setQueryCacheAllowed(true);
            LuceneReader requestReader = luceneReader.readerForRequest(context);
            IndexSearcher searcher = requestReader.searcher(queryCache, ALWAYS_CACHE);
            requestReaders.add(requestReader);
            weights.add(searcher.createWeight(searcher.rewrite(query), ScoreMode.COMPLETE_NO_SCORES, 1.0f));
        }
        assertNotSame(requestReaders.get(0).searcher(null, null), requestReaders.get(1).searcher(null, null));

        for (int i = 0; i < 2; i++) {
            assertEquals(1, countMatches(weights.get(i), requestReaders.get(i)));
        }
        assertEquals("the second scan is served from the shared query cache", 1, queryCache.getHitCount());
    }

    /** Counts the matches of {@code query}, scoring each leaf of {@code luceneReader} as the filter delegation does. */
    private static int countMatches(IndexSearcher searcher, LuceneReader luceneReader, Query query) throws IOException {
        return countMatches(searcher.createWeight(searcher.rewrite(query), ScoreMode.COMPLETE_NO_SCORES, 1.0f), luceneReader);
    }

    private static int countMatches(Weight weight, LuceneReader luceneReader) throws IOException {
        int matches = 0;
        for (LeafReaderContext leaf : luceneReader.directoryReader().leaves()) {
            Scorer scorer = weight.scorer(leaf);
            if (scorer != null) {
                while (scorer.iterator().nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {
                    matches++;
                }
            }
        }
        return matches;
    }

    /**
     * Hides the field {@code secret}, like field-level security. As the wrappers of a shard must, the leaves keep the core
     * cache key of the wrapped leaves.
     */
    private static DirectoryReader hideSecret(DirectoryReader directoryReader) throws IOException {
        return new FilterDirectoryReader(directoryReader, new FilterDirectoryReader.SubReaderWrapper() {
            @Override
            public LeafReader wrap(LeafReader leafReader) {
                return new FilterLeafReader(leafReader) {
                    @Override
                    public Terms terms(String field) throws IOException {
                        return "secret".equals(field) ? null : super.terms(field);
                    }

                    @Override
                    public CacheHelper getCoreCacheHelper() {
                        return in.getCoreCacheHelper();
                    }

                    @Override
                    public CacheHelper getReaderCacheHelper() {
                        return null;
                    }
                };
            }
        }) {
            @Override
            protected DirectoryReader doWrapDirectoryReader(DirectoryReader in) throws IOException {
                return hideSecret(in);
            }

            @Override
            public CacheHelper getReaderCacheHelper() {
                return in.getReaderCacheHelper();
            }
        };
    }
}
