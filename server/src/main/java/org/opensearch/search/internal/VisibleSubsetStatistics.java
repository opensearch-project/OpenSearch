/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.internal;

import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.CollectionStatistics;
import org.apache.lucene.search.ConjunctionUtils;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.TermStatistics;
import org.apache.lucene.search.Weight;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.IOBooleanSupplier;
import org.apache.lucene.util.RamUsageEstimator;
import org.opensearch.common.Nullable;
import org.opensearch.common.annotation.InternalApi;
import org.opensearch.common.lucene.search.Queries;
import org.opensearch.common.util.BigArrays;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.indices.breaker.CircuitBreakerService;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.index.cache.filteredstats.FilteredSegmentStats;
import org.opensearch.index.cache.filteredstats.FilteredStatsCache;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Per-search BM25 statistics over live documents admitted by one mandatory filter. When the context has a
 * {@link FilteredStatsCache}, the per-segment values come from it and are stored in it.
 *
 * @opensearch.internal
 */
@InternalApi
public final class VisibleSubsetStatistics {
    private static final int CANCELLATION_INTERVAL = 1024;
    private final IndexSearcher searcher;
    private final SearchContext context;
    private final Query filter;
    private final Runnable checkCancelled;
    private final CircuitBreaker breaker;
    private final Map<String, CollectionStatistics> fields = new HashMap<>();
    private final Map<String, Boolean> fieldsHeld = new HashMap<>();
    private final List<LeafReaderContext> leaves;
    private FilteredSegmentStats[] visible;
    private int maxDoc;

    VisibleSubsetStatistics(IndexSearcher searcher, SearchContext context, Query filter, Runnable checkCancelled) {
        this.searcher = searcher;
        this.context = context;
        this.filter = filter;
        this.checkCancelled = checkCancelled;
        this.leaves = searcher.getIndexReader().leaves();
        BigArrays arrays = context.bigArrays();
        CircuitBreakerService breakers = arrays == null ? null : arrays.breakerService();
        breaker = breakers == null ? null : breakers.getBreaker(CircuitBreaker.REQUEST);
    }

    Query filter() {
        return filter;
    }

    int maxDoc() throws IOException {
        visibleDocs();
        return maxDoc;
    }

    private void checkCancellation() {
        // Requests that run without a search task, such as _explain, cannot be cancelled this way.
        if (context.getTask() != null && context.isCancelled()) {
            throw new TaskCancelledException("Cancelled while computing visible document statistics");
        }
        checkCancelled.run();
    }

    // Use a plain searcher so evaluating the filter cannot recursively request scoped statistics.
    private synchronized FilteredSegmentStats[] visibleDocs() throws IOException {
        if (visible != null) {
            return visible;
        }
        checkCancellation();
        IndexSearcher plain = new IndexSearcher(searcher.getIndexReader());
        plain.setQueryCache(searcher.getQueryCache());
        plain.setQueryCachingPolicy(searcher.getQueryCachingPolicy());
        // Rewritten once, so every segment of this request uses the same cache key.
        Query rewritten = plain.rewrite(filter);
        Weight weight = plain.createWeight(rewritten, ScoreMode.COMPLETE_NO_SCORES, 1f);
        BitSetProducer parents = context.mapperService() != null && context.mapperService().hasNested()
            ? context.bitsetFilterCache().getBitSetProducer(Queries.newNonNestedFilter())
            : null;
        FilteredStatsCache cache = context.filteredStatsCache();
        FilteredSegmentStats[] segments = new FilteredSegmentStats[leaves.size()];
        int count = 0;
        for (LeafReaderContext leaf : leaves) {
            checkCancellation();
            FilteredStatsCache.Computation<BitSet> build = () -> segmentVisibleDocs(
                weight,
                leaf,
                parents,
                () -> chargeVisibleDocs(leaf),
                this::checkCancellation
            );
            FilteredSegmentStats segment = cache == null
                ? FilteredSegmentStats.uncached(build.compute())
                : cache.segment(leaf, rewritten, build);
            segments[leaf.ord] = segment;
            count += segment.visibleCount();
        }
        maxDoc = count;
        visible = segments;
        return visible;
    }

    // The request holds the bitset it builds until its context closes.
    private void chargeVisibleDocs(LeafReaderContext leaf) {
        if (breaker != null) {
            long bytes = visibleBitSetBytes(leaf.reader().maxDoc());
            breaker.addEstimateBytesAndMaybeBreak(bytes, "visible_docs");
            context.addReleasable(() -> breaker.addWithoutBreaking(-bytes));
        }
    }

    /**
     * Builds the visible documents of one segment: the live documents the filter admits and, under a nested mapping,
     * the whole block of each admitted root document.
     *
     * @param filter the weight of the rewritten filter
     * @param leaf the segment
     * @param parents the root documents of a nested mapping, or {@code null} when there is none
     * @param beforeBuild runs before the bitset is allocated, for example to charge a breaker
     * @param checkCancelled throws when the caller is cancelled
     * @return the visible documents, or {@code null} when the segment has none
     * @throws IOException if the segment cannot be read
     */
    public static BitSet segmentVisibleDocs(
        Weight filter,
        LeafReaderContext leaf,
        @Nullable BitSetProducer parents,
        Runnable beforeBuild,
        Runnable checkCancelled
    ) throws IOException {
        Scorer scorer = filter.scorer(leaf);
        if (scorer == null) {
            return null;
        }
        beforeBuild.run();
        FixedBitSet docs = new FixedBitSet(leaf.reader().maxDoc());
        BitSet roots = parents == null ? null : parents.getBitSet(leaf);
        if (parents != null && roots == null) {
            return null;
        }
        Bits live = leaf.reader().getLiveDocs();
        DocIdSetIterator matches = scorer.iterator();
        int visited = 0;
        for (int doc = matches.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = matches.nextDoc()) {
            if ((visited++ % CANCELLATION_INTERVAL) == 0) {
                checkCancelled.run();
            }
            if (live == null || live.get(doc)) {
                includeDocument(docs, roots, doc);
            }
        }
        return docs.cardinality() > 0 ? docs : null;
    }

    // Nested documents are indexed in a block ending with their root. Ignore standalone child matches.
    static void includeDocument(FixedBitSet docs, BitSet roots, int doc) {
        if (roots == null) {
            docs.set(doc);
        } else if (roots.get(doc)) {
            int start = doc == 0 ? 0 : roots.prevSetBit(doc - 1) + 1;
            docs.set(start, doc + 1);
        }
    }

    /** Count actual postings, including stacked tokens. A missing field contributes nothing to DFS. */
    synchronized CollectionStatistics collectionStatistics(String field) throws IOException {
        if (fields.containsKey(field)) {
            return fields.get(field);
        }
        FilteredSegmentStats[] segments = visibleDocs();
        long docCount = 0;
        long totalTermFreq = 0;
        long docFreq = 0;
        for (LeafReaderContext leaf : leaves) {
            BitSet docs = segments[leaf.ord].visibleDocs();
            if (docs == null) {
                continue;
            }
            long[] counts = segments[leaf.ord].field(
                field,
                () -> segmentFieldStatistics(leaf, docs, field, breaker, this::checkCancellation)
            );
            docCount += counts[0];
            totalTermFreq += counts[1];
            docFreq += counts[2];
        }
        CollectionStatistics result = docCount == 0 ? null : new CollectionStatistics(field, maxDoc, docCount, totalTermFreq, docFreq);
        fields.put(field, result);
        return result;
    }

    /**
     * Counts the postings of a field over the visible documents of one segment.
     *
     * @param leaf the segment
     * @param docs the segment's visible documents
     * @param field the field
     * @param breaker charged for a temporary bitset while the count runs, or {@code null}
     * @param checkCancelled throws when the caller is cancelled
     * @return {@code [docCount, sumTotalTermFreq, sumDocFreq]} over the visible documents
     * @throws IOException if the segment cannot be read
     */
    public static long[] segmentFieldStatistics(
        LeafReaderContext leaf,
        BitSet docs,
        String field,
        @Nullable CircuitBreaker breaker,
        Runnable checkCancelled
    ) throws IOException {
        Terms terms = leaf.reader().terms(field);
        if (terms == null) {
            return new long[3];
        }
        int size = leaf.reader().maxDoc();
        long bytes = visibleBitSetBytes(size);
        if (breaker != null) {
            breaker.addEstimateBytesAndMaybeBreak(bytes, "visible_docs_with_field");
        }
        try {
            Counts counts = new Counts(checkCancelled);
            FixedBitSet withField = new FixedBitSet(size);
            TermsEnum iterator = terms.iterator();
            PostingsEnum postings = null;
            while (iterator.next() != null) {
                checkCancelled.run();
                postings = iterator.postings(postings, PostingsEnum.FREQS);
                counts.add(postings, docs, withField);
            }
            return new long[] { withField.cardinality(), counts.totalTermFreq, counts.docFreq };
        } finally {
            if (breaker != null) {
                breaker.addWithoutBreaking(-bytes);
            }
        }
    }

    /**
     * Whether any visible document holds a term of the field, which is when {@link #collectionStatistics} is not null.
     * This stops at the first such document and reads, per segment, the cheapest source that answers it exactly.
     */
    synchronized boolean hasVisibleDocumentWithField(String field) throws IOException {
        if (fields.containsKey(field)) {
            return fields.get(field) != null;
        }
        Boolean held = fieldsHeld.get(field);
        if (held == null) {
            FilteredSegmentStats[] segments = visibleDocs();
            held = false;
            for (LeafReaderContext leaf : leaves) {
                FilteredSegmentStats segment = segments[leaf.ord];
                if (segment.visibleDocs() == null) {
                    continue;
                }
                // A count the cache already holds answers without reading the segment.
                long[] cached = segment.cachedField(field);
                if (cached != null ? cached[0] > 0 : holdsField(leaf.reader(), field, segment.visibleDocs(), segment.visibleCount())) {
                    held = true;
                    break;
                }
            }
            fieldsHeld.put(field, held);
        }
        return held;
    }

    private boolean holdsField(LeafReader reader, String field, BitSet docs, int visibleCount) throws IOException {
        Terms terms = reader.terms(field);
        if (terms == null) {
            return false;
        }
        // The documents with the field and the visible documents must overlap when together they outnumber the segment.
        // getDocCount also counts deleted documents, but every visible document is live, so the overlap is live.
        if ((long) terms.getDocCount() + visibleCount > reader.maxDoc()) {
            return true;
        }
        checkCancellation();
        FieldInfo info = reader.getFieldInfos().fieldInfo(field);
        if (info != null && info.hasNorms()) {
            // Lucene writes a norm of 0 only for a document whose field has no tokens, and a nonzero norm otherwise.
            NumericDocValues norms = reader.getNormValues(field);
            return norms != null && anyMatch(docs, norms, () -> norms.longValue() != 0);
        }
        // Without norms, as for match_only_text or norms disabled, the postings are the only source. Text fields have no
        // doc values. The walk stops at the first visible document.
        TermsEnum iterator = terms.iterator();
        PostingsEnum postings = null;
        while (iterator.next() != null) {
            checkCancellation();
            postings = iterator.postings(postings, PostingsEnum.NONE);
            if (anyMatch(docs, postings, () -> true)) {
                return true;
            }
        }
        return false;
    }

    private boolean anyMatch(BitSet docs, DocIdSetIterator candidates, IOBooleanSupplier accept) throws IOException {
        DocIdSetIterator both = ConjunctionUtils.intersectIterators(
            Arrays.asList(new BitSetIterator(docs, docs.approximateCardinality()), candidates)
        );
        int visited = 0;
        for (int doc = both.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = both.nextDoc()) {
            if (accept.get()) {
                return true;
            }
            if ((++visited % CANCELLATION_INTERVAL) == 0) {
                checkCancellation();
            }
        }
        return false;
    }

    TermStatistics termStatistics(Term term) throws IOException {
        FilteredSegmentStats[] segments = visibleDocs();
        long docFreq = 0;
        long totalTermFreq = 0;
        for (LeafReaderContext leaf : leaves) {
            BitSet docs = segments[leaf.ord].visibleDocs();
            if (docs == null) {
                continue;
            }
            checkCancellation();
            long[] counts = segments[leaf.ord].term(term, () -> segmentTermStatistics(leaf, docs, term, this::checkCancellation));
            if (counts != null) {
                docFreq += counts[0];
                totalTermFreq += counts[1];
            }
        }
        return docFreq == 0 ? null : new TermStatistics(term.bytes(), docFreq, totalTermFreq);
    }

    // [docFreq, totalTermFreq] of a term over the visible documents of one segment, or null when none holds it.
    private static long[] segmentTermStatistics(LeafReaderContext leaf, BitSet docs, Term term, Runnable checkCancelled)
        throws IOException {
        Terms terms = leaf.reader().terms(term.field());
        if (terms == null) {
            return null;
        }
        TermsEnum iterator = terms.iterator();
        if (iterator.seekExact(term.bytes()) == false) {
            return null;
        }
        Counts counts = new Counts(checkCancelled);
        counts.add(iterator.postings(null, PostingsEnum.FREQS), docs, null);
        return counts.docFreq == 0 ? null : new long[] { counts.docFreq, counts.totalTermFreq };
    }

    private static final class Counts {
        private final Runnable checkCancelled;
        long docFreq;
        long totalTermFreq;

        Counts(Runnable checkCancelled) {
            this.checkCancelled = checkCancelled;
        }

        // Leapfrog the postings against the visible bitset: the conjunction advances whichever side is behind, so the
        // cost is O(min(visible, docFreq)) rather than O(docFreq). The counts are the same as a full walk.
        void add(PostingsEnum postings, BitSet docs, FixedBitSet withField) throws IOException {
            DocIdSetIterator both = ConjunctionUtils.intersectIterators(
                Arrays.asList(new BitSetIterator(docs, docs.approximateCardinality()), postings)
            );
            int visited = 0;
            for (int doc = both.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = both.nextDoc()) {
                if ((visited++ % CANCELLATION_INTERVAL) == 0) {
                    checkCancelled.run();
                }
                docFreq++;
                totalTermFreq += postings.freq();
                if (withField != null) {
                    withField.set(doc);
                }
            }
        }
    }

    /** Heap bytes of the visible-doc bitset for a segment with {@code maxDoc} documents. */
    static long visibleBitSetBytes(int maxDoc) {
        return FIXED_BIT_SET_SHALLOW_BYTES + RamUsageEstimator.alignObjectSize(
            RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) FixedBitSet.bits2words(maxDoc) * Long.BYTES
        );
    }

    private static final long FIXED_BIT_SET_SHALLOW_BYTES = RamUsageEstimator.shallowSizeOfInstance(FixedBitSet.class);
}
