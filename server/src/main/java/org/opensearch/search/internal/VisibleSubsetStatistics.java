/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.internal;

import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexOptions;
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
import org.apache.lucene.search.similarities.Similarity;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.IOBooleanSupplier;
import org.apache.lucene.util.RamUsageEstimator;
import org.apache.lucene.util.SmallFloat;
import org.opensearch.common.lucene.search.Queries;
import org.opensearch.common.util.BigArrays;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.indices.breaker.CircuitBreakerService;
import org.opensearch.core.tasks.TaskCancelledException;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Per-search BM25 statistics over live documents admitted by one mandatory filter. */
final class VisibleSubsetStatistics {
    private static final int CANCELLATION_INTERVAL = 1024;
    private final IndexSearcher searcher;
    private final SearchContext context;
    private final Query filter;
    private final Runnable checkCancelled;
    private final CircuitBreaker breaker;
    private final Map<String, CollectionStatistics> fields = new HashMap<>();
    private final Map<String, Boolean> fieldsHeld = new HashMap<>();
    private final List<LeafReaderContext> leaves;
    private BitSet[] visible;
    private int[] visibleCounts;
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
    private synchronized BitSet[] visibleDocs() throws IOException {
        if (visible != null) {
            return visible;
        }
        checkCancellation();
        IndexSearcher plain = new IndexSearcher(searcher.getIndexReader());
        plain.setQueryCache(searcher.getQueryCache());
        plain.setQueryCachingPolicy(searcher.getQueryCachingPolicy());
        Weight weight = plain.createWeight(plain.rewrite(filter), ScoreMode.COMPLETE_NO_SCORES, 1f);
        BitSetProducer parents = context.mapperService() != null && context.mapperService().hasNested()
            ? context.bitsetFilterCache().getBitSetProducer(Queries.newNonNestedFilter())
            : null;
        BitSet[] segments = new BitSet[leaves.size()];
        int[] counts = new int[leaves.size()];
        int count = 0;
        for (LeafReaderContext leaf : leaves) {
            checkCancellation();
            Scorer scorer = weight.scorer(leaf);
            if (scorer == null) {
                continue;
            }
            int size = leaf.reader().maxDoc();
            if (breaker != null) {
                long bytes = visibleBitSetBytes(size);
                breaker.addEstimateBytesAndMaybeBreak(bytes, "visible_docs");
                context.addReleasable(() -> breaker.addWithoutBreaking(-bytes));
            }
            FixedBitSet docs = new FixedBitSet(size);
            BitSet roots = parents == null ? null : parents.getBitSet(leaf);
            if (parents != null && roots == null) {
                continue;
            }
            Bits live = leaf.reader().getLiveDocs();
            DocIdSetIterator matches = scorer.iterator();
            int visited = 0;
            for (int doc = matches.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = matches.nextDoc()) {
                if ((visited++ % CANCELLATION_INTERVAL) == 0) {
                    checkCancellation();
                }
                if (live == null || live.get(doc)) {
                    includeDocument(docs, roots, doc);
                }
            }
            int cardinality = docs.cardinality();
            if (cardinality > 0) {
                segments[leaf.ord] = docs;
                counts[leaf.ord] = cardinality;
                count += cardinality;
            }
        }
        maxDoc = count;
        visibleCounts = counts;
        visible = segments;
        return visible;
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

    /**
     * Field statistics over the visible documents. When the field scores with BM25 and has norms and term frequencies,
     * the field length comes from the norms in one pass over the visible documents: a norm stores a length of 24 tokens
     * or more as a bucket, so each norm counts as the middle of its bucket, and tokens that share a position are not in
     * it. Every other field is counted exactly from the postings. A field that no visible document holds contributes
     * nothing to DFS.
     */
    synchronized CollectionStatistics collectionStatistics(String field) throws IOException {
        if (fields.containsKey(field)) {
            return fields.get(field);
        }
        BitSet[] docs = visibleDocs();
        long docCount = 0;
        long sumTotalTermFreq = 0;
        long sumDocFreq = 0;
        for (LeafReaderContext leaf : leaves) {
            if (docs[leaf.ord] == null) {
                continue;
            }
            checkCancellation();
            Terms terms = leaf.reader().terms(field);
            if (terms == null) {
                continue;
            }
            long[] segment = scoresWithBm25(field) ? fromNorms(leaf, docs[leaf.ord], field) : null;
            if (segment == null) {
                segment = fromPostings(leaf, docs[leaf.ord], terms);
            }
            docCount += segment[0];
            sumTotalTermFreq += segment[1];
            sumDocFreq += segment[2];
        }
        CollectionStatistics result = docCount == 0
            ? null
            : new CollectionStatistics(field, maxDoc, docCount, sumTotalTermFreq, sumDocFreq);
        fields.put(field, result);
        return result;
    }

    /**
     * Whether the field scores with BM25, the only similarity for which the norms method is used. BM25 reads only the
     * document count and the average field length; other similarities can read sumTotalTermFreq and sumDocFreq in other
     * ways, so they get exact statistics. The searcher scopes only BM25 fields, so through it this is always true.
     */
    private boolean scoresWithBm25(String field) {
        Similarity similarity = searcher.getSimilarity();
        // With a visible subset the searcher wraps its similarity to drop placeholder statistics; the wrapped one decides.
        if (similarity instanceof VisibleSubsetSimilarity visible) {
            similarity = visible.delegate();
        }
        return ContextIndexSearcher.scoresWithBm25(similarity, field);
    }

    /**
     * Returns a segment's {@code [docCount, sumTotalTermFreq, sumDocFreq]} from norms, or null when the field has no
     * norms or no term frequencies. BM25 does not read sumDocFreq, and counting it needs the postings, so it is the
     * smallest value that CollectionStatistics allows.
     */
    private long[] fromNorms(LeafReaderContext leaf, BitSet visible, String field) throws IOException {
        NumericDocValues norms = leaf.reader().getNormValues(field);
        FieldInfo info = leaf.reader().getFieldInfos().fieldInfo(field);
        if (norms == null || info == null || info.getIndexOptions().compareTo(IndexOptions.DOCS_AND_FREQS) < 0) {
            return null;
        }
        long docCount = 0;
        long doubledLength = 0;
        BitSetIterator iterator = new BitSetIterator(visible, visible.approximateCardinality());
        int visited = 0;
        for (int doc = iterator.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = iterator.nextDoc()) {
            if ((visited++ % CANCELLATION_INTERVAL) == 0) {
                checkCancellation();
            }
            // A norm of 0 is a field value with no tokens, which Lucene does not count in docCount either.
            if (norms.advanceExact(doc) && norms.longValue() != 0) {
                docCount++;
                doubledLength += normLengthTimesTwo((byte) norms.longValue());
            }
        }
        if (docCount == 0) {
            return new long[] { 0, 0, 0 };
        }
        return new long[] { docCount, Math.max((doubledLength + 1) / 2, docCount), docCount };
    }

    /**
     * Returns twice the middle of the field lengths a BM25 norm stands for, so that a sum stays an integer.
     *
     * @param norm the norm as Lucene stores it
     * @return twice the middle length of the norm's bucket; twice the length itself below 24 tokens
     */
    static long normLengthTimesTwo(byte norm) {
        int low = SmallFloat.byte4ToInt(norm);
        int unsigned = Byte.toUnsignedInt(norm);
        if (unsigned < EXACT_NORM_LENGTHS || unsigned == 255) {
            return 2L * low;
        }
        int nextBucket = SmallFloat.byte4ToInt((byte) (unsigned + 1));
        return (long) low + nextBucket - 1;
    }

    /** Lengths below this value are stored exactly in a norm; longer ones are rounded down to a bucket. */
    private static final int EXACT_NORM_LENGTHS = 24;

    /** Counts a segment's {@code [docCount, sumTotalTermFreq, sumDocFreq]} exactly from the postings. */
    private long[] fromPostings(LeafReaderContext leaf, BitSet visible, Terms terms) throws IOException {
        int size = leaf.reader().maxDoc();
        long bytes = visibleBitSetBytes(size);
        if (breaker != null) {
            breaker.addEstimateBytesAndMaybeBreak(bytes, "visible_docs_with_field");
        }
        try {
            FixedBitSet withField = new FixedBitSet(size);
            Counts counts = new Counts();
            TermsEnum iterator = terms.iterator();
            PostingsEnum postings = null;
            while (iterator.next() != null) {
                checkCancellation();
                postings = iterator.postings(postings, PostingsEnum.FREQS);
                counts.add(postings, visible, withField);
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
            BitSet[] docs = visibleDocs();
            held = false;
            for (LeafReaderContext leaf : leaves) {
                if (docs[leaf.ord] != null && holdsField(leaf.reader(), field, docs[leaf.ord], visibleCounts[leaf.ord])) {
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
        BitSet[] docs = visibleDocs();
        Counts counts = new Counts();
        for (LeafReaderContext leaf : leaves) {
            if (docs[leaf.ord] == null) {
                continue;
            }
            checkCancellation();
            Terms terms = leaf.reader().terms(term.field());
            if (terms != null) {
                TermsEnum iterator = terms.iterator();
                if (iterator.seekExact(term.bytes())) {
                    counts.add(iterator.postings(null, PostingsEnum.FREQS), docs[leaf.ord], null);
                }
            }
        }
        return counts.docFreq == 0 ? null : new TermStatistics(term.bytes(), counts.docFreq, counts.totalTermFreq);
    }

    private final class Counts {
        long docFreq;
        long totalTermFreq;

        // Leapfrog the postings against the visible bitset: the conjunction advances whichever side is behind, so the
        // cost is O(min(visible, docFreq)) rather than O(docFreq).
        void add(PostingsEnum postings, BitSet docs, FixedBitSet withField) throws IOException {
            DocIdSetIterator both = ConjunctionUtils.intersectIterators(
                Arrays.asList(new BitSetIterator(docs, docs.approximateCardinality()), postings)
            );
            int visited = 0;
            for (int doc = both.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = both.nextDoc()) {
                if ((visited++ % CANCELLATION_INTERVAL) == 0) {
                    checkCancellation();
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
