/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/*
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.opensearch.search.internal;

import org.apache.lucene.codecs.StoredFieldsReader;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.ByteVectorValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterBinaryDocValues;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.search.DocAndFloatFeatureBuffer;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.VectorScorer;
import org.apache.lucene.search.suggest.document.CompletionTerms;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.IntsRef;
import org.apache.lucene.util.automaton.CompiledAutomaton;
import org.opensearch.common.lucene.index.SequentialStoredFieldsLeafReader;
import org.opensearch.core.common.Strings;

import java.io.IOException;

/**
 * Wraps an {@link IndexReader} with a {@link QueryCancellation}
 * which checks for cancelled or timed-out query.
 *
 * @opensearch.internal
 */
public class ExitableDirectoryReader extends FilterDirectoryReader {

    /**
     * Used to check if query cancellation is actually enabled
     * and if so use it to check if the query is cancelled or timed-out.
     */
    interface QueryCancellation {

        /**
         * Used to prevent unnecessary checks for cancellation
         * @return true if query cancellation is enabled
         */
        boolean isEnabled();

        /**
         * Call to check if the query is cancelled or timed-out.
         * If so a {@link RuntimeException} is thrown
         */
        void checkCancelled();
    }

    private final Runnable taskCancellation;
    private final Runnable searchStop;

    ExitableDirectoryReader(DirectoryReader in, QueryCancellation queryCancellation) throws IOException {
        this(in, queryCancellation, () -> {});
    }

    ExitableDirectoryReader(DirectoryReader in, QueryCancellation queryCancellation, Runnable taskCancellation) throws IOException {
        this(in, queryCancellation, taskCancellation, searchStop(queryCancellation, taskCancellation));
    }

    private ExitableDirectoryReader(DirectoryReader in, QueryCancellation queryCancellation, Runnable taskCancellation, Runnable searchStop)
        throws IOException {
        super(in, new SubReaderWrapper() {
            @Override
            public LeafReader wrap(LeafReader reader) {
                return new ExitableLeafReader(reader, queryCancellation, searchStop);
            }
        });
        this.taskCancellation = taskCancellation;
        this.searchStop = searchStop;
    }

    private static Runnable searchStop(QueryCancellation queryCancellation, Runnable taskCancellation) {
        return () -> {
            taskCancellation.run();
            if (queryCancellation.isEnabled()) {
                queryCancellation.checkCancelled();
            }
        };
    }

    /**
     * Returns a check that throws only when the search task that owns the reader is cancelled.
     * It ignores the request timeout, so one request's time limit does not stop work that other searches reuse,
     * such as a cached build.
     *
     * @param reader the top-level reader of a search; any other reader gets a check that does nothing
     * @return the task cancellation check
     */
    public static Runnable taskCancellationCheck(IndexReader reader) {
        return reader instanceof ExitableDirectoryReader exitable ? exitable.taskCancellation : () -> {};
    }

    /**
     * Returns a reader over the same segments whose wrapped terms and postings check only task cancellation.
     * A cached build loads segments through it, so the request timeout does not stop work that other searches reuse.
     *
     * @param reader the top-level reader of a search; any other reader is returned as it is
     * @return the reader to build cached data with
     * @throws IOException if the segments cannot be wrapped
     */
    public static DirectoryReader taskCancellationReader(DirectoryReader reader) throws IOException {
        if (reader instanceof ExitableDirectoryReader exitable) {
            final Runnable taskCancellation = exitable.taskCancellation;
            return new ExitableDirectoryReader(exitable.in, new QueryCancellation() {
                @Override
                public boolean isEnabled() {
                    return true;
                }

                @Override
                public void checkCancelled() {
                    taskCancellation.run();
                }
            }, taskCancellation);
        }
        return reader;
    }

    /**
     * Returns a check that throws when the search that owns the reader is stopped by any of its checks: task
     * cancellation, or the checks of its wrapped terms, postings and points, which include the request timeout.
     *
     * @param reader a top-level or leaf reader of a search; any other reader gets a check that does nothing
     * @return the search stop check
     */
    public static Runnable searchStopCheck(IndexReader reader) {
        if (reader instanceof ExitableDirectoryReader exitable) {
            return exitable.searchStop;
        }
        if (reader instanceof ExitableLeafReader exitable) {
            return exitable.searchStop;
        }
        return () -> {};
    }

    @Override
    protected DirectoryReader doWrapDirectoryReader(DirectoryReader in) {
        throw new UnsupportedOperationException("doWrapDirectoryReader() should never be invoked");
    }

    @Override
    public CacheHelper getReaderCacheHelper() {
        return in.getReaderCacheHelper();
    }

    /**
     * Wraps a {@link FilterLeafReader} with a {@link QueryCancellation}.
     */
    static class ExitableLeafReader extends SequentialStoredFieldsLeafReader {

        private final QueryCancellation queryCancellation;
        private final Runnable searchStop;

        private ExitableLeafReader(LeafReader leafReader, QueryCancellation queryCancellation, Runnable searchStop) {
            super(leafReader);
            this.queryCancellation = queryCancellation;
            this.searchStop = searchStop;
        }

        @Override
        public PointValues getPointValues(String field) throws IOException {
            if (Strings.isEmpty(field)) {
                return null;
            }
            final PointValues pointValues = in.getPointValues(field);
            if (pointValues == null) {
                return null;
            }
            return queryCancellation.isEnabled() ? new ExitablePointValues(pointValues, queryCancellation) : pointValues;
        }

        @Override
        public Terms terms(String field) throws IOException {
            Terms terms = in.terms(field);
            if (terms == null) {
                return null;
            }
            // If we have a suggest CompletionQuery then the CompletionWeight#bulkScorer() will check that
            // the terms are instanceof CompletionTerms (not generic FilterTerms) and will throw an exception
            // if that's not the case.
            return (queryCancellation.isEnabled() && terms instanceof CompletionTerms == false)
                ? new ExitableTerms(terms, queryCancellation)
                : terms;
        }

        @Override
        public FloatVectorValues getFloatVectorValues(String field) throws IOException {
            final FloatVectorValues floatVectorValues = in.getFloatVectorValues(field);
            if (floatVectorValues == null) {
                return null;
            }
            return queryCancellation.isEnabled() ? new ExitableFloatVectorValues(floatVectorValues, queryCancellation) : floatVectorValues;
        }

        @Override
        public ByteVectorValues getByteVectorValues(String field) throws IOException {
            final ByteVectorValues byteVectorValues = in.getByteVectorValues(field);
            if (byteVectorValues == null) {
                return null;
            }
            return queryCancellation.isEnabled() ? new ExitableByteVectorValues(byteVectorValues, queryCancellation) : byteVectorValues;
        }

        @Override
        public BinaryDocValues getBinaryDocValues(String field) throws IOException {
            final BinaryDocValues binaryDocValues = in.getBinaryDocValues(field);
            if (binaryDocValues == null) {
                return null;
            }
            return queryCancellation.isEnabled() ? new ExitableBinaryDocValues(binaryDocValues, queryCancellation) : binaryDocValues;
        }

        @Override
        public CacheHelper getCoreCacheHelper() {
            return in.getCoreCacheHelper();
        }

        @Override
        public CacheHelper getReaderCacheHelper() {
            return in.getReaderCacheHelper();
        }

        @Override
        protected StoredFieldsReader doGetSequentialStoredFieldsReader(StoredFieldsReader reader) {
            return reader;
        }
    }

    /**
     * Wrapper class for {@link FilterLeafReader.FilterTerms} that check for query cancellation or timeout.
     */
    static class ExitableTerms extends FilterLeafReader.FilterTerms {

        private final QueryCancellation queryCancellation;

        ExitableTerms(Terms terms, QueryCancellation queryCancellation) {
            super(terms);
            this.queryCancellation = queryCancellation;
        }

        @Override
        public TermsEnum intersect(CompiledAutomaton compiled, BytesRef startTerm) throws IOException {
            return new ExitableTermsEnum(in.intersect(compiled, startTerm), queryCancellation);
        }

        @Override
        public TermsEnum iterator() throws IOException {
            return new ExitableTermsEnum(in.iterator(), queryCancellation);
        }

        @Override
        public BytesRef getMin() throws IOException {
            return in.getMin();
        }

        @Override
        public BytesRef getMax() throws IOException {
            return in.getMax();
        }
    }

    /**
     * Wrapper class for {@link FilterLeafReader.FilterTermsEnum} that is used by {@link ExitableTerms} for
     * implementing an exitable enumeration of terms.
     */
    private static class ExitableTermsEnum extends FilterLeafReader.FilterTermsEnum {

        private static final int MAX_CALLS_BEFORE_QUERY_TIMEOUT_CHECK = (1 << 4) - 1; // 15

        private int calls;
        private final QueryCancellation queryCancellation;

        private ExitableTermsEnum(TermsEnum termsEnum, QueryCancellation queryCancellation) {
            super(termsEnum);
            this.queryCancellation = queryCancellation;
            this.queryCancellation.checkCancelled();
        }

        private void checkAndThrowWithSampling() {
            if ((calls++ & MAX_CALLS_BEFORE_QUERY_TIMEOUT_CHECK) == 0) {
                queryCancellation.checkCancelled();
            }
        }

        @Override
        public BytesRef next() throws IOException {
            checkAndThrowWithSampling();
            return in.next();
        }

        @Override
        public PostingsEnum postings(PostingsEnum reuse, int flags) throws IOException {
            // Let the codec reuse its postings implementation beneath our cancellation wrapper.
            if (reuse instanceof ExitablePostingsEnum exitable) {
                reuse = exitable.unwrap();
            }
            final PostingsEnum postings = in.postings(reuse, flags);
            return new ExitablePostingsEnum(postings, queryCancellation);
        }
    }

    /**
     * Wrapper class for {@link PostingsEnum} that checks for query cancellation or timeout
     * during document iteration. This closes the gap where field data loading iterates
     * postings (e.g., {@code OrdinalsBuilder.addDoc()}) without cancellation checks.
     *
     * <p>Extends {@link FilterLeafReader.FilterPostingsEnum} so that callers (including plugins
     * with custom codec PostingsEnum implementations) can use {@link #unwrap()} to access the
     * underlying delegate PostingsEnum.
     */
    static class ExitablePostingsEnum extends FilterLeafReader.FilterPostingsEnum {

        private static final int CANCELLATION_CHECK_INTERVAL = 1 << 13;
        // Bulk bitset filling is substantially cheaper per document than scalar iteration. Use the
        // same maximum doc-ID interval as CancellableBulkScorer, without fragmenting sparse lists.
        private static final int MAX_DOCS_PER_BITSET_CHECK = 1 << 20;

        private final QueryCancellation queryCancellation;
        private int calls;
        // docs filled since the last cancellation check. Starts at the budget so we check before the first fill.
        private int docsSinceBitSetCheck = MAX_DOCS_PER_BITSET_CHECK;

        ExitablePostingsEnum(PostingsEnum in, QueryCancellation queryCancellation) {
            super(in);
            this.queryCancellation = queryCancellation;
        }

        private void checkAndThrowWithSampling() {
            if ((calls++ & (CANCELLATION_CHECK_INTERVAL - 1)) == 0) {
                queryCancellation.checkCancelled();
            }
        }

        @Override
        public int nextDoc() throws IOException {
            checkAndThrowWithSampling();
            return super.nextDoc();
        }

        @Override
        public int advance(int target) throws IOException {
            checkAndThrowWithSampling();
            return super.advance(target);
        }

        @Override
        public int docIDRunEnd() throws IOException {
            return in.docIDRunEnd();
        }

        @Override
        public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
            // Delegate to the codec's bulk implementation, but bound each call since it bypasses
            // the cancellation checks in nextDoc() and advance().
            for (int doc = in.docID(); doc < upTo; doc = in.docID()) {
                if (docsSinceBitSetCheck >= MAX_DOCS_PER_BITSET_CHECK) {
                    queryCancellation.checkCancelled();
                    docsSinceBitSetCheck = 0;
                }
                final int limit = (int) Math.min((long) doc + MAX_DOCS_PER_BITSET_CHECK, upTo);
                in.intoBitSet(limit, bitSet, offset);
                docsSinceBitSetCheck += limit - doc;
            }
        }

        @Override
        public void nextPostings(int upTo, DocAndFloatFeatureBuffer buffer) throws IOException {
            final int remaining = CANCELLATION_CHECK_INTERVAL - (calls & (CANCELLATION_CHECK_INTERVAL - 1));
            if (remaining == CANCELLATION_CHECK_INTERVAL) {
                queryCancellation.checkCancelled();
            }
            // Preserve native batches even for sparse postings, whose doc-ID span may be large.
            in.nextPostings(upTo, buffer);
            final int size = Math.max(1, buffer.size);
            // Charge the returned postings to the scalar sampling budget. If the batch exhausts it,
            // make the next scalar or batch call check cancellation, even if it overshot the boundary.
            calls = size >= remaining ? 0 : calls + size;
        }
    }

    // delegates to PointValues but adds query cancellation checks
    private static class ExitablePointTree implements PointValues.PointTree {
        private final PointValues values;
        private final PointValues.PointTree pointTree;
        private final ExitableIntersectVisitor exitableIntersectVisitor;
        private final QueryCancellation queryCancellation;
        private int calls;

        private ExitablePointTree(PointValues values, PointValues.PointTree pointTree, QueryCancellation queryCancellation) {
            this.values = values;
            this.pointTree = pointTree;
            this.exitableIntersectVisitor = new ExitableIntersectVisitor(queryCancellation);
            this.queryCancellation = queryCancellation;
        }

        @Override
        public PointValues.PointTree clone() {
            queryCancellation.checkCancelled();
            return new ExitablePointTree(values, pointTree.clone(), queryCancellation);
        }

        @Override
        public boolean moveToChild() throws IOException {
            checkAndThrowWithSampling();
            return pointTree.moveToChild();
        }

        @Override
        public boolean moveToSibling() throws IOException {
            checkAndThrowWithSampling();
            return pointTree.moveToSibling();
        }

        @Override
        public boolean moveToParent() throws IOException {
            checkAndThrowWithSampling();
            return pointTree.moveToParent();
        }

        @Override
        public byte[] getMinPackedValue() {
            checkAndThrowWithSampling();
            return pointTree.getMinPackedValue();
        }

        @Override
        public byte[] getMaxPackedValue() {
            checkAndThrowWithSampling();
            return pointTree.getMaxPackedValue();
        }

        @Override
        public long size() {
            queryCancellation.checkCancelled();
            return pointTree.size();
        }

        @Override
        public void visitDocIDs(PointValues.IntersectVisitor visitor) throws IOException {
            queryCancellation.checkCancelled();
            pointTree.visitDocIDs(visitor);
        }

        @Override
        public void visitDocValues(PointValues.IntersectVisitor visitor) throws IOException {
            queryCancellation.checkCancelled();
            exitableIntersectVisitor.setVisitor(visitor);
            pointTree.visitDocValues(exitableIntersectVisitor);
        }

        // reuse ExitableIntersectVisitor#checkAndThrowWithSampling
        private void checkAndThrowWithSampling() {
            if ((calls++ & ExitableIntersectVisitor.MAX_CALLS_BEFORE_QUERY_TIMEOUT_CHECK) == 0) {
                queryCancellation.checkCancelled();
            }
        }
    }

    /**
     * Wrapper class for {@link PointValues} that checks for query cancellation or timeout.
     */
    static class ExitablePointValues extends PointValues {

        private final PointValues in;
        private final QueryCancellation queryCancellation;

        private ExitablePointValues(PointValues in, QueryCancellation queryCancellation) {
            this.in = in;
            this.queryCancellation = queryCancellation;
            this.queryCancellation.checkCancelled();
        }

        @Override
        public PointTree getPointTree() throws IOException {
            return new ExitablePointTree(in, in.getPointTree(), queryCancellation);
        }

        @Override
        public byte[] getMinPackedValue() throws IOException {
            queryCancellation.checkCancelled();
            return in.getMinPackedValue();
        }

        @Override
        public byte[] getMaxPackedValue() throws IOException {
            queryCancellation.checkCancelled();
            return in.getMaxPackedValue();
        }

        @Override
        public int getNumDimensions() throws IOException {
            queryCancellation.checkCancelled();
            return in.getNumDimensions();
        }

        @Override
        public int getNumIndexDimensions() throws IOException {
            queryCancellation.checkCancelled();
            return in.getNumIndexDimensions();
        }

        @Override
        public int getBytesPerDimension() throws IOException {
            queryCancellation.checkCancelled();
            return in.getBytesPerDimension();
        }

        @Override
        public long size() {
            queryCancellation.checkCancelled();
            return in.size();
        }

        @Override
        public int getDocCount() {
            queryCancellation.checkCancelled();
            return in.getDocCount();
        }
    }

    static class ExitableIntersectVisitor implements PointValues.IntersectVisitor {

        private static final int MAX_CALLS_BEFORE_QUERY_TIMEOUT_CHECK = (1 << 13) - 1; // 8191

        private PointValues.IntersectVisitor in;
        private final QueryCancellation queryCancellation;
        private int calls;

        ExitableIntersectVisitor(QueryCancellation queryCancellation) {
            this.queryCancellation = queryCancellation;
        }

        private void checkAndThrowWithSampling() {
            if ((calls++ & MAX_CALLS_BEFORE_QUERY_TIMEOUT_CHECK) == 0) {
                queryCancellation.checkCancelled();
            }
        }

        // Charges a bulk visit of `count` docs to the sampling budget, so bulk visits can be forwarded.
        private void checkAndThrowWithSampling(long count) {
            final int remaining = MAX_CALLS_BEFORE_QUERY_TIMEOUT_CHECK + 1 - (calls & MAX_CALLS_BEFORE_QUERY_TIMEOUT_CHECK);
            if (remaining == MAX_CALLS_BEFORE_QUERY_TIMEOUT_CHECK + 1) {
                queryCancellation.checkCancelled();
            }
            calls = count >= remaining ? 0 : calls + (int) count;
        }

        void setVisitor(PointValues.IntersectVisitor in) {
            this.in = in;
        }

        @Override
        public void visit(int docID) throws IOException {
            checkAndThrowWithSampling();
            in.visit(docID);
        }

        @Override
        public void visit(DocIdSetIterator iterator) throws IOException {
            checkAndThrowWithSampling(iterator.cost());
            in.visit(iterator);
        }

        @Override
        public void visit(IntsRef ref) throws IOException {
            checkAndThrowWithSampling(ref.length);
            in.visit(ref);
        }

        @Override
        public void visit(int docID, byte[] packedValue) throws IOException {
            checkAndThrowWithSampling();
            in.visit(docID, packedValue);
        }

        @Override
        public void visit(DocIdSetIterator iterator, byte[] packedValue) throws IOException {
            checkAndThrowWithSampling(iterator.cost());
            in.visit(iterator, packedValue);
        }

        @Override
        public PointValues.Relation compare(byte[] minPackedValue, byte[] maxPackedValue) {
            queryCancellation.checkCancelled();
            return in.compare(minPackedValue, maxPackedValue);
        }

        @Override
        public void grow(int count) {
            queryCancellation.checkCancelled();
            in.grow(count);
        }
    }

    /**
     * Calls the {@link QueryCancellation} check once every {@link #DOCS_BETWEEN_CANCELLATION_CHECK} doc IDs. Used by the
     * exitable vector and binary doc value iterators so a {@code script_score} that only reads vectors still stops
     * promptly on a timeout or task cancellation. 1,000 is the interval Lucene's own {@code ExitableDirectoryReader}
     * uses for doc values and vectors.
     */
    static final class CancellationCheckpoint {

        static final int DOCS_BETWEEN_CANCELLATION_CHECK = 1000;

        private final QueryCancellation queryCancellation;
        private int docsSinceCheck;

        CancellationCheckpoint(QueryCancellation queryCancellation) {
            this.queryCancellation = queryCancellation;
        }

        void check() {
            if (++docsSinceCheck >= DOCS_BETWEEN_CANCELLATION_CHECK) {
                docsSinceCheck = 0;
                queryCancellation.checkCancelled();
            }
        }
    }

    /**
     * Wraps a {@link KnnVectorValues.DocIndexIterator} so advancing through docs is checked for cancellation. Used by
     * both the float and byte vector value wrappers.
     */
    private static final class ExitableDocIndexIterator extends KnnVectorValues.DocIndexIterator {

        private final KnnVectorValues.DocIndexIterator in;
        private final CancellationCheckpoint checkpoint;

        private ExitableDocIndexIterator(KnnVectorValues.DocIndexIterator in, CancellationCheckpoint checkpoint) {
            this.in = in;
            this.checkpoint = checkpoint;
        }

        @Override
        public int index() {
            return in.index();
        }

        @Override
        public int docID() {
            return in.docID();
        }

        @Override
        public int nextDoc() throws IOException {
            checkpoint.check();
            return in.nextDoc();
        }

        @Override
        public int advance(int target) throws IOException {
            checkpoint.check();
            return in.advance(target);
        }

        @Override
        public long cost() {
            return in.cost();
        }
    }

    /**
     * Wrapper for {@link FloatVectorValues} that checks for query cancellation or timeout while a script iterates the
     * vectors. All value reads delegate unchanged, so scores are identical.
     */
    static class ExitableFloatVectorValues extends FloatVectorValues {

        private final FloatVectorValues in;
        private final QueryCancellation queryCancellation;
        private final CancellationCheckpoint checkpoint;

        private ExitableFloatVectorValues(FloatVectorValues in, QueryCancellation queryCancellation) {
            this.in = in;
            this.queryCancellation = queryCancellation;
            this.checkpoint = new CancellationCheckpoint(queryCancellation);
            this.queryCancellation.checkCancelled();
        }

        @Override
        public float[] vectorValue(int ord) throws IOException {
            return in.vectorValue(ord);
        }

        @Override
        public int dimension() {
            return in.dimension();
        }

        @Override
        public int size() {
            return in.size();
        }

        @Override
        public int ordToDoc(int ord) {
            return in.ordToDoc(ord);
        }

        @Override
        public VectorEncoding getEncoding() {
            return in.getEncoding();
        }

        @Override
        public VectorScorer scorer(float[] query) throws IOException {
            return in.scorer(query);
        }

        @Override
        public VectorScorer rescorer(float[] target) throws IOException {
            // The default rescorer() falls back to scorer(), which would drop a codec's full-precision rescorer
            return in.rescorer(target);
        }

        @Override
        public void prefetch(int[] ords, int numOrds) throws IOException {
            in.prefetch(ords, numOrds);
        }

        @Override
        public Bits getAcceptOrds(Bits acceptDocs) {
            return in.getAcceptOrds(acceptDocs);
        }

        @Override
        public int getVectorByteLength() {
            return in.getVectorByteLength();
        }

        @Override
        public DocIndexIterator iterator() {
            return new ExitableDocIndexIterator(in.iterator(), checkpoint);
        }

        @Override
        public FloatVectorValues copy() throws IOException {
            // Keep copies cancellable: Lucene and k-NN both copy vector values before iterating.
            return new ExitableFloatVectorValues(in.copy(), queryCancellation);
        }
    }

    /**
     * Wrapper for {@link ByteVectorValues} that checks for query cancellation or timeout while a script iterates the
     * vectors. All value reads delegate unchanged, so scores are identical.
     */
    static class ExitableByteVectorValues extends ByteVectorValues {

        private final ByteVectorValues in;
        private final QueryCancellation queryCancellation;
        private final CancellationCheckpoint checkpoint;

        private ExitableByteVectorValues(ByteVectorValues in, QueryCancellation queryCancellation) {
            this.in = in;
            this.queryCancellation = queryCancellation;
            this.checkpoint = new CancellationCheckpoint(queryCancellation);
            this.queryCancellation.checkCancelled();
        }

        @Override
        public byte[] vectorValue(int ord) throws IOException {
            return in.vectorValue(ord);
        }

        @Override
        public int dimension() {
            return in.dimension();
        }

        @Override
        public int size() {
            return in.size();
        }

        @Override
        public int ordToDoc(int ord) {
            return in.ordToDoc(ord);
        }

        @Override
        public VectorEncoding getEncoding() {
            return in.getEncoding();
        }

        @Override
        public VectorScorer scorer(byte[] query) throws IOException {
            return in.scorer(query);
        }

        @Override
        public VectorScorer rescorer(byte[] target) throws IOException {
            // The default rescorer() falls back to scorer(), which would drop a codec's full-precision rescorer
            return in.rescorer(target);
        }

        @Override
        public void prefetch(int[] ords, int numOrds) throws IOException {
            in.prefetch(ords, numOrds);
        }

        @Override
        public Bits getAcceptOrds(Bits acceptDocs) {
            return in.getAcceptOrds(acceptDocs);
        }

        @Override
        public int getVectorByteLength() {
            return in.getVectorByteLength();
        }

        @Override
        public DocIndexIterator iterator() {
            return new ExitableDocIndexIterator(in.iterator(), checkpoint);
        }

        @Override
        public ByteVectorValues copy() throws IOException {
            return new ExitableByteVectorValues(in.copy(), queryCancellation);
        }
    }

    /**
     * Wrapper for {@link BinaryDocValues} that checks for query cancellation or timeout while a script reads binary doc
     * values (older k-NN field formats store vectors here). Extends {@link FilterBinaryDocValues} so value reads
     * delegate unchanged, matching Lucene's own {@code ExitableDirectoryReader}.
     */
    static class ExitableBinaryDocValues extends FilterBinaryDocValues {

        private final CancellationCheckpoint checkpoint;

        private ExitableBinaryDocValues(BinaryDocValues in, QueryCancellation queryCancellation) {
            super(in);
            this.checkpoint = new CancellationCheckpoint(queryCancellation);
            queryCancellation.checkCancelled();
        }

        @Override
        public int nextDoc() throws IOException {
            checkpoint.check();
            return super.nextDoc();
        }

        @Override
        public int advance(int target) throws IOException {
            checkpoint.check();
            return super.advance(target);
        }

        @Override
        public boolean advanceExact(int target) throws IOException {
            checkpoint.check();
            return super.advanceExact(target);
        }
    }
}
