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
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.FilterBinaryDocValues;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.search.VectorScorer;
import org.apache.lucene.search.suggest.document.CompletionTerms;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.CompiledAutomaton;
import org.opensearch.common.lucene.index.SequentialStoredFieldsLeafReader;

import java.io.IOException;

/**
 * Wraps an {@link IndexReader} with a {@link QueryCancellation}
 * which checks for cancelled or timed-out query.
 *
 * @opensearch.internal
 */
class ExitableDirectoryReader extends FilterDirectoryReader {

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

    ExitableDirectoryReader(DirectoryReader in, QueryCancellation queryCancellation) throws IOException {
        super(in, new SubReaderWrapper() {
            @Override
            public LeafReader wrap(LeafReader reader) {
                return new ExitableLeafReader(reader, queryCancellation);
            }
        });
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

        private ExitableLeafReader(LeafReader leafReader, QueryCancellation queryCancellation) {
            super(leafReader);
            this.queryCancellation = queryCancellation;
        }

        @Override
        public PointValues getPointValues(String field) throws IOException {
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
            return queryCancellation.isEnabled()
                ? new ExitableFloatVectorValues(floatVectorValues, queryCancellation)
                : floatVectorValues;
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

        private ExitableTerms(Terms terms, QueryCancellation queryCancellation) {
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

    private static class ExitableIntersectVisitor implements PointValues.IntersectVisitor {

        private static final int MAX_CALLS_BEFORE_QUERY_TIMEOUT_CHECK = (1 << 13) - 1; // 8191

        private PointValues.IntersectVisitor in;
        private final QueryCancellation queryCancellation;
        private int calls;

        private ExitableIntersectVisitor(QueryCancellation queryCancellation) {
            this.queryCancellation = queryCancellation;
        }

        private void checkAndThrowWithSampling() {
            if ((calls++ & MAX_CALLS_BEFORE_QUERY_TIMEOUT_CHECK) == 0) {
                queryCancellation.checkCancelled();
            }
        }

        private void setVisitor(PointValues.IntersectVisitor in) {
            this.in = in;
        }

        @Override
        public void visit(int docID) throws IOException {
            checkAndThrowWithSampling();
            in.visit(docID);
        }

        @Override
        public void visit(int docID, byte[] packedValue) throws IOException {
            checkAndThrowWithSampling();
            in.visit(docID, packedValue);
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
