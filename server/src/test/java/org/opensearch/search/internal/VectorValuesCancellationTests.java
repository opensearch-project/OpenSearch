/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.internal;

import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.ByteVectorValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Unit tests for the vector and binary doc value wrapping added to {@link ExitableDirectoryReader}. A
 * {@code script_score} search reads only these, so without the wrapping a cancelled or timed-out search keeps scoring
 * to the next window boundary. Each wrapped iterator must run the cancellation check as it advances, keep copies
 * cancellable, read values unchanged, and add nothing when cancellation is disabled.
 */
public class VectorValuesCancellationTests extends OpenSearchTestCase {

    private static final String FLOAT_FIELD = "float_vec";
    private static final String BYTE_FIELD = "byte_vec";
    private static final String BINARY_FIELD = "binary_dv";
    private static final int NUM_DOCS = 2500;
    private static final int DIM = 4;

    private Directory dir;
    private DirectoryReader reader;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        dir = newDirectory();
        try (IndexWriter w = new IndexWriter(dir, new IndexWriterConfig(null))) {
            for (int i = 0; i < NUM_DOCS; i++) {
                Document d = new Document();
                d.add(new KnnFloatVectorField(FLOAT_FIELD, new float[] { i, i + 1, i + 2, i + 3 }, VectorSimilarityFunction.EUCLIDEAN));
                d.add(new KnnByteVectorField(BYTE_FIELD, new byte[] { (byte) i, 1, 2, 3 }, VectorSimilarityFunction.EUCLIDEAN));
                d.add(new BinaryDocValuesField(BINARY_FIELD, new BytesRef(new byte[] { (byte) i })));
                w.addDocument(d);
            }
            w.forceMerge(1);
        }
        reader = DirectoryReader.open(dir);
    }

    @Override
    public void tearDown() throws Exception {
        IOUtilsClose(reader, dir);
        super.tearDown();
    }

    private static void IOUtilsClose(AutoCloseable... closeables) throws Exception {
        for (AutoCloseable c : closeables) {
            if (c != null) {
                c.close();
            }
        }
    }

    /** A {@link ExitableDirectoryReader.QueryCancellation} that throws after a fixed number of checks. */
    private static class CountingCancellation implements ExitableDirectoryReader.QueryCancellation {
        private final boolean enabled;
        private final int throwAfterChecks;
        private final AtomicInteger checks = new AtomicInteger();

        CountingCancellation(boolean enabled, int throwAfterChecks) {
            this.enabled = enabled;
            this.throwAfterChecks = throwAfterChecks;
        }

        @Override
        public boolean isEnabled() {
            return enabled;
        }

        @Override
        public void checkCancelled() {
            if (checks.incrementAndGet() > throwAfterChecks) {
                throw new TestCancelledException();
            }
        }

        int checkCount() {
            return checks.get();
        }
    }

    private static class TestCancelledException extends RuntimeException {}

    private LeafReader wrap(ExitableDirectoryReader.QueryCancellation cancellation) throws IOException {
        ExitableDirectoryReader exitable = new ExitableDirectoryReader(reader, cancellation);
        return exitable.leaves().get(0).reader();
    }

    public void testFloatVectorIterationIsCancelled() throws IOException {
        // never throw on construction (first check), throw once iteration starts
        CountingCancellation cancellation = new CountingCancellation(true, 1);
        FloatVectorValues values = wrap(cancellation).getFloatVectorValues(FLOAT_FIELD);
        assertNotNull(values);
        KnnVectorValues.DocIndexIterator it = values.iterator();
        expectThrows(TestCancelledException.class, () -> {
            for (int doc = it.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = it.nextDoc()) {
                // iterate until the cancellation fires
            }
        });
    }

    public void testByteVectorIterationIsCancelled() throws IOException {
        CountingCancellation cancellation = new CountingCancellation(true, 1);
        ByteVectorValues values = wrap(cancellation).getByteVectorValues(BYTE_FIELD);
        assertNotNull(values);
        KnnVectorValues.DocIndexIterator it = values.iterator();
        expectThrows(TestCancelledException.class, () -> {
            for (int doc = it.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = it.nextDoc()) {
            }
        });
    }

    public void testBinaryDocValuesIterationIsCancelled() throws IOException {
        CountingCancellation cancellation = new CountingCancellation(true, 1);
        BinaryDocValues values = wrap(cancellation).getBinaryDocValues(BINARY_FIELD);
        assertNotNull(values);
        expectThrows(TestCancelledException.class, () -> {
            for (int doc = values.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = values.nextDoc()) {
            }
        });
    }

    public void testFloatVectorCopyStaysCancellable() throws IOException {
        // One check fires on the original's construction and one on the copy's construction; the copy's iteration must
        // still be cancellable, so allow those two and expect the throw from iterating the copy (or from copy() itself).
        CountingCancellation cancellation = new CountingCancellation(true, 2);
        FloatVectorValues values = wrap(cancellation).getFloatVectorValues(FLOAT_FIELD);
        expectThrows(TestCancelledException.class, () -> {
            FloatVectorValues copy = values.copy();
            KnnVectorValues.DocIndexIterator it = copy.iterator();
            for (int doc = it.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = it.nextDoc()) {
            }
        });
    }

    public void testValuesDelegateUnchanged() throws IOException {
        // high threshold so the check never fires: values must be read exactly as the underlying reader returns them.
        CountingCancellation cancellation = new CountingCancellation(true, Integer.MAX_VALUE);
        LeafReader leaf = wrap(cancellation);
        FloatVectorValues floats = leaf.getFloatVectorValues(FLOAT_FIELD);
        assertEquals(DIM, floats.dimension());
        assertEquals(NUM_DOCS, floats.size());
        KnnVectorValues.DocIndexIterator it = floats.iterator();
        int firstDoc = it.nextDoc();
        assertEquals(0, firstDoc);
        assertArrayEquals(new float[] { 0, 1, 2, 3 }, floats.vectorValue(it.index()), 0.0f);
    }

    public void testNoWrappingWhenCancellationDisabled() throws IOException {
        CountingCancellation cancellation = new CountingCancellation(false, 0);
        LeafReader leaf = wrap(cancellation);
        FloatVectorValues floats = leaf.getFloatVectorValues(FLOAT_FIELD);
        // disabled: the reader returns the original, non-exitable values, and iterating never calls checkCancelled.
        assertFalse(floats instanceof ExitableDirectoryReader.ExitableFloatVectorValues);
        KnnVectorValues.DocIndexIterator it = floats.iterator();
        for (int doc = it.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = it.nextDoc()) {
            // full scan, no throw
        }
        assertEquals("checkCancelled must not be called when cancellation is disabled", 0, cancellation.checkCount());
    }

    public void testUnknownFieldReturnsNull() throws IOException {
        LeafReader leaf = wrap(new CountingCancellation(true, Integer.MAX_VALUE));
        assertNull(leaf.getFloatVectorValues("no_such_field"));
        assertNull(leaf.getByteVectorValues("no_such_field"));
        assertNull(leaf.getBinaryDocValues("no_such_field"));
    }
}
