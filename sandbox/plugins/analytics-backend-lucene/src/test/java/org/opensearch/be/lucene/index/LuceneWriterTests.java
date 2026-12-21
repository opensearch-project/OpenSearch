/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.be.lucene.index;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.NIOFSDirectory;
import org.opensearch.be.lucene.LuceneDataFormat;
import org.opensearch.be.lucene.stats.LuceneShardStatsTracker;
import org.opensearch.index.engine.dataformat.DataFormat;
import org.opensearch.index.engine.dataformat.FileInfos;
import org.opensearch.index.engine.dataformat.FlushInput;
import org.opensearch.index.engine.dataformat.WriteResult;
import org.opensearch.index.engine.dataformat.Writer;
import org.opensearch.index.engine.exec.WriterFileSet;
import org.opensearch.index.mapper.MappedFieldType;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import static org.hamcrest.Matchers.equalTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests for {@link LuceneWriter} — the per-generation Lucene writer that creates
 * segments in isolated temp directories with force-merge to 1 segment on flush.
 */
public class LuceneWriterTests extends LucenePluginBaseTests {

    private LuceneDataFormat dataFormat;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        dataFormat = new LuceneDataFormat();
    }

    public void testAddDocAndFlushProducesSingleSegment() throws IOException {
        Path baseDir = createTempDir();
        try (
            LuceneWriter writer = new LuceneWriter(
                1L,
                0L,
                dataFormat,
                baseDir,
                null,
                Codec.getDefault(),
                null,
                ConcurrentHashMap.newKeySet(),
                new LuceneShardStatsTracker()
            )
        ) {
            int numDocs = randomIntBetween(5, 20);
            MappedFieldType textField = mockTextField("content");
            for (int i = 0; i < numDocs; i++) {
                LuceneDocumentInput input = new LuceneDocumentInput();
                input.addField(textField, "value " + i);
                input.setRowId(LuceneDocumentInput.ROW_ID_FIELD, i);
                WriteResult result = writer.addDoc(input);
                assertTrue(result instanceof WriteResult.Success);
            }

            FileInfos fileInfos = writer.flush(FlushInput.EMPTY);
            assertTrue(fileInfos.getWriterFileSet(dataFormat).isPresent());

            WriterFileSet wfs = fileInfos.getWriterFileSet(dataFormat).get();
            assertThat(wfs.numRows(), equalTo((long) numDocs));
            assertThat(wfs.writerGeneration(), equalTo(1L));
            assertFalse(wfs.files().isEmpty());

            // Verify the segment is readable and has exactly numDocs documents
            try (NIOFSDirectory dir = new NIOFSDirectory(Path.of(wfs.directory())); IndexReader reader = DirectoryReader.open(dir)) {
                assertThat(reader.numDocs(), equalTo(numDocs));
                assertThat(reader.leaves().size(), equalTo(1));
            }
        }
    }

    public void testRowIdMatchesLuceneDocId() throws IOException {
        Path baseDir = createTempDir();
        int numDocs = randomIntBetween(10, 50);
        MappedFieldType textField = mockTextField("content");
        try (
            LuceneWriter writer = new LuceneWriter(
                1L,
                0L,
                dataFormat,
                baseDir,
                null,
                Codec.getDefault(),
                null,
                ConcurrentHashMap.newKeySet(),
                new LuceneShardStatsTracker()
            )
        ) {
            for (int i = 0; i < numDocs; i++) {
                LuceneDocumentInput input = new LuceneDocumentInput();
                input.addField(textField, "doc " + i);
                input.setRowId(LuceneDocumentInput.ROW_ID_FIELD, i);
                writer.addDoc(input);
            }

            FileInfos fileInfos = writer.flush(FlushInput.EMPTY);
            WriterFileSet wfs = fileInfos.getWriterFileSet(dataFormat).get();

            try (NIOFSDirectory dir = new NIOFSDirectory(Path.of(wfs.directory())); IndexReader reader = DirectoryReader.open(dir)) {
                for (LeafReaderContext ctx : reader.leaves()) {
                    LeafReader leafReader = ctx.reader();
                    SortedNumericDocValues rowIdValues = leafReader.getSortedNumericDocValues(LuceneDocumentInput.ROW_ID_FIELD);
                    assertNotNull("row_id doc values should exist", rowIdValues);
                    for (int docId = 0; docId < leafReader.maxDoc(); docId++) {
                        assertTrue(rowIdValues.advanceExact(docId));
                        assertThat("row ID should equal Lucene doc ID", rowIdValues.nextValue(), equalTo((long) docId));
                    }
                }
            }
        }
    }

    public void testFlushWithNoDocsReturnsEmpty() throws IOException {
        Path baseDir = createTempDir();
        try (
            LuceneWriter writer = new LuceneWriter(
                1L,
                0L,
                dataFormat,
                baseDir,
                null,
                Codec.getDefault(),
                null,
                ConcurrentHashMap.newKeySet(),
                new LuceneShardStatsTracker()
            )
        ) {
            FileInfos fileInfos = writer.flush(FlushInput.EMPTY);
            assertTrue(fileInfos.writerFilesMap().isEmpty());
        }
    }

    public void testWriterGenerationIsPreserved() throws IOException {
        Path baseDir = createTempDir();
        long gen = randomLongBetween(1, 100);
        MappedFieldType textField = mockTextField("content");
        try (
            LuceneWriter writer = new LuceneWriter(
                gen,
                0L,
                dataFormat,
                baseDir,
                null,
                Codec.getDefault(),
                null,
                ConcurrentHashMap.newKeySet(),
                new LuceneShardStatsTracker()
            )
        ) {
            assertThat(writer.generation(), equalTo(gen));

            LuceneDocumentInput input = new LuceneDocumentInput();
            input.addField(textField, "test value");
            input.setRowId(LuceneDocumentInput.ROW_ID_FIELD, 0);
            writer.addDoc(input);

            FileInfos fileInfos = writer.flush(FlushInput.EMPTY);
            WriterFileSet wfs = fileInfos.getWriterFileSet(dataFormat).get();
            assertThat(wfs.writerGeneration(), equalTo(gen));
        }
    }

    public void testKeywordFieldsAreIndexed() throws IOException {
        Path baseDir = createTempDir();
        MappedFieldType keywordField = mockKeywordField("status");
        try (
            LuceneWriter writer = new LuceneWriter(
                1L,
                0L,
                dataFormat,
                baseDir,
                null,
                Codec.getDefault(),
                null,
                ConcurrentHashMap.newKeySet(),
                new LuceneShardStatsTracker()
            )
        ) {
            LuceneDocumentInput input = new LuceneDocumentInput();
            input.addField(keywordField, "active");
            input.setRowId(LuceneDocumentInput.ROW_ID_FIELD, 0);
            writer.addDoc(input);

            FileInfos fileInfos = writer.flush(FlushInput.EMPTY);
            WriterFileSet wfs = fileInfos.getWriterFileSet(dataFormat).get();

            try (NIOFSDirectory dir = new NIOFSDirectory(Path.of(wfs.directory())); IndexReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = new IndexSearcher(reader);
                assertThat(searcher.count(MatchAllDocsQuery.INSTANCE), equalTo(1));
            }
        }
    }

    public void testUnsupportedFieldTypeIsSilentlySkipped() throws IOException {
        Path baseDir = createTempDir();
        MappedFieldType numericField = mock(MappedFieldType.class);
        when(numericField.typeName()).thenReturn("integer");
        when(numericField.name()).thenReturn("count");
        // Empty capability map → no format owns this field; should be silently skipped
        when(numericField.getCapabilityMap()).thenReturn(java.util.Map.of());

        try (
            LuceneWriter writer = new LuceneWriter(
                1L,
                0L,
                dataFormat,
                baseDir,
                null,
                Codec.getDefault(),
                null,
                ConcurrentHashMap.newKeySet(),
                new LuceneShardStatsTracker()
            )
        ) {
            LuceneDocumentInput input = new LuceneDocumentInput();
            // Should not throw — unsupported types are silently skipped (handled by other formats)
            input.addField(numericField, 42);
            // The document should have no fields for the unsupported type
            assertEquals(0, input.getFinalInput().getFields().size());
        }
    }

    public void testFieldOwnedByAnotherFormatIsSilentlySkipped() throws IOException {
        Path baseDir = createTempDir();
        DataFormat otherFormat = mock(DataFormat.class);
        when(otherFormat.name()).thenReturn("parquet");

        MappedFieldType fieldOwnedByOther = mock(MappedFieldType.class);
        when(fieldOwnedByOther.typeName()).thenReturn("integer");
        when(fieldOwnedByOther.name()).thenReturn("count");
        when(fieldOwnedByOther.getCapabilityMap()).thenReturn(
            java.util.Map.of(
                otherFormat,
                java.util.Set.of(org.opensearch.index.engine.dataformat.FieldTypeCapabilities.Capability.COLUMNAR_STORAGE)
            )
        );

        try (
            LuceneWriter writer = new LuceneWriter(
                1L,
                0L,
                dataFormat,
                baseDir,
                null,
                Codec.getDefault(),
                null,
                ConcurrentHashMap.newKeySet(),
                new LuceneShardStatsTracker()
            )
        ) {
            LuceneDocumentInput input = new LuceneDocumentInput();
            input.addField(fieldOwnedByOther, 42);
            assertEquals(0, input.getFinalInput().getFields().size());
        }
    }

    public void testMixedTextAndKeywordFields() throws IOException {
        Path baseDir = createTempDir();
        MappedFieldType textField = mockTextField("title");
        MappedFieldType keywordField = mockKeywordField("category");

        try (
            LuceneWriter writer = new LuceneWriter(
                1L,
                0L,
                dataFormat,
                baseDir,
                null,
                Codec.getDefault(),
                null,
                ConcurrentHashMap.newKeySet(),
                new LuceneShardStatsTracker()
            )
        ) {
            int numDocs = randomIntBetween(5, 15);
            for (int i = 0; i < numDocs; i++) {
                LuceneDocumentInput input = new LuceneDocumentInput();
                input.addField(textField, "document title " + i);
                input.addField(keywordField, "cat_" + (i % 3));
                input.setRowId(LuceneDocumentInput.ROW_ID_FIELD, i);
                writer.addDoc(input);
            }

            FileInfos fileInfos = writer.flush(FlushInput.EMPTY);
            WriterFileSet wfs = fileInfos.getWriterFileSet(dataFormat).get();
            assertThat(wfs.numRows(), equalTo((long) numDocs));

            try (NIOFSDirectory dir = new NIOFSDirectory(Path.of(wfs.directory())); IndexReader reader = DirectoryReader.open(dir)) {
                assertThat(reader.numDocs(), equalTo(numDocs));
                assertThat(reader.leaves().size(), equalTo(1));
            }
        }
    }

    public void testWriteAndFlushEndToEndWithTextAndKeyword() throws IOException {
        Path baseDir = createTempDir();
        MappedFieldType textField = mockTextField("body");
        MappedFieldType keywordField = mockKeywordField("status");
        int numDocs = randomIntBetween(5, 20);

        try (
            LuceneWriter writer = new LuceneWriter(
                1L,
                0L,
                dataFormat,
                baseDir,
                null,
                Codec.getDefault(),
                null,
                ConcurrentHashMap.newKeySet(),
                new LuceneShardStatsTracker()
            )
        ) {
            for (int i = 0; i < numDocs; i++) {
                LuceneDocumentInput input = new LuceneDocumentInput();
                input.addField(textField, "hello world " + i);
                input.addField(keywordField, "active");
                input.setRowId(LuceneDocumentInput.ROW_ID_FIELD, i);
                writer.addDoc(input);
            }

            FileInfos fileInfos = writer.flush(FlushInput.EMPTY);
            WriterFileSet wfs = fileInfos.getWriterFileSet(dataFormat).get();

            try (NIOFSDirectory dir = new NIOFSDirectory(Path.of(wfs.directory())); IndexReader reader = DirectoryReader.open(dir)) {
                // Verify exactly 1 segment
                assertThat(reader.leaves().size(), equalTo(1));
                // Verify correct doc count
                assertThat(reader.numDocs(), equalTo(numDocs));

                // Verify row IDs match doc IDs
                LeafReader leafReader = reader.leaves().get(0).reader();
                SortedNumericDocValues rowIdValues = leafReader.getSortedNumericDocValues(LuceneDocumentInput.ROW_ID_FIELD);
                assertNotNull(rowIdValues);
                for (int docId = 0; docId < numDocs; docId++) {
                    assertTrue(rowIdValues.advanceExact(docId));
                    assertThat(rowIdValues.nextValue(), equalTo((long) docId));
                }

                // Verify text field is searchable via TermQuery
                IndexSearcher searcher = new IndexSearcher(reader);
                assertTrue(searcher.count(new TermQuery(new Term("body", "hello"))) > 0);

                // Verify keyword field is searchable
                assertTrue(searcher.count(new TermQuery(new Term("status", "active"))) > 0);
            }
        }
    }

    public void testMultipleWriterGenerationsProduceIsolatedSegments() throws IOException {
        Path baseDir = createTempDir();
        MappedFieldType textField = mockTextField("content");

        long gen1 = 1L;
        long gen2 = 2L;
        int numDocs1 = randomIntBetween(3, 10);
        int numDocs2 = randomIntBetween(3, 10);

        FileInfos fileInfos1;
        FileInfos fileInfos2;

        // Create both writers without closing them until after verification,
        // because close() deletes the temp directory.
        LuceneWriter writer1 = new LuceneWriter(
            gen1,
            0L,
            dataFormat,
            baseDir,
            null,
            Codec.getDefault(),
            null,
            ConcurrentHashMap.newKeySet(),
            new LuceneShardStatsTracker()
        );
        LuceneWriter writer2 = new LuceneWriter(
            gen2,
            0L,
            dataFormat,
            baseDir,
            null,
            Codec.getDefault(),
            null,
            ConcurrentHashMap.newKeySet(),
            new LuceneShardStatsTracker()
        );
        try {
            for (int i = 0; i < numDocs1; i++) {
                LuceneDocumentInput input = new LuceneDocumentInput();
                input.addField(textField, "gen1 doc " + i);
                input.setRowId(LuceneDocumentInput.ROW_ID_FIELD, i);
                writer1.addDoc(input);
            }
            fileInfos1 = writer1.flush(FlushInput.EMPTY);

            for (int i = 0; i < numDocs2; i++) {
                LuceneDocumentInput input = new LuceneDocumentInput();
                input.addField(textField, "gen2 doc " + i);
                input.setRowId(LuceneDocumentInput.ROW_ID_FIELD, i);
                writer2.addDoc(input);
            }
            fileInfos2 = writer2.flush(FlushInput.EMPTY);

            // Verify each produces its own independent segment
            WriterFileSet wfs1 = fileInfos1.getWriterFileSet(dataFormat).get();
            WriterFileSet wfs2 = fileInfos2.getWriterFileSet(dataFormat).get();

            // Different directories
            assertNotEquals("Writers should have different directories", wfs1.directory(), wfs2.directory());

            // Correct generations
            assertThat(wfs1.writerGeneration(), equalTo(gen1));
            assertThat(wfs2.writerGeneration(), equalTo(gen2));

            // Correct doc counts
            assertThat(wfs1.numRows(), equalTo((long) numDocs1));
            assertThat(wfs2.numRows(), equalTo((long) numDocs2));

            // Each is independently readable with correct content
            try (NIOFSDirectory dir1 = new NIOFSDirectory(Path.of(wfs1.directory())); IndexReader reader1 = DirectoryReader.open(dir1)) {
                assertThat(reader1.numDocs(), equalTo(numDocs1));
                assertThat(reader1.leaves().size(), equalTo(1));
            }

            try (NIOFSDirectory dir2 = new NIOFSDirectory(Path.of(wfs2.directory())); IndexReader reader2 = DirectoryReader.open(dir2)) {
                assertThat(reader2.numDocs(), equalTo(numDocs2));
                assertThat(reader2.leaves().size(), equalTo(1));
            }
        } finally {
            writer1.close();
            writer2.close();
        }
    }

    public void testGetWriterForFormatReturnsItselfForLucene() throws IOException {
        Path baseDir = createTempDir();
        try (
            LuceneWriter writer = new LuceneWriter(
                1L,
                0L,
                dataFormat,
                baseDir,
                null,
                Codec.getDefault(),
                null,
                ConcurrentHashMap.newKeySet(),
                new LuceneShardStatsTracker()
            )
        ) {
            Optional<Writer<?>> result = writer.getWriterForFormat("lucene");

            assertTrue("Should return present for 'lucene'", result.isPresent());
            assertSame("Should return itself", writer, result.get());
        }
    }

    public void testGetWriterForFormatReturnsEmptyForOtherFormats() throws IOException {
        Path baseDir = createTempDir();
        try (
            LuceneWriter writer = new LuceneWriter(
                1L,
                0L,
                dataFormat,
                baseDir,
                null,
                Codec.getDefault(),
                null,
                ConcurrentHashMap.newKeySet(),
                new LuceneShardStatsTracker()
            )
        ) {
            Optional<Writer<?>> parquetResult = writer.getWriterForFormat("parquet");
            Optional<Writer<?>> nullResult = writer.getWriterForFormat(null);

            assertFalse("Should return empty for non-lucene format", parquetResult.isPresent());
            assertFalse("Should return empty for null format", nullResult.isPresent());
        }
    }

    public void testWriterDefaultGetWriterForFormatReturnsEmpty() {
        Writer<?> writer = mock(Writer.class, org.mockito.Mockito.CALLS_REAL_METHODS);
        Optional<Writer<?>> result = writer.getWriterForFormat("any");
        assertFalse(result.isPresent());
    }

    /**
     * Rollback path with the indexSort branch (LogByteSizeMergePolicy + IndexSort). Here
     * forceMerge actually rewrites the segment, so the tombstone is physically expunged
     * and maxDoc equals the live row count.
     */
    public void testRollbackInIndexSortBranchExpungesTombstone() throws IOException {
        Path baseDir = createTempDir();
        Sort indexSort = new Sort(new SortedNumericSortField(LuceneDocumentInput.ROW_ID_FIELD, SortField.Type.LONG));
        try (
            LuceneWriter writer = new LuceneWriter(
                1L,
                0L,
                dataFormat,
                baseDir,
                null,
                Codec.getDefault(),
                indexSort,
                ConcurrentHashMap.newKeySet(),
                new LuceneShardStatsTracker()
            )
        ) {
            MappedFieldType textField = mockTextField("content");
            for (int i = 0; i < 5; i++) {
                LuceneDocumentInput input = new LuceneDocumentInput();
                input.addField(textField, "value " + i);
                input.setRowId(LuceneDocumentInput.ROW_ID_FIELD, i);
                writer.addDoc(input);
            }
            LuceneDocumentInput rollback = new LuceneDocumentInput();
            rollback.addField(textField, "to-rollback");
            rollback.setRowId(LuceneDocumentInput.ROW_ID_FIELD, 5);
            writer.addDoc(rollback);
            writer.rollbackTo(5);

            FileInfos fileInfos = writer.flush(FlushInput.EMPTY);
            WriterFileSet wfs = fileInfos.getWriterFileSet(dataFormat).get();
            assertThat("WriterFileSet must report live row count only", wfs.numRows(), equalTo(5L));

            try (NIOFSDirectory dir = new NIOFSDirectory(Path.of(wfs.directory())); IndexReader reader = DirectoryReader.open(dir)) {
                assertThat(
                    "forceMerge under real merge policy must expunge tombstone",
                    reader.leaves().get(0).reader().maxDoc(),
                    equalTo(5)
                );
                assertThat(reader.numDocs(), equalTo(5));
            }
        }
    }

    /**
     * After rollbackLastDoc the writer must transition to RETIRED_FLUSHABLE — further addDoc
     * calls are rejected. Holds for both no-sort and indexSort branches.
     */
    public void testRollbackRetiresWriterInBothBranches() throws IOException {
        Path baseDir = createTempDir();
        Sort indexSort = new Sort(new SortedNumericSortField(LuceneDocumentInput.ROW_ID_FIELD, SortField.Type.LONG));
        for (Sort sort : new Sort[] { null, indexSort }) {
            try (
                LuceneWriter writer = new LuceneWriter(
                    1L,
                    0L,
                    dataFormat,
                    createTempDir(),
                    null,
                    Codec.getDefault(),
                    sort,
                    ConcurrentHashMap.newKeySet(),
                    new LuceneShardStatsTracker()
                )
            ) {
                MappedFieldType textField = mockTextField("content");
                LuceneDocumentInput input = new LuceneDocumentInput();
                input.addField(textField, "v");
                input.setRowId(LuceneDocumentInput.ROW_ID_FIELD, 0);
                writer.addDoc(input);
                writer.rollbackTo(0);

                assertThat("rollback must retire the writer (sort=" + sort + ")", writer.state().toString(), equalTo("RETIRED_FLUSHABLE"));

                LuceneDocumentInput nextDoc = new LuceneDocumentInput();
                nextDoc.addField(textField, "should-fail");
                nextDoc.setRowId(LuceneDocumentInput.ROW_ID_FIELD, 0);
                expectThrows(IllegalStateException.class, () -> writer.addDoc(nextDoc));
            }
        }
    }

    public void testGetHeapBytesUsedPositiveAfterIndexing() throws IOException {
        Path baseDir = createTempDir();
        MappedFieldType textField = mockTextField("content");
        try (
            LuceneWriter writer = new LuceneWriter(
                1L,
                0L,
                dataFormat,
                baseDir,
                null,
                Codec.getDefault(),
                null,
                ConcurrentHashMap.newKeySet(),
                new LuceneShardStatsTracker()
            )
        ) {
            LuceneDocumentInput input = new LuceneDocumentInput();
            input.addField(textField, "hello world");
            input.setRowId(LuceneDocumentInput.ROW_ID_FIELD, 0);
            // add document so that it consumes heap memory
            writer.addDoc(input);
            assertTrue("getHeapBytesUsed should be > 0 after indexing", writer.getHeapBytesUsed() > 0);
            writer.flush(FlushInput.EMPTY);
            assertEquals("getHeapBytesUsed should be 0 after flush", 0L, writer.getHeapBytesUsed());
        }
        // try-with-resources calls close(); getHeapBytesUsed verified as 0 after flush (which closes IndexWriter)
    }

    public void testGetHeapBytesUsedZeroAfterCloseWithoutFlush() throws IOException {
        Path baseDir = createTempDir();
        MappedFieldType textField = mockTextField("content");
        LuceneWriter writer = new LuceneWriter(
            1L,
            0L,
            dataFormat,
            baseDir,
            null,
            Codec.getDefault(),
            null,
            ConcurrentHashMap.newKeySet(),
            new LuceneShardStatsTracker()
        );
        LuceneDocumentInput input = new LuceneDocumentInput();
        input.addField(textField, "hello world");
        input.setRowId(LuceneDocumentInput.ROW_ID_FIELD, 0);
        writer.addDoc(input);
        assertTrue("getHeapBytesUsed should be > 0 before close", writer.getHeapBytesUsed() > 0);
        writer.close();
        assertEquals("getHeapBytesUsed should be 0 after close", 0L, writer.getHeapBytesUsed());
    }

    /**
     * A delete can resolve a previous copy to a generation whose writer has already flushed but is
     * still registered with the delete engine. The row id can no longer be applied by that writer,
     * so it must not stay buffered and must not be counted toward heap usage.
     */
    public void testPositionalDeleteRecordedAfterFlushIsDiscarded() throws IOException {
        Path baseDir = createTempDir();
        MappedFieldType textField = mockTextField("content");
        try (
            LuceneWriter writer = new LuceneWriter(
                1L,
                0L,
                dataFormat,
                baseDir,
                null,
                Codec.getDefault(),
                null,
                ConcurrentHashMap.newKeySet(),
                new LuceneShardStatsTracker()
            )
        ) {
            for (int i = 0; i < 3; i++) {
                LuceneDocumentInput input = new LuceneDocumentInput();
                input.addField(textField, "doc " + i);
                input.setRowId(LuceneDocumentInput.ROW_ID_FIELD, i);
                writer.addDoc(input);
            }
            FileInfos fileInfos = writer.flush(FlushInput.EMPTY);
            assertFalse("flush must produce files", fileInfos.writerFilesMap().isEmpty());
            assertEquals("no heap after flush", 0L, writer.getHeapBytesUsed());

            // Late delete: arrives after applyPositionalDeletes has drained the queue.
            writer.recordPositionalDelete(1L);
            writer.recordPositionalDelete(2L);

            assertEquals("late positional deletes must not be held on a flushed writer", 0L, writer.getHeapBytesUsed());
        }
    }

    /** A writer closed without flushing (rollback path) must also release late row ids. */
    public void testPositionalDeleteRecordedAfterCloseIsDiscarded() throws IOException {
        Path baseDir = createTempDir();
        MappedFieldType textField = mockTextField("content");
        LuceneWriter writer = new LuceneWriter(
            1L,
            0L,
            dataFormat,
            baseDir,
            null,
            Codec.getDefault(),
            null,
            ConcurrentHashMap.newKeySet(),
            new LuceneShardStatsTracker()
        );
        LuceneDocumentInput input = new LuceneDocumentInput();
        input.addField(textField, "hello world");
        input.setRowId(LuceneDocumentInput.ROW_ID_FIELD, 0);
        writer.addDoc(input);
        // A pending row id that the writer never gets to apply.
        writer.recordPositionalDelete(0L);
        assertTrue("pending positional delete must be counted before close", writer.getHeapBytesUsed() > 0);

        writer.close();
        assertEquals("close must release buffered positional deletes", 0L, writer.getHeapBytesUsed());

        writer.recordPositionalDelete(0L);
        assertEquals("late positional delete after close must not be held", 0L, writer.getHeapBytesUsed());
    }

    /** Sealing must not affect row ids recorded before flush: they are still applied. */
    public void testPositionalDeleteRecordedBeforeFlushIsApplied() throws IOException {
        Path baseDir = createTempDir();
        MappedFieldType textField = mockTextField("content");
        FileInfos fileInfos;
        try (
            LuceneWriter writer = new LuceneWriter(
                1L,
                0L,
                dataFormat,
                baseDir,
                null,
                Codec.getDefault(),
                null,
                ConcurrentHashMap.newKeySet(),
                new LuceneShardStatsTracker()
            )
        ) {
            for (int i = 0; i < 3; i++) {
                LuceneDocumentInput input = new LuceneDocumentInput();
                input.addField(textField, "doc " + i);
                input.setRowId(LuceneDocumentInput.ROW_ID_FIELD, i);
                writer.addDoc(input);
            }
            writer.recordPositionalDelete(1L);
            fileInfos = writer.flush(FlushInput.EMPTY);
            assertEquals("applied positional delete must not be counted after flush", 0L, writer.getHeapBytesUsed());
        }

        WriterFileSet fileSet = fileInfos.writerFilesMap().get(dataFormat);
        try (NIOFSDirectory dir = new NIOFSDirectory(Path.of(fileSet.directory())); IndexReader reader = DirectoryReader.open(dir)) {
            assertEquals(3, reader.maxDoc());
            assertEquals("row 1 must be marked deleted", 2, reader.numDocs());
            assertNotNull(reader.leaves().get(0).reader().getLiveDocs());
            assertFalse("doc 1 must be dead", reader.leaves().get(0).reader().getLiveDocs().get(1));
        }
    }
}
