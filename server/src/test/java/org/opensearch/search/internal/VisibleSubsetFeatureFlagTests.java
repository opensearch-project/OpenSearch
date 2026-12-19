/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.internal;

import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.Directory;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.core.common.io.stream.NamedWriteableAwareStreamInput;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.QueryShardContext;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.shard.SearchOperationListener;
import org.opensearch.search.SearchModule;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * With the experimental feature flag at its default, off, the marker is not available and searches compute statistics
 * over the whole shard.
 */
public class VisibleSubsetFeatureFlagTests extends OpenSearchTestCase {

    public void testTheFlagIsOffByDefault() {
        assertFalse(FeatureFlags.isEnabled(FeatureFlags.VISIBLE_SUBSET_STATISTICS_SETTING));
    }

    public void testTheMarkerIsNotRegisteredAndFailsToDeserialize() throws IOException {
        List<NamedWriteableRegistry.Entry> entries = new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables();
        assertTrue(entries.stream().noneMatch(entry -> entry.name.equals(VisibleSubsetQueryBuilder.NAME)));
        NamedWriteableRegistry registry = new NamedWriteableRegistry(entries);
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.writeNamedWriteable(new VisibleSubsetQueryBuilder(QueryBuilders.termQuery("tenant", "a")));
            try (var in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry)) {
                IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> in.readNamedWriteable(QueryBuilder.class));
                assertThat(e.getMessage(), containsString(VisibleSubsetQueryBuilder.NAME));
            }
        }
    }

    @LockFeatureFlag(FeatureFlags.VISIBLE_SUBSET_STATISTICS)
    public void testTheMarkerIsRegisteredWithTheFlag() {
        assertTrue(
            new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()
                .stream()
                .anyMatch(entry -> entry.name.equals(VisibleSubsetQueryBuilder.NAME))
        );
    }

    public void testAShardRejectsTheMarker() {
        QueryShardContext context = mock(QueryShardContext.class);
        when(context.searcher()).thenReturn(mock(ContextIndexSearcher.class));
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> new VisibleSubsetQueryBuilder(QueryBuilders.matchAllQuery()).toQuery(context)
        );
        assertThat(e.getMessage(), containsString(FeatureFlags.VISIBLE_SUBSET_STATISTICS));
    }

    public void testTheSearcherRejectsADeclarationAndReadsWholeShardStatistics() throws IOException {
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
                for (String dept : List.of("visible", "hidden", "hidden")) {
                    Document doc = new Document();
                    doc.add(new StringField("dept", dept, Field.Store.NO));
                    doc.add(new TextField("body", "alpha " + dept, Field.Store.NO));
                    writer.addDocument(doc);
                }
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                SearchContext context = mock(SearchContext.class);
                IndexShard shard = mock(IndexShard.class);
                when(context.indexShard()).thenReturn(shard);
                when(shard.getSearchOperationListener()).thenReturn(new SearchOperationListener() {
                });
                when(context.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
                ContextIndexSearcher searcher = new ContextIndexSearcher(
                    reader,
                    IndexSearcher.getDefaultSimilarity(),
                    IndexSearcher.getDefaultQueryCache(),
                    IndexSearcher.getDefaultQueryCachingPolicy(),
                    true,
                    null,
                    context
                );
                assertFalse(searcher.visibleSubsetEnabled());
                IllegalStateException e = expectThrows(
                    IllegalStateException.class,
                    () -> searcher.visibleSubsetFilter(new TermQuery(new Term("dept", "visible")))
                );
                assertThat(e.getMessage(), containsString(FeatureFlags.VISIBLE_SUBSET_STATISTICS));
                assertFalse(searcher.hasVisibleSubset());

                IndexSearcher whole = new IndexSearcher(reader);
                assertEquals(whole.collectionStatistics("body").docCount(), searcher.collectionStatistics("body").docCount());
                Term alpha = new Term("body", "alpha");
                assertEquals(3, searcher.termStatistics(alpha, reader.docFreq(alpha), reader.totalTermFreq(alpha)).docFreq());
                assertEquals(reader.maxDoc(), searcher.statisticsMaxDoc());
                assertSame(whole.getSimilarity().getClass(), searcher.getSimilarity().getClass());
            }
        }
    }
}
