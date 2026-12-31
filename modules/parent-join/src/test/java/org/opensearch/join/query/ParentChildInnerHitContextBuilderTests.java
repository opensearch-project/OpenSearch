/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.join.query;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.opensearch.Version;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.index.mapper.ContentPath;
import org.opensearch.index.mapper.Mapper;
import org.opensearch.index.query.ParsedQuery;
import org.opensearch.join.mapper.ParentJoinFieldMapper;
import org.opensearch.join.query.ParentChildInnerHitContextBuilder.JoinFieldInnerHitSubContext;
import org.opensearch.search.SearchHit;
import org.opensearch.search.internal.ContextIndexSearcher;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.mockito.ArgumentCaptor;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyFloat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ParentChildInnerHitContextBuilderTests extends OpenSearchTestCase {

    public void testJoinFieldInnerHitCopyFetchesTheSameChildrenAsTheOriginal() throws IOException {
        try (Directory directory = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(directory, newIndexWriterConfig())) {
                Document question = new Document();
                question.add(new SortedDocValuesField("join_field", new BytesRef("question")));
                writer.addDocument(question);
            }
            try (DirectoryReader reader = DirectoryReader.open(directory)) {
                ContextIndexSearcher searcher = mock(ContextIndexSearcher.class);
                when(searcher.getIndexReader()).thenReturn(reader);
                when(searcher.rewrite(any(Query.class))).thenAnswer(invocation -> invocation.getArgument(0));
                when(searcher.createWeight(any(Query.class), any(), anyFloat())).thenReturn(mock(Weight.class));
                SearchContext searchContext = mock(SearchContext.class);
                when(searchContext.searcher()).thenReturn(searcher);
                JoinFieldInnerHitSubContext original = new JoinFieldInnerHitSubContext(
                    "answers",
                    searchContext,
                    "answer",
                    true,
                    questionsAndAnswers()
                );
                Query innerHitQuery = new MatchAllDocsQuery();
                original.parsedQuery(new ParsedQuery(innerHitQuery));
                SearchHit hit = new SearchHit(0, "q1", Map.of(), Map.of());

                JoinFieldInnerHitSubContext copy = original.copy();
                original.topDocs(hit);
                copy.topDocs(hit);

                assertThat(copy, not(sameInstance(original)));
                assertEquals("answers", copy.getName());
                ArgumentCaptor<Query> weightQueries = ArgumentCaptor.forClass(Query.class);
                verify(searcher, times(3)).createWeight(weightQueries.capture(), any(), anyFloat());
                List<Query> childrenQueries = weightQueries.getAllValues().stream().filter(query -> query != innerHitQuery).toList();
                assertEquals(2, childrenQueries.size());
                assertEquals(childrenQueries.get(0), childrenQueries.get(1));
                assertThat(childrenQueries.get(0).toString(), containsString("join_field:answer"));
                assertThat(childrenQueries.get(0).toString(), containsString("join_field#question:q1"));
            }
        }
    }

    private static ParentJoinFieldMapper questionsAndAnswers() {
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT).build();
        return new ParentJoinFieldMapper.Builder("join_field").addParent("question", Set.of("answer"))
            .build(new Mapper.BuilderContext(settings, new ContentPath(0)));
    }
}
