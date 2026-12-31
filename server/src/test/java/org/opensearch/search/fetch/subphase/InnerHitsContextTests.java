/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.fetch.subphase;

import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.Weight;
import org.opensearch.common.lucene.search.TopDocsAndMaxScore;
import org.opensearch.index.query.ParsedQuery;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.SearchHit;
import org.opensearch.search.internal.ContextIndexSearcher;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.internal.SubSearchContext;
import org.opensearch.search.lookup.SourceLookup;
import org.opensearch.search.sort.SortAndFormats;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.util.Map;

import org.mockito.ArgumentCaptor;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyFloat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class InnerHitsContextTests extends OpenSearchTestCase {

    public void testCopyKeepsFetchSettings() {
        CopyableInnerHitSubContext original = new CopyableInnerHitSubContext("comments", mock(SearchContext.class));
        ParsedQuery parsedQuery = new ParsedQuery(new MatchAllDocsQuery());
        FetchSourceContext fetchSource = new FetchSourceContext(true, new String[] { "message" }, null);
        original.parsedQuery(parsedQuery);
        original.from(2);
        original.size(7);
        original.explain(true);
        original.version(true);
        original.trackScores(true);
        original.fetchSourceContext(fetchSource);

        InnerHitsContext.InnerHitSubContext copy = original.copy();

        assertThat(copy, not(sameInstance(original)));
        assertEquals("comments", copy.getName());
        assertThat(copy.parentSearchContext(), sameInstance(original.parentSearchContext()));
        assertThat(copy.parsedQuery(), sameInstance(parsedQuery));
        assertThat(copy.query(), sameInstance(original.query()));
        assertEquals(2, copy.from());
        assertEquals(7, copy.size());
        assertTrue(copy.explain());
        assertTrue(copy.version());
        assertTrue(copy.trackScores());
        assertThat(copy.fetchSourceContext(), sameInstance(fetchSource));
    }

    public void testCopyHasItsOwnPerHitStateAndResults() {
        CopyableInnerHitSubContext original = new CopyableInnerHitSubContext("comments", mock(SearchContext.class));
        SourceLookup rootLookup = new SourceLookup();
        original.setId("1");
        original.setRootLookup(rootLookup);
        original.docIdsToLoad(new int[] { 3, 4 }, 0, 2);

        InnerHitsContext.InnerHitSubContext copy = original.copy();

        assertThat(copy.getId(), nullValue());
        assertThat(copy.getRootLookup(), nullValue());
        assertThat(copy.docIdsToLoad(), nullValue());
        assertThat(copy.queryResult(), not(sameInstance(original.queryResult())));
        assertThat(copy.fetchResult(), not(sameInstance(original.fetchResult())));

        copy.setId("2");
        assertEquals("1", original.getId());
        assertThat(original.getRootLookup(), sameInstance(rootLookup));
    }

    public void testCopyCopiesChildInnerHits() {
        SearchContext parent = mock(SearchContext.class);
        CopyableInnerHitSubContext child = new CopyableInnerHitSubContext("remarks", parent);
        CopyableInnerHitSubContext original = new CopyableInnerHitSubContext("comments", parent);
        original.setChildInnerHits(Map.of("remarks", child));

        InnerHitsContext.InnerHitSubContext copy = original.copy();

        Map<String, InnerHitsContext.InnerHitSubContext> copiedChildren = copy.innerHits().getInnerHits();
        assertThat(copiedChildren.keySet(), contains("remarks"));
        assertThat(copiedChildren.get("remarks"), not(sameInstance(child)));
        assertThat(original.innerHits().getInnerHits().get("remarks"), sameInstance(child));
    }

    public void testCopiesBuildTheInnerHitQueryWeightOnce() throws IOException {
        ContextIndexSearcher searcher = mock(ContextIndexSearcher.class);
        Query query = new MatchAllDocsQuery();
        Weight weight = mock(Weight.class);
        when(searcher.rewrite(query)).thenReturn(query);
        when(searcher.createWeight(any(Query.class), any(ScoreMode.class), anyFloat())).thenReturn(weight);
        SearchContext parent = mock(SearchContext.class);
        when(parent.searcher()).thenReturn(searcher);
        CopyableInnerHitSubContext original = new CopyableInnerHitSubContext("comments", parent);
        original.parsedQuery(new ParsedQuery(query));

        CopyableInnerHitSubContext copy = original.copy();
        CopyableInnerHitSubContext copyOfCopy = copy.copy();

        assertThat(copy.getInnerHitQueryWeight(), sameInstance(weight));
        assertThat(copyOfCopy.getInnerHitQueryWeight(), sameInstance(weight));
        assertThat(original.getInnerHitQueryWeight(), sameInstance(weight));
        verify(searcher, times(1)).createWeight(any(Query.class), any(ScoreMode.class), anyFloat());
    }

    public void testInnerHitQueryWeightScoresOnlyWhenHitsAreSortedByScore() throws IOException {
        assertEquals(ScoreMode.COMPLETE, innerHitQueryWeightScoreMode(3, null));
        assertEquals(ScoreMode.COMPLETE, innerHitQueryWeightScoreMode(3, new Sort(SortField.FIELD_SCORE)));
        assertEquals(ScoreMode.COMPLETE_NO_SCORES, innerHitQueryWeightScoreMode(3, new Sort(new SortField("date", SortField.Type.LONG))));
        assertEquals(ScoreMode.COMPLETE_NO_SCORES, innerHitQueryWeightScoreMode(0, null));
    }

    private static ScoreMode innerHitQueryWeightScoreMode(int size, Sort sort) throws IOException {
        ContextIndexSearcher searcher = mock(ContextIndexSearcher.class);
        Query query = new MatchAllDocsQuery();
        when(searcher.rewrite(query)).thenReturn(query);
        when(searcher.createWeight(any(Query.class), any(ScoreMode.class), anyFloat())).thenReturn(mock(Weight.class));
        SearchContext parent = mock(SearchContext.class);
        when(parent.searcher()).thenReturn(searcher);
        CopyableInnerHitSubContext innerHit = new CopyableInnerHitSubContext("comments", parent);
        innerHit.parsedQuery(new ParsedQuery(query));
        innerHit.size(size);
        if (sort != null) {
            innerHit.sort(new SortAndFormats(sort, new DocValueFormat[] { DocValueFormat.RAW }));
        }

        innerHit.getInnerHitQueryWeight();

        ArgumentCaptor<ScoreMode> scoreMode = ArgumentCaptor.forClass(ScoreMode.class);
        verify(searcher).createWeight(eq(query), scoreMode.capture(), eq(1f));
        return scoreMode.getValue();
    }

    public void testDefaultCopyReturnsTheSameContext() {
        InnerHitsContext.InnerHitSubContext innerHit = new InnerHitsContext.InnerHitSubContext("comments", mock(SearchContext.class)) {
            @Override
            public TopDocsAndMaxScore topDocs(SearchHit hit) {
                throw new UnsupportedOperationException();
            }
        };

        assertThat(innerHit.copy(), sameInstance(innerHit));
    }

    public void testContextCopyCopiesEveryInnerHit() {
        SearchContext parent = mock(SearchContext.class);
        CopyableInnerHitSubContext comments = new CopyableInnerHitSubContext("comments", parent);
        CopyableInnerHitSubContext remarks = new CopyableInnerHitSubContext("remarks", parent);
        InnerHitsContext context = new InnerHitsContext();
        context.addInnerHitDefinition(comments);
        context.addInnerHitDefinition(remarks);

        InnerHitsContext copy = context.copy();

        assertEquals(context.getInnerHits().keySet(), copy.getInnerHits().keySet());
        assertThat(copy.getInnerHits().get("comments"), not(sameInstance(comments)));
        assertThat(copy.getInnerHits().get("remarks"), not(sameInstance(remarks)));
        assertThat(context.getInnerHits().get("comments"), sameInstance(comments));
    }

    public void testSubSearchContextCopiesParentInnerHits() {
        CopyableInnerHitSubContext comments = new CopyableInnerHitSubContext("comments", mock(SearchContext.class));
        InnerHitsContext parentInnerHits = new InnerHitsContext();
        parentInnerHits.addInnerHitDefinition(comments);
        SearchContext parent = mock(SearchContext.class);
        when(parent.innerHits()).thenReturn(parentInnerHits);
        SubSearchContext subSearchContext = new SubSearchContext(parent);
        assertThat(subSearchContext.innerHits(), sameInstance(parentInnerHits));

        subSearchContext.copyParentInnerHits();

        assertThat(subSearchContext.innerHits(), not(sameInstance(parentInnerHits)));
        assertThat(subSearchContext.innerHits().getInnerHits().keySet(), contains("comments"));
        assertThat(subSearchContext.innerHits().getInnerHits().get("comments"), not(sameInstance(comments)));
    }

    public void testSubSearchContextWithoutParentInnerHits() {
        SubSearchContext subSearchContext = new SubSearchContext(mock(SearchContext.class));

        subSearchContext.copyParentInnerHits();

        assertThat(subSearchContext.innerHits(), nullValue());
    }

    private static final class CopyableInnerHitSubContext extends InnerHitsContext.InnerHitSubContext {
        CopyableInnerHitSubContext(String name, SearchContext context) {
            super(name, context);
        }

        private CopyableInnerHitSubContext(CopyableInnerHitSubContext original) {
            super(original);
        }

        @Override
        public CopyableInnerHitSubContext copy() {
            return new CopyableInnerHitSubContext(this);
        }

        @Override
        public TopDocsAndMaxScore topDocs(SearchHit hit) {
            throw new UnsupportedOperationException();
        }
    }
}
