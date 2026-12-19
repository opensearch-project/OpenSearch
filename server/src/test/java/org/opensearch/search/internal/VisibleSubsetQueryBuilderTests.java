/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.internal;

import org.apache.lucene.search.MatchAllDocsQuery;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.core.common.io.stream.NamedWriteableAwareStreamInput;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.QueryShardContext;
import org.opensearch.search.SearchModule;
import org.opensearch.test.OpenSearchTestCase;
import org.junit.After;
import org.junit.Before;

import java.util.List;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.same;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class VisibleSubsetQueryBuilderTests extends OpenSearchTestCase {

    private FeatureFlags.TestUtils.FlagWriteLock visibleSubsetFlag;

    @Before
    public void enableVisibleSubsetStatistics() {
        visibleSubsetFlag = new FeatureFlags.TestUtils.FlagWriteLock(FeatureFlags.VISIBLE_SUBSET_STATISTICS);
    }

    @After
    public void restoreVisibleSubsetStatistics() {
        visibleSubsetFlag.close();
    }

    public void testDeclaresTheExactFilterUsedForMatching() throws Exception {
        QueryShardContext context = mock(QueryShardContext.class);
        ContextIndexSearcher searcher = mock(ContextIndexSearcher.class);
        when(context.searcher()).thenReturn(searcher);
        QueryBuilder filter = mock(QueryBuilder.class);
        MatchAllDocsQuery restriction = new MatchAllDocsQuery();
        when(filter.toQuery(context)).thenReturn(restriction);

        assertSame(restriction, new VisibleSubsetQueryBuilder(filter).toQuery(context));
        verify(filter).toQuery(context);
        verify(searcher).visibleSubsetFilter(same(restriction));
    }

    public void testMarkerSurvivesTransport() throws Exception {
        NamedWriteableRegistry registry = new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables());
        VisibleSubsetQueryBuilder marker = new VisibleSubsetQueryBuilder(QueryBuilders.termQuery("tenant", "a"));
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.writeNamedWriteable(marker);
            try (var in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry)) {
                assertEquals(marker, in.readNamedWriteable(QueryBuilder.class));
            }
        }
    }

    public void testRequiresScopedSearcher() {
        VisibleSubsetQueryBuilder marker = new VisibleSubsetQueryBuilder(QueryBuilders.matchAllQuery());
        expectThrows(IllegalStateException.class, () -> marker.toQuery(mock(QueryShardContext.class)));
    }
}
