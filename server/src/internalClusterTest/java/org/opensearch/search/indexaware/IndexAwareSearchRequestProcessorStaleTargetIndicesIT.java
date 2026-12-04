/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.indexaware;

import org.opensearch.action.search.SearchResponse;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.env.Environment;
import org.opensearch.env.NodeEnvironment;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.MatchQueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.plugins.Plugin;
import org.opensearch.plugins.SearchPlugin;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.script.ScriptService;
import org.opensearch.search.SearchHit;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.client.Client;
import org.opensearch.watcher.ResourceWatcherService;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static java.util.Collections.singletonList;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertHitCount;

/**
 * What happens to a rewrite scoped by {@code _index} when the target indices it was scoped to are no
 * longer the ones the search executes against.
 * <p>
 * The indices and mappings a processor is given come from the cluster state read when the processors are
 * dispatched. The search resolves its indices again, from a later cluster state, after the processors have
 * run and the coordinator rewrite has finished; the shards then execute against their own, independently
 * applied, cluster state. A rewrite is therefore always a decision taken on a snapshot, and the snapshot
 * can move underneath it &mdash; see {@link IndexAwareContext}'s javadoc.
 * <p>
 * This is only visible for an index the processor was never told about, since a clause limited to an index
 * it <em>was</em> told about is simply not reached. The test makes that happen without depending on
 * timing: the processor repoints the alias it is searching, from inside {@code process}, before completing
 * its listener. The search then resolves the alias to an index the processor never saw.
 * <p>
 * The two tests differ only in whether the processor's rewrite ends with an alternative for "any other
 * index". With it, such an index answers the caller's own query; without it, it satisfies no alternative
 * and answers with nothing at all, which is the failure a processor author has to know about: a wrong
 * answer, not an error.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.SUITE, numDataNodes = 1)
public class IndexAwareSearchRequestProcessorStaleTargetIndicesIT extends OpenSearchIntegTestCase {

    /** Behind {@link #ALIAS} when the processors are dispatched. */
    private static final String INDEX_AT_DISPATCH = "stale_at_dispatch";
    /** Behind {@link #ALIAS} by the time the search resolves its indices. */
    private static final String INDEX_AT_SEARCH = "stale_at_search";
    private static final String ALIAS = "stale_alias";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return singletonList(RepointingRewritePlugin.class);
    }

    @Override
    public void setUp() throws Exception {
        super.setUp();
        RepointingRewritePlugin.reset();
        IndexAwareSearchRequestProcessorIT.createIndexWithTitleField(client(), INDEX_AT_DISPATCH, true);
        IndexAwareSearchRequestProcessorIT.createIndexWithTitleField(client(), INDEX_AT_SEARCH, true);
        client().admin().indices().prepareAliases().addAlias(INDEX_AT_DISPATCH, ALIAS).get();
    }

    /**
     * With an alternative for any other index, the index the processor never saw answers the caller's own
     * query: the one document that literally matches "shoes".
     */
    public void testAnIndexTheProcessorNeverSawAnswersTheCallersQuery() {
        RepointingRewritePlugin.withCatchAll = true;

        SearchResponse response = searchForShoes();

        assertTargetIndicesReallyChanged(response);
        assertHitCount(response, 1);
        assertEquals(1, hitsFrom(response, INDEX_AT_SEARCH));
    }

    /**
     * Without it, every alternative is limited to an index the processor was told about, so the index the
     * search actually reaches matches none of them: zero hits, and no error. This is why the rewrite in
     * {@link IndexAwareSearchRequestProcessorMixedAliasIT}'s processor ends with a catch-all.
     */
    public void testWithoutACatchAllAnIndexTheProcessorNeverSawAnswersWithNothing() {
        RepointingRewritePlugin.withCatchAll = false;

        SearchResponse response = searchForShoes();

        assertTargetIndicesReallyChanged(response);
        assertHitCount(response, 0);
    }

    /**
     * The test is only meaningful if the processor was given the pre-repoint target indices and the search
     * ran against the post-repoint ones, so assert both rather than inferring them from the hit count.
     */
    private void assertTargetIndicesReallyChanged(SearchResponse response) {
        assertTrue("the processor did not repoint the alias", RepointingRewritePlugin.REPOINTED.get());
        assertEquals(
            "the processor should have been given the pre-repoint target index",
            Set.of(INDEX_AT_DISPATCH),
            RepointingRewritePlugin.TARGET_INDICES_AT_DISPATCH.get()
        );
        assertEquals("the search should have run against the post-repoint index", 0, response.getFailedShards());
        for (SearchHit hit : response.getHits().getHits()) {
            assertEquals("every hit should come from the post-repoint index", INDEX_AT_SEARCH, hit.getIndex());
        }
    }

    private SearchResponse searchForShoes() {
        return client().prepareSearch(ALIAS).setQuery(QueryBuilders.matchQuery("title", "shoes")).setSize(20).get();
    }

    private static long hitsFrom(SearchResponse response, String index) {
        long count = 0;
        for (SearchHit hit : response.getHits().getHits()) {
            if (index.equals(hit.getIndex())) {
                count++;
            }
        }
        return count;
    }

    /**
     * Repoints {@link #ALIAS} from {@link #INDEX_AT_DISPATCH} to {@link #INDEX_AT_SEARCH} and only then
     * completes its listener, so that the indices the search resolves are not the ones this processor was
     * given. The rewrite it produces limits {@code match_all} to the indices it was given, and &mdash;
     * when {@link #withCatchAll} is set &mdash; ends with the caller's own query for any other index.
     * <p>
     * The repoint is issued asynchronously and the listener completed from its callback, the way a
     * processor is expected to wait for anything: blocking here would hold a search thread.
     */
    public static class RepointingRewritePlugin extends Plugin implements SearchPlugin {

        static volatile boolean withCatchAll;
        static final AtomicBoolean REPOINTED = new AtomicBoolean();
        static final AtomicReference<Set<String>> TARGET_INDICES_AT_DISPATCH = new AtomicReference<>();

        private volatile Client nodeClient;

        static void reset() {
            withCatchAll = false;
            REPOINTED.set(false);
            TARGET_INDICES_AT_DISPATCH.set(null);
        }

        @Override
        public Collection<Object> createComponents(
            Client client,
            ClusterService clusterService,
            ThreadPool threadPool,
            ResourceWatcherService resourceWatcherService,
            ScriptService scriptService,
            NamedXContentRegistry xContentRegistry,
            Environment environment,
            NodeEnvironment nodeEnvironment,
            NamedWriteableRegistry namedWriteableRegistry,
            IndexNameExpressionResolver indexNameExpressionResolver,
            Supplier<RepositoriesService> repositoriesServiceSupplier
        ) {
            nodeClient = client;
            return Collections.emptyList();
        }

        @Override
        public List<IndexAwareSearchRequestProcessor> getIndexAwareSearchRequestProcessors() {
            return singletonList((source, context, listener) -> {
                if ((source.query() instanceof MatchQueryBuilder matchQuery && "title".equals(matchQuery.fieldName())) == false) {
                    listener.onResponse(source);
                    return;
                }
                final List<String> given = new ArrayList<>(context.getTargetIndices().keySet());
                // Only the first search of a test repoints; a later one would find the alias already moved.
                if (REPOINTED.compareAndSet(false, true) == false) {
                    listener.onResponse(source);
                    return;
                }
                TARGET_INDICES_AT_DISPATCH.set(Set.copyOf(given));
                // Acknowledged by every node, so the coordinator has applied it before the search resolves
                // its indices again.
                nodeClient.admin()
                    .indices()
                    .prepareAliases()
                    .removeAlias(INDEX_AT_DISPATCH, ALIAS)
                    .addAlias(INDEX_AT_SEARCH, ALIAS)
                    .execute(ActionListener.wrap(acknowledged -> {
                        BoolQueryBuilder rewritten = QueryBuilders.boolQuery()
                            .should(
                                QueryBuilders.boolQuery()
                                    .filter(QueryBuilders.termsQuery("_index", given))
                                    .must(QueryBuilders.matchAllQuery())
                            )
                            .minimumShouldMatch(1);
                        if (withCatchAll) {
                            rewritten.should(
                                QueryBuilders.boolQuery().mustNot(QueryBuilders.termsQuery("_index", given)).must(source.query())
                            );
                        }
                        listener.onResponse(source.query(rewritten));
                    }, listener::onFailure));
            });
        }
    }
}
