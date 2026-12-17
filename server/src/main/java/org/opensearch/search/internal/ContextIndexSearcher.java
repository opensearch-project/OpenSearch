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

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.QueryTimeout;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BlendedTermQuery;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BulkScorer;
import org.apache.lucene.search.CollectionStatistics;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.CollectorManager;
import org.apache.lucene.search.ConjunctionUtils;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryCache;
import org.apache.lucene.search.QueryCachingPolicy;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TermStatistics;
import org.apache.lucene.search.TopFieldDocs;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.search.Weight;
import org.apache.lucene.search.similarities.Similarity;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.SparseFixedBitSet;
import org.opensearch.common.annotation.PublicApi;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.lucene.Lucene;
import org.opensearch.common.lucene.search.TopDocsAndMaxScore;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.lucene.util.CombinedBitSet;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.SearchHits;
import org.opensearch.search.SearchService;
import org.opensearch.search.aggregations.InternalAggregation;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.approximate.ApproximateScoreQuery;
import org.opensearch.search.dfs.AggregatedDfs;
import org.opensearch.search.fetch.FetchSearchResult;
import org.opensearch.search.fetch.QueryFetchSearchResult;
import org.opensearch.search.profile.ContextualProfileBreakdown;
import org.opensearch.search.profile.Timer;
import org.opensearch.search.profile.query.ProfileWeight;
import org.opensearch.search.profile.query.QueryProfiler;
import org.opensearch.search.profile.query.QueryTimingType;
import org.opensearch.search.query.QueryPhase;
import org.opensearch.search.query.QuerySearchResult;
import org.opensearch.search.sort.FieldSortBuilder;
import org.opensearch.search.sort.MinAndMax;
import org.opensearch.search.streaming.FlushMode;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executor;

/**
 * Context-aware extension of {@link IndexSearcher}.
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class ContextIndexSearcher extends IndexSearcher implements Releasable {

    private static final Logger logger = LogManager.getLogger(ContextIndexSearcher.class);
    /**
     * The interval at which we check for search cancellation when we cannot use
     * a {@link CancellableBulkScorer}. See {@link #intersectScorerAndBitSet}.
     */

    private static final int CHECK_CANCELLED_SCORER_INTERVAL = 1 << 11;

    private AggregatedDfs aggregatedDfs;
    private QueryProfiler profiler;
    private MutableQueryTimeout cancellable;
    private SearchContext searchContext;
    private VisibleSubsetStatistics subset;
    private volatile boolean statisticsServed;
    // Term statistics handed out for terms that no visible document holds, by identity, so the similarity can drop them.
    private final Set<TermStatistics> placeholders = Collections.synchronizedSet(Collections.newSetFromMap(new IdentityHashMap<>()));
    // Visible-subset statistics that a query computed for one Term instance, as a blend across terms does.
    private final Map<Term, TermStatistics> givenStatistics = Collections.synchronizedMap(new IdentityHashMap<>());
    private volatile VisibleSubsetSimilarity visibleSubsetSimilarity;

    public ContextIndexSearcher(
        IndexReader reader,
        Similarity similarity,
        QueryCache queryCache,
        QueryCachingPolicy queryCachingPolicy,
        boolean wrapWithExitableDirectoryReader,
        Executor executor,
        SearchContext searchContext
    ) throws IOException {
        this(
            reader,
            similarity,
            queryCache,
            queryCachingPolicy,
            new MutableQueryTimeout(),
            wrapWithExitableDirectoryReader,
            executor,
            searchContext
        );
    }

    private ContextIndexSearcher(
        IndexReader reader,
        Similarity similarity,
        QueryCache queryCache,
        QueryCachingPolicy queryCachingPolicy,
        MutableQueryTimeout cancellable,
        boolean wrapWithExitableDirectoryReader,
        Executor executor,
        SearchContext searchContext
    ) throws IOException {
        super(wrapWithExitableDirectoryReader ? new ExitableDirectoryReader((DirectoryReader) reader, cancellable) : reader, executor);
        setSimilarity(similarity);
        setQueryCache(queryCache);
        setQueryCachingPolicy(queryCachingPolicy);
        this.cancellable = cancellable;
        this.searchContext = searchContext;
        // Set the timeout on the IndexSearcher so that Lucene-native timeout-aware components
        // (e.g. TimeLimitingKnnCollectorManager used by AbstractKnnVectorQuery) can enforce
        // the query timeout. Without this, searcher.getTimeout() returns null and KNN vector
        // searches ignore the configured query timeout entirely.
        if (cancellable != null) {
            setTimeout(cancellable);
        }
    }

    public void setProfiler(QueryProfiler profiler) {
        this.profiler = profiler;
    }

    public QueryProfiler getProfiler() {
        return profiler;
    }

    /**
     * Add a {@link Runnable} that will be run on a regular basis while accessing documents in the
     * DirectoryReader but also while collecting them and check for query cancellation or timeout.
     */
    public Runnable addQueryCancellation(Runnable action) {
        return this.cancellable.add(action);
    }

    /**
     * Remove a {@link Runnable} that checks for query cancellation or timeout
     * which is called while accessing documents in the DirectoryReader but also while collecting them.
     */
    public void removeQueryCancellation(Runnable action) {
        this.cancellable.remove(action);
    }

    @Override
    public void close() {
        // clear the list of cancellables when closing the owning search context, since the ExitableDirectoryReader might be cached (for
        // instance in fielddata cache).
        // A cancellable can contain an indirect reference to the search context, which potentially retains a significant amount
        // of memory.
        this.cancellable.clear();
    }

    public boolean hasCancellations() {
        return this.cancellable.isEnabled();
    }

    public void setAggregatedDfs(AggregatedDfs aggregatedDfs) {
        this.aggregatedDfs = aggregatedDfs;
    }

    @Override
    public Query rewrite(Query original) throws IOException {
        if (original instanceof ApproximateScoreQuery approximateScoreQuery) {
            approximateScoreQuery.setContext(searchContext);
        }
        if (profiler != null) {
            profiler.startRewriteTime();
        }

        try {
            return hasVisibleSubset() ? rewriteWithVisibleSubset(original) : super.rewrite(original);
        } finally {
            if (profiler != null) {
                profiler.stopAndAddRewriteTime();
            }
        }
    }

    /**
     * Rewrites one step at a time, as {@link IndexSearcher#rewrite(Query)} does, and before each step blends the
     * visible-subset statistics of every Lucene {@link BlendedTermQuery} in the tree, which the next step replaces.
     */
    private Query rewriteWithVisibleSubset(Query original) throws IOException {
        List<Term[]> blends = new ArrayList<>();
        QueryVisitor blendCollector = new QueryVisitor() {
            @Override
            public void consumeTerms(Query source, Term... terms) {
                if (source instanceof BlendedTermQuery) {
                    blends.add(terms);
                }
            }

            @Override
            public QueryVisitor getSubVisitor(BooleanClause.Occur occur, Query parent) {
                return this;
            }
        };
        Query query = original;
        while (true) {
            blends.clear();
            query.visit(blendCollector);
            useVisibleBlendedStatistics(blends);
            Query rewritten = query.rewrite(this);
            if (rewritten == query) {
                // The query is final; super.rewrite keeps Lucene's check of the number of clauses.
                return super.rewrite(query);
            }
            query = rewritten;
        }
    }

    /**
     * Lucene's {@link BlendedTermQuery}, the default rewrite of fuzzy queries, gives every term the largest docFreq
     * and the sum of the totalTermFreq of its terms, and its rewrite is final. It scores each term with a TermQuery
     * on the same Term instance, so register that blend over the visible subset for each instance.
     */
    private void useVisibleBlendedStatistics(List<Term[]> blends) throws IOException {
        for (Term[] terms : blends) {
            TermStatistics[] visible = new TermStatistics[terms.length];
            long docFreq = 0;
            long totalTermFreq = 0;
            for (int i = 0; i < terms.length; i++) {
                visible[i] = subset.termStatistics(terms[i]);
                if (visible[i] != null) {
                    // The same rule as Lucene's BlendedTermQuery: the largest docFreq and the summed totalTermFreq.
                    docFreq = Math.max(docFreq, visible[i].docFreq());
                    totalTermFreq += visible[i].totalTermFreq();
                }
            }
            for (int i = 0; i < terms.length; i++) {
                // A term that no visible document holds keeps its placeholder, as it has no statistics to blend.
                if (visible[i] != null) {
                    givenStatistics.put(terms[i], new TermStatistics(terms[i].bytes(), docFreq, totalTermFreq));
                }
            }
        }
    }

    /**
     * Returns a copy of the term for which {@link #termStatistics} and {@link #visibleSubsetTermStatistics} return
     * the given statistics instead of computing them over the visible subset. A query that computes its own
     * statistics over the visible subset, as {@link org.opensearch.lucene.queries.BlendedTermQuery} blends them
     * across fields, scores the copy with those statistics. Other queries on an equal term are not affected.
     *
     * @param term the term to score
     * @param docFreq the document frequency over the visible subset
     * @param totalTermFreq the total term frequency over the visible subset
     * @return the copy to put in the scoring query
     */
    public Term withVisibleSubsetStatistics(Term term, long docFreq, long totalTermFreq) {
        if (hasVisibleSubset() == false) {
            throw new IllegalStateException("No visible subset is declared");
        }
        Term copy = new Term(term.field(), term.bytes());
        givenStatistics.put(copy, new TermStatistics(term.bytes(), docFreq, totalTermFreq));
        return copy;
    }

    /** Statistics over the visible subset for the term, or null when no visible document holds it. */
    private TermStatistics visibleStatistics(Term term) throws IOException {
        TermStatistics given = givenStatistics.get(term);
        return given != null ? given : subset.termStatistics(term);
    }

    @Override
    public Weight createWeight(Query query, ScoreMode scoreMode, float boost) throws IOException {
        if (profiler != null) {
            // createWeight() is called for each query in the tree, so we tell the queryProfiler
            // each invocation so that it can build an internal representation of the query
            // tree
            ContextualProfileBreakdown profile = profiler.getQueryBreakdown(query);
            Timer timer = profile.getTimer(QueryTimingType.CREATE_WEIGHT);
            timer.start();
            final Weight weight;
            try {
                weight = query.createWeight(this, scoreMode, boost);
            } finally {
                timer.stop();
                profiler.pollLastElement();
            }
            return new ProfileWeight(query, weight, profile);
        } else {
            return super.createWeight(query, scoreMode, boost);
        }
    }

    public void search(
        List<LeafReaderContext> leaves,
        Weight weight,
        CollectorManager manager,
        QuerySearchResult result,
        DocValueFormat[] formats,
        TotalHits totalHits
    ) throws IOException {
        final List<Collector> collectors = new ArrayList<>(leaves.size());
        for (LeafReaderContext ctx : leaves) {
            final Collector collector = manager.newCollector();
            searchLeaf(ctx, 0, DocIdSetIterator.NO_MORE_DOCS, weight, collector);
            collectors.add(collector);
        }

        TopFieldDocs mergedTopDocs = (TopFieldDocs) manager.reduce(collectors);
        // Lucene sets shards indexes during merging of topDocs from different collectors
        // We need to reset shard index; OpenSearch will set shard index later during reduce stage
        for (ScoreDoc scoreDoc : mergedTopDocs.scoreDocs) {
            scoreDoc.shardIndex = -1;
        }
        if (totalHits != null) { // we have already precalculated totalHits for the whole index
            mergedTopDocs = new TopFieldDocs(totalHits, mergedTopDocs.scoreDocs, mergedTopDocs.fields);
        }
        result.topDocs(new TopDocsAndMaxScore(mergedTopDocs, Float.NaN), formats);
    }

    @Override
    public void search(Query query, Collector collector) throws IOException {
        // TODO : Remove when switching to use the @org.apache.lucene.search.IndexSearcher#search(Query, CollectorManager) variant from
        // @org.opensearch.search.query.QueryPhase#searchWithCollector which then calls the overridden
        // search(LeafReaderContextPartition[] partitions, Weight weight, Collector collector)
        query = collector.scoreMode().needsScores() ? rewrite(query) : rewrite(new ConstantScoreQuery(query));
        Weight weight = createWeight(query, collector.scoreMode(), 1);
        LeafReaderContextPartition[] partitions = (getLeafContexts() == null)
            ? new LeafReaderContextPartition[0]
            : getLeafContexts().stream().map(LeafReaderContextPartition::createForEntireSegment).toArray(LeafReaderContextPartition[]::new);
        search(partitions, weight, collector);
    }

    public void search(
        Query query,
        CollectorManager<?, TopFieldDocs> manager,
        QuerySearchResult result,
        DocValueFormat[] formats,
        TotalHits totalHits
    ) throws IOException {
        TopFieldDocs mergedTopDocs = search(query, manager);
        // Lucene sets shards indexes during merging of topDocs from different collectors
        // We need to reset shard index; OpenSearch will set shard index later during reduce stage
        for (ScoreDoc scoreDoc : mergedTopDocs.scoreDocs) {
            scoreDoc.shardIndex = -1;
        }
        if (totalHits != null) { // we have already precalculated totalHits for the whole index
            mergedTopDocs = new TopFieldDocs(totalHits, mergedTopDocs.scoreDocs, mergedTopDocs.fields);
        }
        result.topDocs(new TopDocsAndMaxScore(mergedTopDocs, Float.NaN), formats);
    }

    @Override
    protected void search(LeafReaderContextPartition[] partitions, Weight weight, Collector collector) throws IOException {
        searchContext.indexShard().getSearchOperationListener().onPreSliceExecution(searchContext);
        try {
            // Time series based workload by default traverses segments in desc order i.e. latest to the oldest order.
            // This is actually beneficial for search queries to start search on latest segments first for time series workload.
            // That can slow down ASC order queries on timestamp workload. So to avoid that slowdown, we will reverse leaf
            // reader order here.
            if (searchContext.shouldUseTimeSeriesDescSortOptimization()) {
                for (int i = partitions.length - 1; i >= 0; i--) {
                    searchLeaf(partitions[i].ctx, partitions[i].minDocId, partitions[i].maxDocId, weight, collector);
                }
            } else {
                for (LeafReaderContextPartition partition : partitions) {
                    searchLeaf(partition.ctx, partition.minDocId, partition.maxDocId, weight, collector);
                }
            }
            // TODO : Make this a responsibility for the callers rather than implicitly getting it done here ?
            searchContext.bucketCollectorProcessor().processPostCollection(collector);
        } catch (Throwable t) {
            searchContext.indexShard().getSearchOperationListener().onFailedSliceExecution(searchContext);
            throw t;
        }
        searchContext.indexShard().getSearchOperationListener().onSliceExecution(searchContext);
    }

    /**
     * Lower-level search API.
     * <p>
     * {@link LeafCollector#collect(int)} is called for every matching document in
     * the provided <code>ctx</code>.
     */
    @Override
    protected void searchLeaf(LeafReaderContext ctx, int minDocId, int maxDocId, Weight weight, Collector collector) throws IOException {

        // Check if at all we need to call this leaf for collecting results.
        if (canMatch(ctx) == false) {
            return;
        }

        final LeafCollector leafCollector;
        try {
            cancellable.checkCancelled();
            if (weight instanceof ProfileWeight profileWeight) {
                profileWeight.associateCollectorToLeaves(ctx, collector);
            }
            weight = wrapWeight(weight);
            // See please https://github.com/apache/lucene/pull/964
            collector.setWeight(weight);
            leafCollector = collector.getLeafCollector(ctx);
        } catch (CollectionTerminatedException e) {
            // there is no doc of interest in this reader context
            // continue with the following leaf
            return;
        } catch (QueryPhase.TimeExceededException e) {
            searchContext.setSearchTimedOut(true);
            return;
        }
        // catch early terminated exception and rethrow?
        Bits liveDocs = ctx.reader().getLiveDocs();
        BitSet liveDocsBitSet = getSparseBitSetOrNull(liveDocs);
        if (liveDocsBitSet == null) {
            BulkScorer bulkScorer = weight.bulkScorer(ctx);
            if (bulkScorer != null) {
                try {
                    bulkScorer.score(leafCollector, liveDocs, minDocId, maxDocId);
                } catch (CollectionTerminatedException e) {
                    // collection was terminated prematurely
                    // continue with the following leaf
                } catch (QueryPhase.TimeExceededException e) {
                    searchContext.setSearchTimedOut(true);
                    return;
                }
            }
        } else {
            // if the role query result set is sparse then we should use the SparseFixedBitSet for advancing:
            Scorer scorer = weight.scorer(ctx);
            if (scorer != null) {
                try {
                    intersectScorerAndBitSet(
                        scorer,
                        liveDocsBitSet,
                        leafCollector,
                        minDocId,
                        maxDocId,
                        this.cancellable.isEnabled() ? cancellable::checkCancelled : () -> {}
                    );
                } catch (CollectionTerminatedException e) {
                    // collection was terminated prematurely
                    // continue with the following leaf
                } catch (QueryPhase.TimeExceededException e) {
                    searchContext.setSearchTimedOut(true);
                    return;
                }
            }
        }

        if (searchContext.isStreamSearch() && searchContext.getFlushMode() == FlushMode.PER_SEGMENT) {
            logger.debug(
                "Stream intermediate aggregation for segment [{}], shard [{}]",
                ctx.ord,
                searchContext.shardTarget().getShardId().id()
            );
            List<InternalAggregation> internalAggregation = searchContext.bucketCollectorProcessor().buildAggBatch(collector);
            if (!internalAggregation.isEmpty()) {
                sendBatch(internalAggregation);
            }
        }

        // Note: this is called if collection ran successfully, including the above special cases of
        // CollectionTerminatedException and TimeExceededException, but no other exception.
        leafCollector.finish();
    }

    void sendBatch(List<InternalAggregation> batch) {
        InternalAggregations batchAggResult = new InternalAggregations(batch);

        final QuerySearchResult queryResult = searchContext.queryResult();
        // clone the query result to avoid issue in concurrent scenario
        final QuerySearchResult cloneResult = new QuerySearchResult(
            queryResult.getContextId(),
            queryResult.getSearchShardTarget(),
            queryResult.getShardSearchRequest()
        );
        cloneResult.aggregations(batchAggResult);
        // set a dummy topdocs
        cloneResult.topDocs(new TopDocsAndMaxScore(Lucene.EMPTY_TOP_DOCS, Float.NaN), new DocValueFormat[0]);
        // set a dummy fetch
        final FetchSearchResult fetchResult = searchContext.fetchResult();
        fetchResult.hits(SearchHits.empty());
        final QueryFetchSearchResult result = new QueryFetchSearchResult(cloneResult, fetchResult);
        // flush back
        searchContext.getStreamChannelListener().onStreamResponse(result, false);
    }

    private Weight wrapWeight(Weight weight) {
        if (cancellable.isEnabled()) {
            return new Weight(weight.getQuery()) {

                @Override
                public Explanation explain(LeafReaderContext context, int doc) throws IOException {
                    throw new UnsupportedOperationException();
                }

                @Override
                public boolean isCacheable(LeafReaderContext ctx) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
                    return new ScorerSupplier() {
                        private Scorer scorer;
                        private BulkScorer bulkScorer;

                        @Override
                        public Scorer get(long leadCost) throws IOException {
                            scorer = weight.scorer(context);
                            return scorer;
                        }

                        @Override
                        public BulkScorer bulkScorer() throws IOException {
                            final BulkScorer in = weight.bulkScorer(context);

                            if (in != null) {
                                bulkScorer = new CancellableBulkScorer(in, cancellable::checkCancelled);
                            } else {
                                bulkScorer = null;
                            }

                            return bulkScorer;
                        }

                        @Override
                        public long cost() {
                            if (scorer != null) {
                                return scorer.iterator().cost();
                            } else if (bulkScorer != null) {
                                return bulkScorer.cost();
                            } else {
                                // We have no prior knowledge of how many docs might match for any given query term,
                                // so we assume that all docs could be a match.
                                return Integer.MAX_VALUE;
                            }
                        }
                    };
                }

                @Override
                public int count(LeafReaderContext context) throws IOException {
                    return weight.count(context);
                }
            };
        } else {
            return weight;
        }
    }

    private static BitSet getSparseBitSetOrNull(Bits liveDocs) {
        if (liveDocs instanceof SparseFixedBitSet) {
            return (BitSet) liveDocs;
        } else if (liveDocs instanceof CombinedBitSet combinedBitSet
            // if the underlying role bitset is sparse
            && combinedBitSet.getFirst() instanceof SparseFixedBitSet) {
                return (BitSet) liveDocs;
            } else {
                return null;
            }

    }

    static void intersectScorerAndBitSet(Scorer scorer, BitSet acceptDocs, LeafCollector collector, Runnable checkCancelled)
        throws IOException {
        intersectScorerAndBitSet(scorer, acceptDocs, collector, 0, DocIdSetIterator.NO_MORE_DOCS, checkCancelled);
    }

    private static void intersectScorerAndBitSet(
        Scorer scorer,
        BitSet acceptDocs,
        LeafCollector collector,
        int minDocId,
        int maxDocId,
        Runnable checkCancelled
    ) throws IOException {
        collector.setScorer(scorer);
        // ConjunctionDISI uses the DocIdSetIterator#cost() to order the iterators, so if roleBits has the lowest cardinality it should
        // be used first:
        // acceptDocs.approximateCardinality() scorer.iterator().cost()
        DocIdSetIterator iterator = ConjunctionUtils.intersectIterators(
            Arrays.asList(new BitSetIterator(acceptDocs, acceptDocs.approximateCardinality()), scorer.iterator())
        );
        int seen = 0;
        checkCancelled.run();
        iterator.advance(minDocId);
        for (int docId = iterator.docID(); docId < maxDocId; docId = iterator.nextDoc()) {
            if (++seen % CHECK_CANCELLED_SCORER_INTERVAL == 0) {
                checkCancelled.run();
            }
            collector.collect(docId);
        }
        checkCancelled.run();
    }

    @Override
    public TermStatistics termStatistics(Term term, int docFreq, long totalTermFreq) throws IOException {
        statisticsServed = true;
        if (hasVisibleSubset() == false) {
            if (aggregatedDfs != null) {
                TermStatistics aggregate = aggregatedDfs.termStatistics().get(term);
                if (aggregate != null) {
                    return aggregate;
                }
            }
            return super.termStatistics(term, docFreq, totalTermFreq);
        }
        // Lucene asks for statistics only for a term this shard holds. A physically filtered shard would not hold a
        // term that occurs here only outside the subset, so such a term gets a placeholder even when the dfs
        // aggregate has statistics for it from other shards.
        TermStatistics visible = visibleStatistics(term);
        if (visible == null) {
            return placeholder(term);
        }
        if (aggregatedDfs != null) {
            TermStatistics aggregate = aggregatedDfs.termStatistics().get(term);
            if (aggregate != null) {
                return aggregate;
            }
        }
        return visible;
    }

    /**
     * Statistics for a term that no visible document holds. Lucene cannot take null here: TermQuery.TermWeight would
     * leave its SimScorer null and still build a scorer supplier from the term's real postings. The value is the
     * smallest TermStatistics permits, and {@link #getSimilarity()} drops it by identity, so it never reaches a
     * score. A query that combines terms into one statistic before scoring, as SynonymQuery adds totalTermFreq, still
     * sees one extra occurrence; BM25 does not read totalTermFreq for terms. The dfs phase calls
     * {@link #visibleSubsetTermStatistics} instead and never takes a placeholder.
     */
    private TermStatistics placeholder(Term term) {
        TermStatistics stats = new TermStatistics(term.bytes(), 1, 1);
        placeholders.add(stats);
        return stats;
    }

    /**
     * The searcher's similarity. With a visible subset, the similarity drops placeholder statistics before it scores,
     * so a term that no visible document holds adds nothing to a score, as in a physically filtered index.
     */
    @Override
    public Similarity getSimilarity() {
        Similarity similarity = super.getSimilarity();
        if (hasVisibleSubset() == false) {
            return similarity;
        }
        VisibleSubsetSimilarity wrapper = visibleSubsetSimilarity;
        if (wrapper == null || wrapper.delegate() != similarity) {
            wrapper = new VisibleSubsetSimilarity(similarity, placeholders::contains);
            visibleSubsetSimilarity = wrapper;
        }
        return wrapper;
    }

    /**
     * Visible-subset term statistics for the dfs phase, which aggregates per-shard numbers on the coordinator. This
     * returns null when the term occurs in no visible document, so a shard that holds the term only in filtered-out
     * documents contributes nothing to the aggregate. {@link #termStatistics(Term, int, long)} substitutes a placeholder for
     * that null because it feeds local scoring, and the two must not be confused: using the placeholder here would make the
     * aggregated docFreq depend on how many shards hold the term invisibly.
     */
    public TermStatistics visibleSubsetTermStatistics(Term term, int docFreq, long totalTermFreq) throws IOException {
        statisticsServed = true;
        if (hasVisibleSubset()) {
            return visibleStatistics(term);
        }
        return super.termStatistics(term, docFreq, totalTermFreq);
    }

    @Override
    public CollectionStatistics collectionStatistics(String field) throws IOException {
        statisticsServed = true;
        // Use the coordinator's aggregate when available. A term or field missing from DFS
        // still needs the same restriction when we compute its statistics locally.
        if (aggregatedDfs != null) {
            CollectionStatistics aggregate = aggregatedDfs.fieldStatistics().get(field);
            if (aggregate != null) {
                return aggregate;
            }
        }
        return hasVisibleSubset() ? scopedCollectionStatistics(field) : super.collectionStatistics(field);
    }

    /** Visible-subset collection statistics for local scoring, with a floor when no visible document has the field. */
    private CollectionStatistics scopedCollectionStatistics(String field) throws IOException {
        CollectionStatistics visible = subset.collectionStatistics(field);
        if (visible == null && getIndexReader().maxDoc() > 0) {
            // No visible document has the field. Lucene builds a scorer whenever term statistics are not null,
            // and termStatistics substitutes a floor for a term with no visible document, so null here would
            // reach the similarity and fail. Return the smallest statistics CollectionStatistics permits, as
            // Lucene does for weights that need no scores. No visible document can match on this field, so
            // the value never reaches a score. The dfs phase calls visibleSubsetCollectionStatistics instead.
            return new CollectionStatistics(field, 1, 1, 1, 1);
        }
        return visible;
    }

    /**
     * Visible-subset collection statistics for the dfs phase. Returns null when no visible document has the field,
     * so the shard adds nothing for the field to the coordinator's aggregate; {@link #collectionStatistics(String)}
     * substitutes a floor for that case because it feeds local scoring.
     *
     * @param field the field
     * @return the statistics over the visible subset, or null when no visible document has the field
     * @throws IOException if the index cannot be read
     */
    public CollectionStatistics visibleSubsetCollectionStatistics(String field) throws IOException {
        statisticsServed = true;
        if (hasVisibleSubset()) {
            return subset.collectionStatistics(field);
        }
        return super.collectionStatistics(field);
    }

    /**
     * Declare the Lucene filter while converting the request to a query, before DFS or query weights
     * read statistics. The caller must also enforce the filter in the query it returns.
     */
    void visibleSubsetFilter(Query filter) {
        if (searchContext == null) {
            throw new IllegalStateException("Scoped statistics require a search context");
        }
        Objects.requireNonNull(filter);
        if (subset != null && subset.filter().equals(filter)) {
            return;
        }
        if (statisticsServed || subset != null) {
            throw new IllegalStateException("Declare one mandatory filter before reading statistics");
        }
        subset = new VisibleSubsetStatistics(this, searchContext, filter, cancellable::checkCancelled);
    }

    /** Whether DFS must collect statistics over a restricted population on this shard. */
    public boolean hasVisibleSubset() {
        return subset != null;
    }

    /** Number of documents this shard contributes to the DFS population. */
    public int statisticsMaxDoc() throws IOException {
        statisticsServed = true;
        return subset == null ? getIndexReader().maxDoc() : subset.maxDoc();
    }

    /**
     * Compute the leaf slices that will be used by concurrent segment search to spread work across threads
     * @param leaves all the segments
     * @return leafSlice group to be executed by different threads
     */
    @Override
    protected LeafSlice[] slices(List<LeafReaderContext> leaves) {
        if (leaves == null || leaves.isEmpty()) {
            return new LeafSlice[0];
        }
        int targetMaxSlice = searchContext.getTargetMaxSliceCount();
        if (targetMaxSlice == 0) {
            LeafSlice[] leafSlices = super.slices(leaves);
            logger.debug("Slice count using lucene default [{}]", leafSlices.length);
            return leafSlices;
        }
        LeafSlice[] leafSlices = MaxTargetSliceSupplier.getSlices(
            leaves,
            targetMaxSlice,
            searchContext.shouldUseIntraSegmentSearch(),
            searchContext.getPartitionStrategy(),
            searchContext.getPartitionMinSegmentSize()
        );
        logger.debug("Slice count using max target slice supplier [{}]", leafSlices.length);
        return leafSlices;
    }

    public DirectoryReader getDirectoryReader() {
        final IndexReader reader = getIndexReader();
        assert reader instanceof DirectoryReader : "expected an instance of DirectoryReader, got " + reader.getClass();
        return (DirectoryReader) reader;
    }

    /**
     * A mutable timeout implementation that bridges OpenSearch's cancellation mechanism with Lucene's
     * {@link QueryTimeout} interface.
     * <p>
     * This class implements both {@link ExitableDirectoryReader.QueryCancellation} (used by OpenSearch's
     * {@link ExitableDirectoryReader} to check for cancellation while iterating terms, points, and stored fields)
     * and {@link QueryTimeout} (used by Lucene's {@link org.apache.lucene.search.IndexSearcher} to enforce
     * timeouts in components like {@link org.apache.lucene.search.TimeLimitingKnnCollectorManager} for KNN
     * vector queries).
     * <p>
     * Cancellation runnables are added/removed dynamically via {@link #add} and {@link #remove}. When any
     * runnable throws a {@link RuntimeException} (e.g. {@link org.opensearch.search.query.QueryPhase.TimeExceededException}),
     * it signals that the query should be terminated.
     *
     * @opensearch.internal
     */
    private static class MutableQueryTimeout implements ExitableDirectoryReader.QueryCancellation, QueryTimeout {

        private final ArrayList<Runnable> runnables = new ArrayList<>();

        private Runnable add(Runnable action) {
            Objects.requireNonNull(action, "cancellation runnable should not be null");
            if (runnables.contains(action)) {
                throw new IllegalArgumentException("Cancellation runnable already added");
            }
            runnables.add(action);
            return action;
        }

        private void remove(Runnable action) {
            runnables.remove(action);
        }

        @Override
        public void checkCancelled() {
            // Checks are frequent; avoid allocating an iterator for this small callback list.
            for (int i = 0; i < runnables.size(); i++) {
                runnables.get(i).run();
            }
        }

        @Override
        public boolean isEnabled() {
            return runnables.isEmpty() == false;
        }

        /**
         * Implements {@link QueryTimeout#shouldExit()} by delegating to {@link #checkCancelled()}.
         * Returns {@code true} if a registered cancellation runnable throws a
         * {@link org.opensearch.search.query.QueryPhase.TimeExceededException} (timeout) or
         * {@link org.opensearch.core.tasks.TaskCancelledException} (task cancellation),
         * indicating that the query should be terminated early.
         * <p>
         * This is called by Lucene's {@link org.apache.lucene.search.TimeLimitingKnnCollectorManager}
         * during KNN vector search to check whether the search should be terminated early.
         */
        @Override
        public boolean shouldExit() {
            try {
                checkCancelled();
            } catch (QueryPhase.TimeExceededException | TaskCancelledException e) {
                return true;
            }
            return false;
        }

        public void clear() {
            runnables.clear();
        }
    }

    private boolean canMatch(LeafReaderContext ctx) throws IOException {
        // skip segments for search after if min/max of them doesn't qualify competitive
        return canMatchSearchAfter(ctx);
    }

    private boolean canMatchSearchAfter(LeafReaderContext ctx) throws IOException {
        if (searchContext.searchAfter() != null && searchContext.request() != null && searchContext.request().source() != null) {
            // Only applied on primary sort field and primary search_after.
            FieldSortBuilder primarySortField = FieldSortBuilder.getPrimaryFieldSortOrNull(searchContext.request().source());
            if (primarySortField != null) {
                MinAndMax<?> minMax = FieldSortBuilder.getMinMaxOrNullForSegment(
                    this.searchContext.getQueryShardContext(),
                    ctx,
                    primarySortField,
                    searchContext.sort()
                );
                return SearchService.canMatchSearchAfter(
                    searchContext.searchAfter(),
                    minMax,
                    primarySortField,
                    searchContext.trackTotalHitsUpTo()
                );
            }
        }
        return true;
    }
}
