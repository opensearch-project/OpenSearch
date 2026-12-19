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

package org.opensearch.search.dfs;

import org.apache.lucene.index.Term;
import org.apache.lucene.search.CollectionStatistics;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.TermStatistics;
import org.apache.lucene.search.Weight;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.index.query.ParsedQuery;
import org.opensearch.search.internal.ContextIndexSearcher;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.rescore.RescoreContext;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/**
 * Dfs phase of a search request, used to make scoring 100% accurate by collecting additional info from each shard before the query phase.
 * The additional information is used to better compare the scores coming from all the shards, which depend on local factors (e.g. idf)
 *
 * @opensearch.internal
 */
public class DfsPhase {

    public void execute(SearchContext context) {
        try {
            Map<String, CollectionStatistics> fieldStatistics = new HashMap<>();
            Map<Term, TermStatistics> stats = new HashMap<>();
            final ContextIndexSearcher contextSearcher = context.searcher();
            final boolean filteredStatistics = contextSearcher.hasVisibleSubset();
            IndexSearcher searcher = new IndexSearcher(context.searcher().getIndexReader()) {
                // Over a visible subset: whether the weight that is being created asked for term statistics, and
                // whether the subset holds one of those terms. Each weight that the searcher creates, such as each
                // clause of a boolean query, starts with neither.
                private boolean askedForTerms;
                private boolean subsetHoldsATerm;

                @Override
                public Weight createWeight(Query query, ScoreMode scoreMode, float boost) throws IOException {
                    if (filteredStatistics == false) {
                        return super.createWeight(query, scoreMode, boost);
                    }
                    boolean outerAskedForTerms = askedForTerms;
                    boolean outerSubsetHoldsATerm = subsetHoldsATerm;
                    askedForTerms = false;
                    subsetHoldsATerm = false;
                    try {
                        return super.createWeight(query, scoreMode, boost);
                    } finally {
                        askedForTerms = outerAskedForTerms;
                        subsetHoldsATerm = outerSubsetHoldsATerm;
                    }
                }

                @Override
                public TermStatistics termStatistics(Term term, int docFreq, long totalTermFreq) throws IOException {
                    if (context.isCancelled()) {
                        throw new TaskCancelledException("cancelled task with reason: " + context.getTask().getReasonCancelled());
                    }
                    // Delegate to the ContextIndexSearcher so filtered (visible-subset) stats are used during dfs.
                    // visibleSubsetTermStatistics, not termStatistics: a shard whose visible subset does not contain
                    // the term must contribute nothing here, and the local-scoring override substitutes a floor for
                    // that case which would inflate the coordinator's aggregated docFreq.
                    TermStatistics ts = filteredStatistics
                        ? contextSearcher.visibleSubsetTermStatistics(term, docFreq, totalTermFreq)
                        : super.termStatistics(term, docFreq, totalTermFreq);
                    if (filteredStatistics) {
                        askedForTerms = true;
                        subsetHoldsATerm |= ts != null;
                    }
                    if (ts != null) {
                        stats.put(term, ts);
                    } else if (filteredStatistics) {
                        // Contribute nothing, but give Lucene non-null statistics: phrase and synonym weights
                        // dereference them. This weight is discarded once the statistics are collected.
                        return new TermStatistics(term.bytes(), 1, 1);
                    }
                    return ts;
                }

                @Override
                public CollectionStatistics collectionStatistics(String field) throws IOException {
                    if (context.isCancelled()) {
                        throw new TaskCancelledException("cancelled task with reason: " + context.getTask().getReasonCancelled());
                    }
                    // Delegate to the ContextIndexSearcher so filtered (visible-subset) stats are used during dfs.
                    // visibleSubsetCollectionStatistics: a shard whose visible subset has no document with the field
                    // must contribute nothing.
                    CollectionStatistics cs = filteredStatistics
                        ? contextSearcher.visibleSubsetCollectionStatistics(field)
                        : super.collectionStatistics(field);
                    if (cs != null) {
                        // Phrase, span and combined_fields weights ask for field statistics after term statistics,
                        // and only when the shard holds one of their terms. Term and synonym weights ask first, in
                        // any case. A physically filtered shard does not hold a term that occurs here only outside
                        // the subset, so the field gets no statistics from such a weight.
                        if (filteredStatistics == false || askedForTerms == false || subsetHoldsATerm) {
                            fieldStatistics.put(field, cs);
                        }
                    } else if (filteredStatistics && getIndexReader().maxDoc() > 0) {
                        // As for terms: nothing for the coordinator, and non-null statistics for this weight.
                        return new CollectionStatistics(field, 1, 1, 1, 1);
                    }
                    return cs;
                }
            };

            searcher.createWeight(context.searcher().rewrite(context.query()), ScoreMode.COMPLETE, 1);
            for (RescoreContext rescoreContext : context.rescore()) {
                for (ParsedQuery parsedQuery : rescoreContext.getParsedQueries()) {
                    searcher.createWeight(context.searcher().rewrite(parsedQuery.query()), ScoreMode.COMPLETE, 1);
                }
            }

            Term[] terms = stats.keySet().toArray(new Term[0]);
            TermStatistics[] termStatistics = new TermStatistics[terms.length];
            for (int i = 0; i < terms.length; i++) {
                termStatistics[i] = stats.get(terms[i]);
            }

            context.dfsResult()
                .termsStatistics(terms, termStatistics)
                .fieldStatistics(fieldStatistics)
                .maxDoc(contextSearcher.statisticsMaxDoc());
        } catch (Exception e) {
            throw new DfsPhaseExecutionException(context.shardTarget(), "Exception during dfs phase", e);
        }
    }

}
