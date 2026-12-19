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

package org.opensearch.lucene.queries;

import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexReaderContext;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.TermState;
import org.apache.lucene.index.TermStates;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanClause.Occur;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.CollectionStatistics;
import org.apache.lucene.search.DisjunctionMaxQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TermStatistics;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.IOSupplier;
import org.apache.lucene.util.InPlaceMergeSorter;
import org.opensearch.search.internal.ContextIndexSearcher;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * BlendedTermQuery can be used to unify term statistics across
 * one or more fields in the index. A common problem with structured
 * documents is that a term that is significant in on field might not be
 * significant in other fields like in a scenario where documents represent
 * users with a "first_name" and a "second_name". When someone searches
 * for "simon" it will very likely get "paul simon" first since "simon" is a
 * an uncommon last name ie. has a low document frequency. This query
 * tries to "lie" about the global statistics like document frequency as well
 * total term frequency to rank based on the estimated statistics.
 * <p>
 * While aggregating the total term frequency is trivial since it
 * can be summed up not every {@link org.apache.lucene.search.similarities.Similarity}
 * makes use of this statistic. The document frequency which is used in the
 * {@link org.apache.lucene.search.similarities.ClassicSimilarity}
 * can only be estimated as an lower-bound since it is a document based statistic. For
 * the document frequency the maximum frequency across all fields per term is used
 * which is the minimum number of documents the terms occurs in.
 * </p>
 */
public abstract class BlendedTermQuery extends Query {

    private final Term[] terms;
    private final float[] boosts;

    public BlendedTermQuery(Term[] terms, float[] boosts) {
        if (terms == null || terms.length == 0) {
            throw new IllegalArgumentException("terms must not be null or empty");
        }
        if (boosts != null && boosts.length != terms.length) {
            throw new IllegalArgumentException("boosts must have the same size as terms");
        }
        this.terms = terms;
        this.boosts = boosts;
    }

    @Override
    public Query rewrite(IndexSearcher searcher) throws IOException {
        Query rewritten = super.rewrite(searcher);
        if (rewritten != this) {
            return rewritten;
        }
        IndexReader reader = searcher.getIndexReader();
        TermStates[] ctx = new TermStates[terms.length];
        int[] docFreqs = new int[ctx.length];
        for (int i = 0; i < terms.length; i++) {
            ctx[i] = TermStates.build(searcher, terms[i], true);
            docFreqs[i] = ctx[i].docFreq();
        }
        if (searcher instanceof ContextIndexSearcher contextSearcher && scopesEveryTerm(contextSearcher)) {
            return visibleSubsetQuery(contextSearcher, ctx);
        }

        final int maxDoc = reader.maxDoc();
        blend(ctx, maxDoc, reader);
        return topLevelQuery(terms, ctx, docFreqs, maxDoc);
    }

    // A blend that reaches a field that is not scoped, because it does not score with BM25, keeps the whole-shard blend.
    private boolean scopesEveryTerm(ContextIndexSearcher searcher) {
        for (Term term : terms) {
            if (searcher.scopesStatistics(term.field()) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * Blends the statistics of the visible subset as {@link #blend} blends those of the index, and scores each term
     * with them, so the query scores as on an index that holds only the visible documents.
     */
    private Query visibleSubsetQuery(ContextIndexSearcher searcher, TermStates[] ctx) throws IOException {
        int[] docFreqs = new int[terms.length];
        long[] totalTermFreqs = new long[terms.length];
        long[] sumTotalTermFreqs = new long[terms.length];
        int[] docCounts = new int[terms.length];
        for (int i = 0; i < terms.length; i++) {
            TermStatistics term = searcher.visibleSubsetTermStatistics(terms[i], ctx[i].docFreq(), ctx[i].totalTermFreq());
            if (term != null) {
                CollectionStatistics field = searcher.visibleSubsetCollectionStatistics(terms[i].field());
                docFreqs[i] = Math.toIntExact(term.docFreq());
                totalTermFreqs[i] = term.totalTermFreq();
                sumTotalTermFreqs[i] = field.sumTotalTermFreq();
                docCounts[i] = Math.toIntExact(field.docCount());
            }
        }
        int maxDoc = searcher.statisticsMaxDoc();
        int[] blendedDocFreqs = docFreqs.clone();
        blend(blendedDocFreqs, totalTermFreqs, sumTotalTermFreqs, docCounts, maxDoc);
        Term[] scored = terms.clone();
        for (int i = 0; i < terms.length; i++) {
            // A term that no visible document holds keeps the searcher's placeholder statistics. The searcher serves
            // the blend for the copy, so ctx keeps the shard statistics.
            if (docFreqs[i] > 0) {
                scored[i] = searcher.withVisibleSubsetStatistics(terms[i], blendedDocFreqs[i], totalTermFreqs[i]);
            }
        }
        return topLevelQuery(scored, ctx, docFreqs, maxDoc);
    }

    protected abstract Query topLevelQuery(Term[] terms, TermStates[] ctx, int[] docFreqs, int maxDoc);

    protected void blend(final TermStates[] contexts, int maxDoc, IndexReader reader) throws IOException {
        if (contexts.length <= 1) {
            return;
        }
        int[] docFreqs = new int[contexts.length];
        long[] totalTermFreqs = new long[contexts.length];
        long[] sumTotalTermFreqs = new long[contexts.length];
        int[] docCounts = new int[contexts.length];
        for (int i = 0; i < contexts.length; i++) {
            docFreqs[i] = contexts[i].docFreq();
            totalTermFreqs[i] = contexts[i].totalTermFreq();
            if (totalTermFreqs[i] > 0) {
                sumTotalTermFreqs[i] = reader.getSumTotalTermFreq(terms[i].field());
                docCounts[i] = reader.getDocCount(terms[i].field());
            }
        }
        if (blend(docFreqs, totalTermFreqs, sumTotalTermFreqs, docCounts, maxDoc)) {
            for (int i = 0; i < contexts.length; i++) {
                if (contexts[i].docFreq() > 0) {
                    contexts[i] = withStatistics(reader.getContext(), contexts[i], docFreqs[i], totalTermFreqs[i]);
                }
            }
        }
    }

    /**
     * Blends the statistics of the terms in place: each term that occurs gets about the largest document frequency,
     * capped by the documents that have its field, and the summed total term frequency.
     *
     * @param docFreqs the document frequency of each term, replaced by the blended value
     * @param totalTermFreqs the total term frequency of each term, replaced by the blended value
     * @param sumTotalTermFreqs the sum of total term frequencies of each term's field, read when the term occurs
     * @param docCounts the number of documents that have each term's field, read when the term occurs
     * @param maxDoc the number of documents
     * @return whether the statistics changed
     */
    static boolean blend(int[] docFreqs, long[] totalTermFreqs, long[] sumTotalTermFreqs, int[] docCounts, int maxDoc) {
        if (docFreqs.length <= 1) {
            return false;
        }
        int max = 0;
        long minSumTTF = Long.MAX_VALUE;
        for (int i = 0; i < docFreqs.length; i++) {
            // we use the max here since it's the only "true" estimation we can make here
            // at least max(df) documents have that term. Sum or Averages don't seem
            // to have a significant meaning here.
            // TODO: Maybe it could also make sense to assume independent distributions of documents and eg. have:
            // df = df1 + df2 - (df1 * df2 / maxDoc)?
            max = Math.max(docFreqs[i], max);
            if (totalTermFreqs[i] > 0) {
                // we need to find out the minimum sumTTF to adjust the statistics
                // otherwise the statistics don't match
                minSumTTF = Math.min(minSumTTF, sumTotalTermFreqs[i]);
            }
        }
        if (maxDoc > minSumTTF) {
            maxDoc = (int) minSumTTF;
        }
        if (max == 0) {
            return false; // we are done that term doesn't exist at all
        }
        long sumTTF = 0;
        final int[] tieBreak = new int[docFreqs.length];
        for (int i = 0; i < tieBreak.length; ++i) {
            tieBreak[i] = i;
        }
        new InPlaceMergeSorter() {
            @Override
            protected void swap(int i, int j) {
                final int tmp = tieBreak[i];
                tieBreak[i] = tieBreak[j];
                tieBreak[j] = tmp;
            }

            @Override
            protected int compare(int i, int j) {
                return Integer.compare(docFreqs[tieBreak[j]], docFreqs[tieBreak[i]]);
            }
        }.sort(0, tieBreak.length);
        int prev = docFreqs[tieBreak[0]];
        int actualDf = Math.min(maxDoc, max);
        assert actualDf >= 0 : "DF must be >= 0";

        // here we try to add a little bias towards
        // the more popular (more frequent) fields
        // that acts as a tie breaker
        for (int i : tieBreak) {
            final int current = docFreqs[i];
            if (current == 0) {
                break;
            }
            if (prev > current) {
                actualDf++;
            }
            // Per field, we want to guarantee that the adjusted df does not exceed the number of docs with the field.
            // That is, in the IDF formula (log(1 + (N - n + 0.5) / (n + 0.5))), we need to make sure that n (the
            // adjusted df) is never bigger than N (the number of docs with the field).
            int fieldMaxDoc = Math.min(maxDoc, docCounts[i]);
            docFreqs[i] = Math.min(fieldMaxDoc, actualDf);
            // Use a value of ttf that is consistent with the doc freq (ie. gte)
            sumTTF += Math.max(totalTermFreqs[i], docFreqs[i]);
            prev = current;
        }
        sumTTF = Math.min(sumTTF, minSumTTF);
        for (int i = 0; i < docFreqs.length; i++) {
            if (docFreqs[i] > 0) {
                totalTermFreqs[i] = sumTTF;
            }
        }
        return true;
    }

    /** Returns term states with the same per-segment states as {@code ctx} and the given statistics. */
    private static TermStates withStatistics(IndexReaderContext readerContext, TermStates ctx, int docFreq, long totalTermFreq)
        throws IOException {
        assert ctx.wasBuiltFor(readerContext);
        List<LeafReaderContext> leaves = readerContext.leaves();
        TermStates newCtx = new TermStates(readerContext);
        for (int i = 0; i < leaves.size(); ++i) {
            final IOSupplier<TermState> termStateSupplier = ctx.get(leaves.get(i));
            if (termStateSupplier == null) {
                continue;
            }

            final TermState termState = termStateSupplier.get();
            if (termState == null) {
                continue;
            }

            newCtx.register(termState, i, docFreq, totalTermFreq);
            docFreq = 0;
            totalTermFreq = 0;
        }
        return newCtx;
    }

    public List<Term> getTerms() {
        return Arrays.asList(terms);
    }

    @Override
    public String toString(String field) {
        StringBuilder builder = new StringBuilder("blended(terms:[");
        for (int i = 0; i < terms.length; ++i) {
            builder.append(terms[i]);
            float boost = 1f;
            if (boosts != null) {
                boost = boosts[i];
            }
            if (boost != 1f) {
                builder.append('^').append(boost);
            }
            builder.append(", ");
        }
        if (terms.length > 0) {
            builder.setLength(builder.length() - 2);
        }
        builder.append("])");
        return builder.toString();
    }

    @Override
    public void visit(QueryVisitor visitor) {
        Set<String> fields = Arrays.stream(terms).map(Term::field).collect(Collectors.toSet());
        for (String field : fields) {
            if (visitor.acceptField(field) == false) {
                return;
            }
        }
        visitor.getSubVisitor(BooleanClause.Occur.SHOULD, this).consumeTerms(this, terms);
    }

    private class TermAndBoost implements Comparable<TermAndBoost> {
        protected final Term term;
        protected float boost;

        protected TermAndBoost(Term term, float boost) {
            this.term = term;
            this.boost = boost;
        }

        @Override
        public int compareTo(TermAndBoost other) {
            int compareTo = term.compareTo(other.term);
            if (compareTo == 0) {
                compareTo = Float.compare(boost, other.boost);
            }
            return compareTo;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o instanceof TermAndBoost == false) {
                return false;
            }

            TermAndBoost that = (TermAndBoost) o;
            return term.equals(that.term) && (Float.compare(boost, that.boost) == 0);
        }

        @Override
        public int hashCode() {
            return 31 * term.hashCode() + Float.hashCode(boost);
        }
    }

    private volatile TermAndBoost[] equalTermsAndBoosts = null;

    private TermAndBoost[] equalsTermsAndBoosts() {
        if (equalTermsAndBoosts != null) {
            return equalTermsAndBoosts;
        }
        if (terms.length == 1) {
            float boost = (boosts != null ? boosts[0] : 1f);
            equalTermsAndBoosts = new TermAndBoost[] { new TermAndBoost(terms[0], boost) };
        } else {
            // sort the terms to make sure equals and hashCode are consistent
            // this should be a very small cost and equivalent to a HashSet but less object creation
            equalTermsAndBoosts = new TermAndBoost[terms.length];
            for (int i = 0; i < terms.length; i++) {
                float boost = (boosts != null ? boosts[i] : 1f);
                equalTermsAndBoosts[i] = new TermAndBoost(terms[i], boost);
            }
            ArrayUtil.timSort(equalTermsAndBoosts);
        }
        return equalTermsAndBoosts;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (sameClassAs(o) == false) {
            return false;
        }

        BlendedTermQuery that = (BlendedTermQuery) o;
        return Arrays.equals(equalsTermsAndBoosts(), that.equalsTermsAndBoosts());

    }

    @Override
    public int hashCode() {
        return Objects.hash(classHash(), Arrays.hashCode(equalsTermsAndBoosts()));
    }

    /**
     * @deprecated Since max_score optimization landed in 7.0, normal MultiMatchQuery
     *             will achieve the same result without any configuration.
     */
    @Deprecated
    public static BlendedTermQuery commonTermsBlendedQuery(Term[] terms, final float[] boosts, final float maxTermFrequency) {
        return new BlendedTermQuery(terms, boosts) {
            @Override
            protected Query topLevelQuery(Term[] terms, TermStates[] ctx, int[] docFreqs, int maxDoc) {
                BooleanQuery.Builder highBuilder = new BooleanQuery.Builder();
                BooleanQuery.Builder lowBuilder = new BooleanQuery.Builder();
                for (int i = 0; i < terms.length; i++) {
                    Query query = new TermQuery(terms[i], ctx[i]);
                    if (boosts != null && boosts[i] != 1f) {
                        query = new BoostQuery(query, boosts[i]);
                    }
                    if ((maxTermFrequency >= 1f && docFreqs[i] > maxTermFrequency)
                        || (docFreqs[i] > (int) Math.ceil(maxTermFrequency * maxDoc))) {
                        highBuilder.add(query, BooleanClause.Occur.SHOULD);
                    } else {
                        lowBuilder.add(query, BooleanClause.Occur.SHOULD);
                    }
                }
                BooleanQuery high = highBuilder.build();
                BooleanQuery low = lowBuilder.build();
                if (low.clauses().isEmpty()) {
                    BooleanQuery.Builder queryBuilder = new BooleanQuery.Builder();
                    for (BooleanClause booleanClause : high) {
                        queryBuilder.add(booleanClause.query(), Occur.MUST);
                    }
                    return queryBuilder.build();
                } else if (high.clauses().isEmpty()) {
                    return low;
                } else {
                    return new BooleanQuery.Builder().add(high, BooleanClause.Occur.SHOULD).add(low, BooleanClause.Occur.MUST).build();
                }
            }
        };
    }

    public static BlendedTermQuery dismaxBlendedQuery(Term[] terms, final float tieBreakerMultiplier) {
        return dismaxBlendedQuery(terms, null, tieBreakerMultiplier);
    }

    public static BlendedTermQuery dismaxBlendedQuery(Term[] terms, final float[] boosts, final float tieBreakerMultiplier) {
        return new BlendedTermQuery(terms, boosts) {
            @Override
            protected Query topLevelQuery(Term[] terms, TermStates[] ctx, int[] docFreqs, int maxDoc) {
                List<Query> queries = new ArrayList<>(ctx.length);
                for (int i = 0; i < terms.length; i++) {
                    Query query = new TermQuery(terms[i], ctx[i]);
                    if (boosts != null && boosts[i] != 1f) {
                        query = new BoostQuery(query, boosts[i]);
                    }
                    queries.add(query);
                }
                return new DisjunctionMaxQuery(queries, tieBreakerMultiplier);
            }
        };
    }
}
