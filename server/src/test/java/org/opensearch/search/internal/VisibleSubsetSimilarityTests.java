/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.internal;

import org.apache.lucene.search.CollectionStatistics;
import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.TermStatistics;
import org.apache.lucene.search.similarities.BM25Similarity;
import org.apache.lucene.search.similarities.LMDirichletSimilarity;
import org.apache.lucene.search.similarities.Similarity;
import org.apache.lucene.util.BytesRef;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

public class VisibleSubsetSimilarityTests extends OpenSearchTestCase {

    private static final CollectionStatistics FIELD = new CollectionStatistics("body", 100, 80, 800, 400);

    public void testScoresMatchTheDelegateWithoutPlaceholders() {
        for (Similarity delegate : similarities()) {
            TermStatistics red = new TermStatistics(new BytesRef("red"), 10, 30);
            TermStatistics car = new TermStatistics(new BytesRef("car"), 20, 50);
            VisibleSubsetSimilarity wrapper = new VisibleSubsetSimilarity(delegate, stats -> false);
            assertEquals(delegate.scorer(2f, FIELD, red, car).score(3f, 12), wrapper.scorer(2f, FIELD, red, car).score(3f, 12), 0f);
        }
    }

    public void testPlaceholdersAreDroppedBeforeScoring() {
        for (Similarity delegate : similarities()) {
            TermStatistics car = new TermStatistics(new BytesRef("car"), 20, 50);
            TermStatistics auto = new TermStatistics(new BytesRef("auto"), 1, 1);
            Set<TermStatistics> placeholders = identitySet(auto);
            VisibleSubsetSimilarity wrapper = new VisibleSubsetSimilarity(delegate, placeholders::contains);
            float expected = delegate.scorer(1f, FIELD, car).score(2f, 12);
            assertEquals(expected, wrapper.scorer(1f, FIELD, car, auto).score(2f, 12), 0f);
            assertNotEquals(expected, delegate.scorer(1f, FIELD, car, auto).score(2f, 12), 0f);
        }
    }

    public void testOnlyPlaceholdersScoreZero() {
        for (Similarity delegate : similarities()) {
            TermStatistics auto = new TermStatistics(new BytesRef("auto"), 1, 1);
            VisibleSubsetSimilarity wrapper = new VisibleSubsetSimilarity(delegate, identitySet(auto)::contains);
            Similarity.SimScorer scorer = wrapper.scorer(1f, FIELD, auto);
            assertEquals(0f, scorer.score(5f, 12), 0f);
            Explanation explanation = scorer.explain(Explanation.match(5f, "freq"), 12);
            assertEquals(0f, explanation.getValue().floatValue(), 0f);
        }
    }

    public void testAnEqualStatisticThatIsNotThePlaceholderIsKept() {
        TermStatistics placeholder = new TermStatistics(new BytesRef("car"), 1, 1);
        TermStatistics real = new TermStatistics(new BytesRef("car"), 1, 1);
        BM25Similarity delegate = new BM25Similarity();
        VisibleSubsetSimilarity wrapper = new VisibleSubsetSimilarity(delegate, identitySet(placeholder)::contains);
        assertEquals(delegate.scorer(1f, FIELD, real).score(1f, 12), wrapper.scorer(1f, FIELD, real).score(1f, 12), 0f);
    }

    public void testNormsComeFromTheDelegate() {
        BM25Similarity delegate = new BM25Similarity(1.2f, 0.75f, false);
        VisibleSubsetSimilarity wrapper = new VisibleSubsetSimilarity(delegate, stats -> false);
        assertEquals(delegate.getDiscountOverlaps(), wrapper.getDiscountOverlaps());
        assertSame(delegate, wrapper.delegate());
    }

    private static List<Similarity> similarities() {
        return List.of(new BM25Similarity(), new LMDirichletSimilarity());
    }

    private static Set<TermStatistics> identitySet(TermStatistics stats) {
        Set<TermStatistics> set = Collections.newSetFromMap(new IdentityHashMap<>());
        set.add(stats);
        return set;
    }
}
