/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.internal;

import org.apache.lucene.index.FieldInvertState;
import org.apache.lucene.search.CollectionStatistics;
import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.TermStatistics;
import org.apache.lucene.search.similarities.Similarity;

import java.util.Arrays;
import java.util.Set;

/**
 * Wraps the searcher's similarity so that a term with no document in the visible subset adds nothing to a score.
 * <p>
 * {@link ContextIndexSearcher} must return term statistics for such a term, because the term still occurs in the shard
 * outside the subset and Lucene builds a scorer from its postings. A physically filtered index never reads statistics
 * for it. Queries that score several terms together, such as a phrase with alternative terms at one position, pass every
 * statistic to {@link #scorer}, so this similarity removes the placeholders before it delegates.
 */
final class VisibleSubsetSimilarity extends Similarity {

    private final Similarity delegate;
    private final Set<TermStatistics> placeholders;

    // The placeholders are compared by identity.
    VisibleSubsetSimilarity(Similarity delegate, Set<TermStatistics> placeholders) {
        super(delegate.getDiscountOverlaps());
        this.delegate = delegate;
        this.placeholders = placeholders;
    }

    /** The similarity this one wraps. */
    Similarity delegate() {
        return delegate;
    }

    @Override
    public long computeNorm(FieldInvertState state) {
        return delegate.computeNorm(state);
    }

    @Override
    public SimScorer scorer(float boost, CollectionStatistics collectionStats, TermStatistics... termStats) {
        if (collectionStats == null) {
            // No visible document has the field. A synonym query still passes its own statistics for terms that
            // occur here outside the subset.
            return NO_VISIBLE_TERM;
        }
        if (placeholders.isEmpty()) {
            return delegate.scorer(boost, collectionStats, termStats);
        }
        TermStatistics[] visible = Arrays.stream(termStats)
            .filter(stats -> placeholders.contains(stats) == false)
            .toArray(TermStatistics[]::new);
        if (visible.length == termStats.length) {
            return delegate.scorer(boost, collectionStats, termStats);
        }
        if (visible.length == 0) {
            return NO_VISIBLE_TERM;
        }
        return delegate.scorer(boost, collectionStats, visible);
    }

    @Override
    public String toString() {
        return delegate.toString();
    }

    /** Scores 0. No document of the visible subset holds any of the terms, so no visible document reaches it. */
    static final SimScorer NO_VISIBLE_TERM = new SimScorer() {
        @Override
        public float score(float freq, long norm) {
            return 0f;
        }

        @Override
        public Explanation explain(Explanation freq, long norm) {
            return Explanation.match(0f, "no document in the visible subset holds these terms");
        }
    };
}
