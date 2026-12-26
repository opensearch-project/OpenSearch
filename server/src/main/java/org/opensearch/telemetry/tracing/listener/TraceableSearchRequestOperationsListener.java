/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.telemetry.tracing.listener;

import org.opensearch.action.search.SearchPhaseContext;
import org.opensearch.action.search.SearchRequestContext;
import org.opensearch.action.search.SearchRequestOperationsListener;
import org.opensearch.telemetry.tracing.AttributeNames;
import org.opensearch.telemetry.tracing.Span;
import org.opensearch.telemetry.tracing.SpanContext;
import org.opensearch.telemetry.tracing.Tracer;

/**
 * SearchRequestOperationsListener subscriber for search request tracing
 *
 * @opensearch.internal
 */
public final class TraceableSearchRequestOperationsListener extends SearchRequestOperationsListener {
    private final Tracer tracer;
    private final Span requestSpan;
    private SpanContext phaseSpanContext;

    public TraceableSearchRequestOperationsListener(final Tracer tracer, final Span requestSpan) {
        this.tracer = tracer;
        this.requestSpan = requestSpan;
        this.phaseSpanContext = null;
    }

    public static SearchRequestOperationsListener create(final Tracer tracer, final Span requestSpan) {
        if (tracer.isRecording()) {
            return new TraceableSearchRequestOperationsListener(tracer, requestSpan);
        } else {
            return SearchRequestOperationsListener.NOOP;
        }
    }

    @Override
    protected void onPhaseStart(SearchPhaseContext context) {
        assert phaseSpanContext == null : "There should be only one search phase active at a time";
        phaseSpanContext = tracer.getCurrentSpan();
    }

    @Override
    protected void onPhaseEnd(SearchPhaseContext context, SearchRequestContext searchRequestContext) {
        assert phaseSpanContext != null : "There should be a search phase active at that time";
        phaseSpanContext.endSpan();
        phaseSpanContext = null;
    }

    @Override
    protected void onPhaseFailure(SearchPhaseContext context, Throwable cause) {
        assert phaseSpanContext != null : "There should be a search phase active at that time";
        phaseSpanContext.setError((Exception) cause);
        phaseSpanContext.endSpan();
        phaseSpanContext = null;
    }

    @Override
    public void onRequestStart(SearchRequestContext searchRequestContext) {}

    @Override
    public void onRequestEnd(SearchRequestContext searchRequestContext) {
        // A request without a search on the coordinator node, such as a remote-only cross-cluster search, has no total hits to
        // record, and recording 0 would be wrong. This checks the phase context, not the total hits, because a search that finds
        // no shards or doesn't track total hits has none either, and still records 0.
        if (searchRequestContext.getPhaseContext() == null) {
            return;
        }
        // add response-related attributes on request end
        requestSpan.addAttribute(
            AttributeNames.TOTAL_HITS,
            searchRequestContext.totalHits() == null ? 0 : searchRequestContext.totalHits().value()
        );
    }
}
