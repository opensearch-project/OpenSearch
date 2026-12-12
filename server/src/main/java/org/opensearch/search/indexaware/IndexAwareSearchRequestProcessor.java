/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.indexaware;

import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.core.action.ActionListener;
import org.opensearch.plugins.SearchPlugin;
import org.opensearch.search.builder.SearchSourceBuilder;

/**
 * Extension point that lets a plugin change a search request on the coordinating node, knowing the
 * concrete indices the request targets and their mappings.
 * <p>
 * Processors are registered through {@link SearchPlugin#getIndexAwareSearchRequestProcessors()}. Each one
 * runs once per search request, after the request's search pipeline request processors and before the
 * coordinator query rewrite. Whatever a processor produces is therefore rewritten and sent to the shards
 * like a request the caller had written that way.
 * <p>
 * An index-aware processor differs from a search pipeline request processor in two ways:
 * <ul>
 *   <li>it receives an {@link IndexAwareContext}: the concrete local indices the request targets and each
 *       one's metadata and mapping, so that what it does can depend on how each index maps a field;</li>
 *   <li>it is not part of a search pipeline, so it runs whichever pipeline the request uses, including
 *       none ({@code search_pipeline=_none}).</li>
 * </ul>
 * A processor may change any part of the source (the query, {@code size}, aggregations), not only the
 * query.
 * <p>
 * <b>Like a search pipeline.</b> Core does not decide for a processor which kinds of search it acts on,
 * as it does not for a system-generated search processor. A processor runs for the search behind a
 * {@code _delete_by_query}, {@code _update_by_query} or {@code _reindex} job and for a search of a system
 * index like for any other, and decides for itself, as a system-generated processor's factory does, from
 * the context: {@link IndexAwareContext#getParentAction()} (the factory's {@code parent_action}) and the
 * metadata of each target index.
 * <p>
 * <b>By-query and reindex jobs.</b> The documents the search of such a job matches are the documents the
 * job deletes, updates or copies. A processor whose rewrite changes which documents a query matches, and
 * not only how they are scored, must decide what it does for those searches: leave them alone when
 * {@link IndexAwareContext#getParentAction()} names one of those jobs' actions, so that a job acts only on
 * the documents the caller's own query matches, or document that a job acts on the documents its rewrite
 * matches, as {@code _search} does. A rewrite that matches by similarity (for example into a vector query)
 * would otherwise make {@code _delete_by_query} delete documents the caller never selected.
 * <p>
 * <b>Turning a processor off.</b> A plugin that registers a processor should offer its own setting to turn
 * that processor off; core applies no node-wide switch of its own. (System-generated search processor
 * factories are enabled one by one, with {@code cluster.search.enabled_system_generated_factories}.)
 * <p>
 * <b>Searches a processor does not run for.</b>
 * <ul>
 *   <li>A search marked as a sub-search with {@link SubSearchMarker}, so that a search a processor issues
 *       itself is not processed again.</li>
 *   <li>A cross-cluster search: one that targets a remote index, and one a remote coordinating node
 *       forwarded to this cluster. See {@link IndexAwareSearchRequestScope#hasRemoteIndices}.</li>
 *   <li>A search the coordinating node issues as part of a search that has already been processed, such
 *       as the search per group of a collapse with inner hits.</li>
 *   <li>A request without a source, and the creation of a point in time, which runs no query.</li>
 *   <li>A search whose indices resolve to no concrete local index: a wildcard, alias or date-math
 *       expression matching none. {@link IndexAwareContext#getTargetIndices()} is never empty.</li>
 * </ul>
 * <p>
 * <b>Indices that map a field differently.</b> One source is sent to every index the request targets, but
 * a request over an alias, a wildcard or several indices can target indices that map the same field
 * differently, or that do not all have it. The context reports each index separately for that reason. A
 * processor must resolve a source that is correct for every target index: for example by leaving the
 * request alone unless all indices agree, or by producing one clause per group of indices, each limited
 * to its indices with a filter on {@code _index}.
 * <p>
 * <b>Scoping a rewrite by {@code _index}.</b> Such a rewrite must also say what happens for an index it
 * did not scope a clause to. The indices a processor is given are a snapshot, and the search resolves its
 * own indices again from a later cluster state (see {@link IndexAwareContext}): an alias repointed or a
 * wildcard whose matches changed in between leaves the search reaching an index this processor never saw.
 * {@code _index} matches an index's <em>name</em>, not its UUID, so a clause limited to the names of the
 * indices in the snapshot cannot match such an index. If every alternative in the rewrite is limited that
 * way, that index satisfies none of them and answers with nothing at all -- a wrong answer rather than an
 * error. End the rewrite with an alternative for any other index, usually the caller's own query:
 * <pre>{@code
 * bool
 *   should: { filter: terms(_index, <the indices this clause is for>), must: <the rewrite> }
 *   ...
 *   should: { must_not: terms(_index, <every index in the snapshot>), must: <the caller's query> }
 *   minimum_should_match: 1
 * }</pre>
 * That alternative is evaluated on the shard, against the index the search actually reached, so for an
 * index whose <em>name</em> is not in the snapshot, it answers correctly however much the cluster state
 * moved on the way there. It does not cover an index that kept its name: one deleted and recreated under
 * the same name, or one whose mapping simply moved versions, still matches the snapshot's
 * {@code terms(_index, ...)} filter and runs the clause built for that name, which may be stale (see
 * {@link IndexAwareContext}'s own javadoc on this) -- closing that gap needs matching by the index's
 * identity, not only its name, the way a point-in-time search already does.
 * <p>
 * A processor that wants to fail outright for an index it knows nothing about does so the normal way, by
 * failing its listener (see Failures below); scoping that index to {@code match_none} only answers it
 * with zero hits, it does not fail the search.
 * <p>
 * <b>Failures.</b> A processor that throws, or fails its listener, fails the search with that exception,
 * and neither the remaining processors nor the search run. A processor can change what a query means, so
 * running the search without it would answer a different question than the one the index is configured
 * to answer. A processor that would rather degrade than fail -- continue with the request as it was,
 * instead of failing the search, when something it depends on (for example a model lookup) fails -- can
 * call {@code listener.onResponse(source)} with {@code source} exactly as given, unmodified, from that
 * failure's callback. That only works if {@code source} is still unmodified at that point: do any
 * work the degrade decision depends on first, into local state, and change {@code source} itself only
 * once immediately before responding, not speculatively beforehand.
 * <p>
 * <b>Security.</b> Processors run after the node's action filters, which is where a security plugin
 * authorizes a request. A request that was rejected never reaches a processor, and the context holds only
 * the indices the request targets once filters have had their say. A filter may also have added its own
 * restriction to the source (for example a document-level security filter wrapped around the caller's
 * query): that restriction is part of the source a processor receives, so a processor must replace only
 * the clauses it recognizes and keep the rest of the query tree as it found it. Restrictions data nodes
 * apply themselves, such as alias filters, apply to whatever source a processor resolves. Requests a
 * processor issues run in the caller's thread context, with the caller's identity, unless the processor
 * replaces that context. {@link org.opensearch.plugins.FieldFilterProvider}, available from a plugin's
 * own {@code createComponents} through {@code PluginComponentRegistry}, tells a processor which fields the
 * caller may see.
 * <p>
 * A processor also runs for searches of system indices. Core and plugins often issue those from a stashed
 * thread context with system privileges, so requests a processor issues while handling one run with those
 * privileges, and a failure of the processor fails that read. A processor with nothing to do for a system
 * index should leave the search alone when any target index is a system index
 * ({@link org.opensearch.cluster.metadata.IndexMetadata#isSystem()}).
 * <p>
 * <b>No blocking.</b> {@link #process} reports its result through a listener, so a processor that has to
 * wait for something (a sub-search, a call to another service) does so without holding a thread. It must
 * not block the calling thread: that may be a transport thread, or a thread of the search pool that the
 * processor's own sub-search needs.
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public interface IndexAwareSearchRequestProcessor {

    /**
     * Changes the search request's source, or leaves it as it is, and passes the result to
     * {@code listener}.
     * <p>
     * <b>The source.</b> {@code source} is a copy of the request's source made for the processors of
     * this request ({@link SearchSourceBuilder#copyForRewrite}), not the caller's own instance. Setting
     * one of its parts, as in {@code source.query(newQuery)} or {@code source.size(n)}, or appending to
     * one, as in {@code source.sort(...)} or {@code source.indexBoost(...)}, does not affect the
     * {@code SearchRequest} the caller passed in, so a caller that reuses or retries its request sends
     * its original source again. The individual builders the copy refers to (the query and its clauses,
     * aggregations, each sort, and so on) are still the caller's own instances, not copies. Do not modify
     * one of them in place; build a replacement and set it (or, for a list-valued part, append to it with
     * the appropriate method, which appends to the copy's own list, not the caller's). A builder a
     * processor leaves alone stays the same instance, which matters to code that keeps a reference to a
     * builder of the request.
     * <p>
     * <b>The listener.</b> A processor with nothing to wait for calls {@code listener.onResponse} before
     * returning. One that has to wait calls it from the callback of whatever it waited for. The listener
     * must be completed exactly once on every path, including every failure path of anything the
     * processor waits for: a processor that never completes it leaves the search waiting until the search
     * task is cancelled. A second completion is ignored.
     * <p>
     * <b>Thread context.</b> The search continues in the thread context {@code process} was called in,
     * whichever thread and context the listener is completed from.
     *
     * @param source   the search request's source, as left by the request's search pipeline and by any
     *                 processor that ran before this one
     * @param context  the indices the request targets, their metadata and mappings, and request-level
     *                 information
     * @param listener receives the source to continue with: {@code source} itself, changed or not, or a
     *                 different instance; never {@code null}
     */
    void process(SearchSourceBuilder source, IndexAwareContext context, ActionListener<SearchSourceBuilder> listener);

    /**
     * A cheap check, on the source alone, of whether this processor could have anything to do for a
     * request: for example whether the source has a query at all, or contains the kind of clause this
     * processor changes. It is called for every search before anything else is done on behalf of this
     * processor. If no registered processor returns {@code true}, the request is left alone entirely: its
     * indices are not resolved, no mapping is read, and its source is not copied.
     * <p>
     * A processor that can rule out most requests this way should override this method; it is what keeps
     * the cost of the extension point off requests the processor does not apply to.
     *
     * @param source the request's own source, not a copy; it must not be modified
     * @return {@code false} if this processor has nothing to do for the request; {@code true} by default
     */
    default boolean mayApplyTo(SearchSourceBuilder source) {
        return true;
    }

    /**
     * A name for this processor, used in log messages about it.
     *
     * @return the simple name of the implementing class by default. That is empty for a lambda or an
     *         anonymous class, so a processor that should be identifiable in logs overrides this.
     */
    default String getName() {
        return getClass().getSimpleName();
    }
}
