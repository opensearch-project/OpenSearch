/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.indexaware;

import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.Nullable;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.core.tasks.TaskId;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/**
 * What an {@link IndexAwareSearchRequestProcessor} is told about the search request it is processing: the
 * concrete indices the request targets, with their metadata and mappings, plus the request-level facts a
 * processor needs to behave the way the rest of the search does.
 * <p>
 * <b>Local indices only.</b> A search that targets a remote cluster never reaches a processor; see
 * {@link IndexAwareSearchRequestScope#hasRemoteIndices}.
 * <p>
 * <b>Indices can disagree.</b> A request over an alias, a wildcard or a list of indices may target indices
 * that map the same field differently, or that do not all have it. {@link #getTargetIndices()},
 * {@link #getFieldMappings(String)} and {@link #getFieldMapping(String, String)} are per index for that
 * reason: a processor decides per index, and must resolve a source that is correct for every index in the
 * request, not only for the first one it looks at.
 * <p>
 * <b>A snapshot, not a guarantee.</b> Everything here comes from the cluster state read when the
 * processors were dispatched, and nothing holds it still for the rest of the search. It can differ from
 * what the search runs against in three independent ways:
 * <ul>
 *   <li>the coordinating node resolves the request's indices again, from a later cluster state, once the
 *       processors have run and the coordinator rewrite has finished -- except for a point-in-time
 *       search, whose indices are resolved the same way here and at execution, from its own recorded
 *       shards' {@code (name, UUID)} identity rather than by re-reading cluster state, so this one does
 *       not diverge for it;</li>
 *   <li>a data node parses and executes the query against its own {@code MapperService} for that index,
 *       which follows the cluster state that node has applied, not the one read here;</li>
 *   <li>two data nodes apply cluster state independently, so two shards of one search can be on two
 *       mapping versions at once.</li>
 * </ul>
 * Only the first of those is on the coordinating node, so reading one cluster state for the whole search
 * would not make a mapping-dependent rewrite exact; it would only make the coordinator agree with itself.
 * A rewrite is a decision taken on a snapshot, and this extension point is eventually consistent by
 * design. Some mapping parameters a rewrite would key on cannot change at all after the index is created,
 * but most can, with no operator involved: indexing a document with a new field updates the mapping the
 * same way, so even one index's own mapping version, not only its set of indices, can move during the
 * window.
 * <p>
 * What a processor must do about it is bounded. Tolerate its view being a little stale, rather than
 * assuming the index it inspected is the index its query reaches, and prefer a rewrite that degrades
 * sensibly over one that is only correct for exactly the indices in this snapshot. A rewrite scoped by
 * {@code _index} needs explicit care; see
 * {@link IndexAwareSearchRequestProcessor} on scoping a rewrite by {@code _index}.
 * <p>
 * An instance is built for a request and passed to each processor in turn. It is immutable and safe to use
 * from whichever thread a processor continues on.
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public final class IndexAwareContext {

    /** Aliases cannot point to another alias ({@link org.opensearch.index.mapper.FieldAliasMapper#validate}); this is only a guard against malformed input. */
    private static final int MAX_ALIAS_HOPS = 10;

    private final Map<String, IndexMetadata> targetIndices;
    private final Function<IndexMetadata, Map<String, Object>> fieldMappingsLookup;
    private final TaskId searchTaskId;
    private final boolean allowPartialSearchResults;
    private final String parentAction;

    private IndexAwareContext(Builder builder, Function<IndexMetadata, Map<String, Object>> fieldMappingsLookup) {
        // A copy: the context is immutable, whatever its builder's caller does with the map later.
        this.targetIndices = Map.copyOf(builder.targetIndices);
        this.fieldMappingsLookup = fieldMappingsLookup;
        this.searchTaskId = builder.searchTaskId;
        this.allowPartialSearchResults = builder.allowPartialSearchResults;
        this.parentAction = builder.parentAction;
    }

    /**
     * Starts building the context for one request. Core builds it when it runs the processors, and sets
     * every value; a plugin only needs this to test a processor, and sets only the values that test is
     * about.
     *
     * @param targetIndices the concrete local indices the request targets, keyed by index name
     * @return a builder whose other values have the defaults documented on its setters
     */
    public static Builder builder(Map<String, IndexMetadata> targetIndices) {
        return new Builder(targetIndices);
    }

    /**
     * The concrete local indices the request targets, keyed by index name, each with its
     * {@link IndexMetadata} (mapping, settings, aliases) from the cluster state the request was resolved
     * against. Aliases, wildcards, date math and data streams are already resolved, with the request's own
     * indices options, so an index the request is allowed to skip (for example a missing index under
     * {@code ignore_unavailable}) is simply absent.
     * <p>
     * These are the indices the request resolved to when the processors were dispatched, which are not
     * necessarily the ones the search goes on to execute against; see "A snapshot, not a guarantee" on
     * this class.
     *
     * @return an unmodifiable map from index name to index metadata
     */
    public Map<String, IndexMetadata> getTargetIndices() {
        return targetIndices;
    }

    /**
     * The field mappings of one target index: the {@code properties} section of its mapping, as a map from
     * field name to that field's mapping. For example, the mapping of a {@code title} field is
     * {@code getFieldMappings(indexName).get("title")}, and its sub-fields and object properties are nested
     * inside it as they are in the mapping. The rest of the mapping ({@code dynamic}, {@code _meta},
     * {@code dynamic_templates} and so on) is not included; {@link #getTargetIndices()} has the complete
     * mapping in each index's {@link IndexMetadata}.
     * <p>
     * The map comes from the context's field-mappings lookup. During a search, core uses the node-level
     * {@link IndexMappingSourceCache}, so the map is usually parsed once per mapping version rather than once
     * per request, and it is shared with every other request on the node: it is unmodifiable at every
     * level. A context built for a test without a lookup parses through a cache of its own, with the same
     * guarantees.
     * <p>
     * These are all of the index's fields, with no field-level-security reduction: see
     * {@link org.opensearch.plugins.FieldFilterProvider}.
     * <p>
     * <b>A key may contain dots.</b> Where
     * <a href="https://docs.opensearch.org/latest/mappings/mapping-parameters/disable-objects/">{@code disable_objects}</a>
     * is in force, a key is a literal field name rather than one segment of a path. A dotted key is always
     * the former: a level of a mapping either holds object fields, whose keys are single path segments, or
     * literal flat names, so a caller walking this map can read a key that contains a dot as a whole field
     * name. To resolve one field name, call {@link #getFieldMapping(String, String)}, which already accounts
     * for this.
     *
     * @param indexName the name of one of {@link #getTargetIndices()}
     * @return the field mappings, or an empty map if {@code indexName} is not a target index or its mapping
     *         has no fields
     */
    public Map<String, Object> getFieldMappings(String indexName) {
        final IndexMetadata metadata = targetIndices.get(indexName);
        if (metadata == null) {
            return Collections.emptyMap();
        }
        final Map<String, Object> fieldMappings = fieldMappingsLookup.apply(metadata);
        return fieldMappings == null ? Collections.emptyMap() : fieldMappings;
    }

    /**
     * The mapping of one field of one target index, resolved the way a query on that field name is: a
     * dotted path ({@code "user.name"}) walks into the {@code properties} of an object or nested field, or
     * the {@code fields} of a multi-field, and a field alias ({@code "type": "alias"}) is followed to the
     * field its {@code path} names.
     * <p>
     * Where
     * <a href="https://docs.opensearch.org/latest/mappings/mapping-parameters/disable-objects/">{@code disable_objects}</a>
     * is in force, on the mapping root or on an object field, a dotted name is not a path: the whole of it is
     * one field's name. Both are resolved here, in either arrangement, so
     * {@code getFieldMapping(index, "a.b.c")} finds the field whether the mapping holds an object {@code a}
     * holding an object {@code b} holding {@code c}, a flat field literally named {@code a.b.c}, or an object
     * {@code a} with {@code disable_objects} holding a flat field named {@code b.c}. A name resolves to at
     * most one field however it is read, because a mapping cannot define two fields with the same full name
     * ({@link org.opensearch.index.mapper.MappingLookup}).
     * <p>
     * {@link #getFieldMappings(String)} has only the top-level entries of the mapping; this method is the
     * one to call with a field name a caller wrote in a query, which may be dotted or an alias.
     *
     * @param indexName the name of one of {@link #getTargetIndices()}
     * @param fieldName the field name as a caller would write it in a query
     * @return the resolved field's mapping, or an empty map if {@code indexName} is not a target index, or
     *         the path (or the field an alias on that path points to) does not exist
     */
    public Map<String, Object> getFieldMapping(String indexName, String fieldName) {
        return resolveFieldMapping(getFieldMappings(indexName), fieldName, 0);
    }

    private static Map<String, Object> resolveFieldMapping(Map<String, Object> topLevelFields, String fieldName, int aliasHops) {
        if (aliasHops > MAX_ALIAS_HOPS) {
            return Collections.emptyMap();
        }
        final Map<String, Object> fieldMapping = findField(topLevelFields, fieldName);
        if (fieldMapping == null) {
            return Collections.emptyMap();
        }
        if ("alias".equals(fieldMapping.get("type")) && fieldMapping.get("path") instanceof String path) {
            return resolveFieldMapping(topLevelFields, path, aliasHops + 1);
        }
        return fieldMapping;
    }

    /**
     * Finds the field {@code path} names among {@code siblings}, the fields of one level of the mapping.
     * <p>
     * A key of {@code siblings} is one segment of a path, unless {@code disable_objects} made it a literal
     * field name holding dots of its own, and the mapping does not say which at this level: the root's flag
     * is not part of the field mappings at all, and an object's is in its own mapping rather than in its
     * children's. So every key that is a prefix of {@code path} is tried until the rest of the path resolves
     * below one. At most one of them can resolve it, because a mapping cannot define two fields with the
     * same full name.
     *
     * @return the field's mapping, or {@code null} if {@code path} names no field below {@code siblings}
     */
    private static Map<String, Object> findField(Map<String, Object> siblings, String path) {
        if (siblings == null || siblings.isEmpty() || path.isEmpty()) {
            return null;
        }
        for (int end = path.length(); end > 0; end = path.lastIndexOf('.', end - 1)) {
            final Map<String, Object> candidate = asStringObjectMap(siblings.get(path.substring(0, end)));
            if (candidate == null) {
                continue;
            }
            if (end == path.length()) {
                return candidate;
            }
            final String rest = path.substring(end + 1);
            // An object or nested field nests its sub-fields under "properties"; a multi-field (for
            // example "title.keyword" on a text field) nests them under "fields".
            Map<String, Object> below = findField(asStringObjectMap(candidate.get("properties")), rest);
            if (below == null) {
                below = findField(asStringObjectMap(candidate.get("fields")), rest);
            }
            if (below != null) {
                return below;
            }
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asStringObjectMap(Object value) {
        return value instanceof Map<?, ?> ? (Map<String, Object>) value : null;
    }

    /**
     * Whether the request accepts partial results ({@code allow_partial_search_results}), with the
     * cluster default applied if the request does not say.
     * <p>
     * A processor that cannot do its work for some of the target indices, for example because a resource
     * one index's field depends on is unavailable, should treat that the way the search treats a failing
     * shard. If this returns {@code false}, fail the request by failing the listener. If it returns
     * {@code true}, the processor may instead leave that index's part of the query unchanged and let the
     * rest of the request proceed.
     *
     * @return {@code true} if the request accepts partial results
     */
    public boolean allowPartialSearchResults() {
        return allowPartialSearchResults;
    }

    /**
     * The id of the search task the processor is running for. A processor that issues requests of its own
     * (a sub-search, a get, a call to another service) should set it as their parent task with
     * {@code request.setParentTask(...)}: cancelling the search then cancels them too, and their resource
     * usage is attributed to the search that caused it.
     *
     * @return the search's task id, or {@link TaskId#EMPTY_TASK_ID} if the search has no task
     */
    public TaskId getSearchTaskId() {
        return searchTaskId;
    }

    /**
     * The action of the task that issued this search, if any: the same value a system-generated search
     * processor factory receives as {@code ProcessorGenerationContext#parentAction()}. For example, the
     * search behind a {@code _delete_by_query}, {@code _update_by_query} or {@code _reindex} job has the
     * job's action ({@link org.opensearch.index.reindex.DeleteByQueryAction#NAME},
     * {@link org.opensearch.index.reindex.UpdateByQueryAction#NAME} or
     * {@link org.opensearch.index.reindex.ReindexAction#NAME}), also for each slice of a sliced job.
     * <p>
     * Processors run for those searches like for any other, as search pipelines do, so the job acts on the
     * documents a {@code _search} with the same query returns. A processor whose rewrite matches by
     * similarity rather than by an exact condition may prefer to leave such a search alone, so that the job
     * acts only on the documents the caller's own query matches. Similarly, a processor that should not act
     * on system indices can check {@link IndexMetadata#isSystem()} in {@link #getTargetIndices()}.
     *
     * @return the parent task's action, or {@code null} if the search has no parent task, its parent runs
     *         on another node, or its parent is no longer registered
     */
    @Nullable
    public String getParentAction() {
        return parentAction;
    }

    /**
     * Builds an {@link IndexAwareContext}. Obtain one with {@link IndexAwareContext#builder}.
     *
     * @opensearch.experimental
     */
    @ExperimentalApi
    public static final class Builder {
        private final Map<String, IndexMetadata> targetIndices;
        private Function<IndexMetadata, Map<String, Object>> fieldMappingsLookup;
        private TaskId searchTaskId = TaskId.EMPTY_TASK_ID;
        private boolean allowPartialSearchResults = true;
        private String parentAction;

        private Builder(Map<String, IndexMetadata> targetIndices) {
            this.targetIndices = Objects.requireNonNull(targetIndices, "targetIndices");
        }

        /**
         * @param fieldMappingsLookup returns the field mappings of an index, as
         *                            {@link IndexAwareContext#getFieldMappings(String)} documents them. Core
         *                            passes the lookup of the node's {@link IndexMappingSourceCache}, which
         *                            parses each mapping version once for every request. Defaults to the
         *                            lookup of a cache of this context's own, so a test gets the same parsing
         *                            without sharing it with other contexts.
         * @return this builder
         */
        public Builder fieldMappingsLookup(Function<IndexMetadata, Map<String, Object>> fieldMappingsLookup) {
            this.fieldMappingsLookup = Objects.requireNonNull(fieldMappingsLookup, "fieldMappingsLookup");
            return this;
        }

        /**
         * @param searchTaskId the search's task id; defaults to {@link TaskId#EMPTY_TASK_ID}
         * @return this builder
         */
        public Builder searchTaskId(TaskId searchTaskId) {
            this.searchTaskId = Objects.requireNonNull(searchTaskId, "searchTaskId");
            return this;
        }

        /**
         * @param allowPartialSearchResults whether the request accepts partial results, with the cluster
         *                                  default already applied; defaults to {@code true}, the default of
         *                                  {@code search.default_allow_partial_results}
         * @return this builder
         */
        public Builder allowPartialSearchResults(boolean allowPartialSearchResults) {
            this.allowPartialSearchResults = allowPartialSearchResults;
            return this;
        }

        /**
         * @param parentAction the action of the task that issued the search; defaults to {@code null}, a
         *                     search without a parent task
         * @return this builder
         */
        public Builder parentAction(@Nullable String parentAction) {
            this.parentAction = parentAction;
            return this;
        }

        /** @return the context; each call returns a new context, with a cache of its own if no lookup was set */
        public IndexAwareContext build() {
            return new IndexAwareContext(
                this,
                fieldMappingsLookup != null ? fieldMappingsLookup : new IndexMappingSourceCache()::getFieldMappings
            );
        }
    }
}
