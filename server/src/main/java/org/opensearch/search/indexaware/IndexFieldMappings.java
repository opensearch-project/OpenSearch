/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.indexaware;

import org.opensearch.common.annotation.ExperimentalApi;

import java.util.Collections;
import java.util.Map;

/**
 * The part of one index's mapping an {@link IndexAwareSearchRequestProcessor} reads: its field definitions,
 * plus the one thing outside them that decides how a field name resolves against those definitions.
 * <p>
 * A mapping's {@code properties} section alone is not enough to resolve a dotted field name. With
 * <a href="https://docs.opensearch.org/latest/mappings/mapping-parameters/disable-objects/">{@code disable_objects}</a>,
 * a key in {@code properties} is a literal field name that may itself contain dots
 * ({@code "a.b.c": {"type": "keyword"}} is one flat field named {@code a.b.c}, not an object {@code a}
 * holding an object {@code b} holding {@code c}). On an object or nested field, {@code disable_objects} sits
 * in that field's own mapping, inside {@code properties}. On the mapping root it is a sibling of
 * {@code properties}, so {@link #objectsDisabled()} carries it: without it, a caller walking
 * {@link #fieldMappings()} cannot tell a literal {@code "a.b.c"} field from an object path.
 *
 * @param fieldMappings  the {@code properties} section of the index's mapping, as a map from field name to
 *                       that field's mapping; empty if the index has no mapping or its mapping has no fields
 * @param objectsDisabled whether the mapping root sets {@code disable_objects} to {@code true}, making the
 *                       keys of {@code fieldMappings} literal, possibly dotted, field names
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public record IndexFieldMappings(Map<String, Object> fieldMappings, boolean objectsDisabled) {

    /** An index with no mapping, or whose mapping has no fields. */
    public static final IndexFieldMappings EMPTY = new IndexFieldMappings(Collections.emptyMap(), false);

    public IndexFieldMappings {
        fieldMappings = fieldMappings == null ? Collections.emptyMap() : fieldMappings;
    }
}
