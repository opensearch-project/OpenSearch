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

package org.opensearch.index.mapper;

import org.opensearch.common.annotation.InternalApi;
import org.opensearch.common.collect.Iterators;
import org.opensearch.common.regex.Regex;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;

/**
 * An immutable container for looking up {@link MappedFieldType}s by their name.
 *
 * @opensearch.internal
 */
@InternalApi
class FieldTypeLookup implements Iterable<MappedFieldType> {

    private final Map<String, MappedFieldType> fullNameToFieldType = new HashMap<>();
    private final Map<String, String> aliasToConcreteName = new HashMap<>();

    /**
     * A map from field name to all fields whose content has been copied into it
     * through copy_to. A field only be present in the map if some other field
     * has listed it as a target of copy_to.
     * <p>
     * For convenience, the set of copied fields includes the field itself.
     */
    private final Map<String, Set<String>> fieldToCopiedFields = new HashMap<>();
    private final DynamicKeyFieldTypeLookup dynamicKeyLookup;

    private final DynamicPropertyFieldTypeResolver dynamicPropertyFieldTypes;

    /**
     * Every name {@link #simpleMatchToFullName} can return, sorted and without duplicates. Built once, in O(N log N), on
     * the first prefix lookup; later prefix lookups cost O(log N + matches). This lookup is immutable and replaced on
     * every mapping update, so the array cannot go stale.
     */
    private volatile String[] sortedMatchableNames;

    FieldTypeLookup() {
        this(Collections.emptyList(), Collections.emptyList());
    }

    FieldTypeLookup(Collection<FieldMapper> fieldMappers, Collection<FieldAliasMapper> fieldAliasMappers) {
        this(fieldMappers, fieldAliasMappers, null);
    }

    FieldTypeLookup(
        Collection<FieldMapper> fieldMappers,
        Collection<FieldAliasMapper> fieldAliasMappers,
        DynamicPropertyFieldTypeResolver dynamicPropertyFieldTypes
    ) {
        Map<String, DynamicKeyFieldMapper> dynamicKeyMappers = new HashMap<>();

        for (FieldMapper fieldMapper : fieldMappers) {
            String fieldName = fieldMapper.name();
            MappedFieldType fieldType = fieldMapper.fieldType();
            fullNameToFieldType.put(fieldType.name(), fieldType);
            if (fieldMapper instanceof DynamicKeyFieldMapper) {
                dynamicKeyMappers.put(fieldName, (DynamicKeyFieldMapper) fieldMapper);
            }

            for (String targetField : fieldMapper.copyTo().copyToFields()) {
                Set<String> sourcePath = fieldToCopiedFields.get(targetField);
                if (sourcePath == null) {
                    Set<String> copiedFields = new HashSet<>();
                    copiedFields.add(targetField);
                    fieldToCopiedFields.put(targetField, copiedFields);
                }
                fieldToCopiedFields.get(targetField).add(fieldName);
            }
        }

        for (FieldAliasMapper fieldAliasMapper : fieldAliasMappers) {
            String aliasName = fieldAliasMapper.name();
            String path = fieldAliasMapper.path();
            aliasToConcreteName.put(aliasName, path);
        }

        this.dynamicKeyLookup = new DynamicKeyFieldTypeLookup(dynamicKeyMappers, aliasToConcreteName);
        this.dynamicPropertyFieldTypes = dynamicPropertyFieldTypes;
    }

    /**
     * Returns the mapped field type for the given field name.
     */
    public MappedFieldType get(String field) {
        String concreteField = aliasToConcreteName.getOrDefault(field, field);
        MappedFieldType fieldType = fullNameToFieldType.get(concreteField);
        if (fieldType != null) {
            return fieldType;
        }

        // If the mapping contains fields that support dynamic sub-key lookup, check
        // if this could correspond to a keyed field of the form 'path_to_field.path_to_key'.
        fieldType = dynamicKeyLookup.get(field);
        if (fieldType != null) {
            return fieldType;
        }

        if (dynamicPropertyFieldTypes != null) {
            return dynamicPropertyFieldTypes.resolve(field);
        }
        return null;
    }

    /**
     * Returns a list of the full names of a simple match regex like pattern against full name and index name.
     */
    public Set<String> simpleMatchToFullName(String pattern) {
        String prefix = literalPrefix(pattern);
        if (prefix != null) {
            return prefixMatchToFullName(prefix);
        }
        Set<String> fields = new HashSet<>();
        for (MappedFieldType fieldType : this) {
            if (Regex.simpleMatch(pattern, fieldType.name())) {
                fields.add(fieldType.name());
            }
        }
        for (String aliasName : aliasToConcreteName.keySet()) {
            if (Regex.simpleMatch(pattern, aliasName)) {
                fields.add(aliasName);
            }
        }
        return fields;
    }

    /**
     * Returns the literal prefix of a pattern whose only wildcards are trailing, such as {@code foo.*} or {@code foo.**}, or
     * null for any other pattern.
     */
    private static String literalPrefix(String pattern) {
        if (pattern == null) {
            return null;
        }
        int end = pattern.length();
        while (end > 0 && pattern.charAt(end - 1) == '*') {
            end--;
        }
        return end < pattern.length() && pattern.indexOf('*') == end ? pattern.substring(0, end) : null;
    }

    /**
     * Returns the names starting with {@code prefix}, which form one contiguous range of the sorted names.
     */
    private Set<String> prefixMatchToFullName(String prefix) {
        String[] names = sortedMatchableNames();
        int from = insertionPoint(names, prefix);
        String upperBound = prefixUpperBound(prefix);
        int to = upperBound == null ? names.length : insertionPoint(names, upperBound);
        return new HashSet<>(Arrays.asList(names).subList(from, to));
    }

    private String[] sortedMatchableNames() {
        String[] names = sortedMatchableNames;
        // No lock: threads that make the first prefix lookup at the same time may each build the array, which is cheap
        // and gives the same result.
        if (names == null) {
            Set<String> allNames = new HashSet<>(aliasToConcreteName.keySet());
            for (MappedFieldType fieldType : this) {
                allNames.add(fieldType.name());
            }
            names = allNames.toArray(new String[0]);
            Arrays.sort(names);
            sortedMatchableNames = names;
        }
        return names;
    }

    private static int insertionPoint(String[] sortedNames, String key) {
        int searchResult = Arrays.binarySearch(sortedNames, key);
        return searchResult >= 0 ? searchResult : -searchResult - 1;
    }

    /**
     * Returns the smallest string that sorts after every string starting with {@code prefix}, or null if none exists.
     */
    private static String prefixUpperBound(String prefix) {
        for (int i = prefix.length() - 1; i >= 0; i--) {
            char c = prefix.charAt(i);
            if (c != Character.MAX_VALUE) {
                return prefix.substring(0, i) + (char) (c + 1);
            }
        }
        return null;
    }

    /**
     * Given a concrete field name, return its paths in the _source.
     * <p>
     * For most fields, the source path is the same as the field itself. However
     * there are cases where a field's values are found elsewhere in the _source:
     *   - For a multi-field, the source path is the parent field.
     *   - One field's content could have been copied to another through copy_to.
     *
     * @param field The field for which to look up the _source path. Note that the field
     *              should be a concrete field and *not* an alias.
     * @return A set of paths in the _source that contain the field's values.
     */
    public Set<String> sourcePaths(String field) {
        String resolvedField = field;
        int lastDotIndex = field.lastIndexOf('.');
        if (lastDotIndex > 0) {
            String parentField = field.substring(0, lastDotIndex);
            if (fullNameToFieldType.containsKey(parentField)) {
                resolvedField = parentField;
            }
        }

        return fieldToCopiedFields.containsKey(resolvedField) ? fieldToCopiedFields.get(resolvedField) : Set.of(resolvedField);
    }

    @Override
    public Iterator<MappedFieldType> iterator() {
        Iterator<MappedFieldType> concreteFieldTypes = fullNameToFieldType.values().iterator();
        Iterator<MappedFieldType> keyedFieldTypes = dynamicKeyLookup.fieldTypes();
        return Iterators.concat(concreteFieldTypes, keyedFieldTypes);
    }
}
