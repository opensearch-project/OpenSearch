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
 *     http://www.apache.org/licenses/LICENSE-2.0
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

import org.opensearch.common.regex.Regex;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

import static java.util.Collections.emptyList;
import static java.util.Collections.singletonList;

public class FieldTypeLookupTests extends OpenSearchTestCase {

    public void testEmpty() {
        FieldTypeLookup lookup = new FieldTypeLookup();
        assertNull(lookup.get("foo"));
        Collection<String> names = lookup.simpleMatchToFullName("foo");
        assertNotNull(names);
        assertTrue(names.isEmpty());
        Iterator<MappedFieldType> itr = lookup.iterator();
        assertNotNull(itr);
        assertFalse(itr.hasNext());
    }

    public void testAddNewField() {
        MockFieldMapper f = new MockFieldMapper("foo");
        FieldTypeLookup lookup = new FieldTypeLookup(Collections.singletonList(f), emptyList());
        assertNull(lookup.get("bar"));
        assertEquals(f.fieldType(), lookup.get("foo"));
        assertEquals(1, size(lookup.iterator()));
    }

    public void testAddFieldAlias() {
        MockFieldMapper field = new MockFieldMapper("foo");
        FieldAliasMapper alias = new FieldAliasMapper("alias", "alias", "foo");

        FieldTypeLookup lookup = new FieldTypeLookup(Collections.singletonList(field), Collections.singletonList(alias));

        MappedFieldType aliasType = lookup.get("alias");
        assertEquals(field.fieldType(), aliasType);
    }

    public void testSimpleMatchToFullName() {
        MockFieldMapper field1 = new MockFieldMapper("foo");
        MockFieldMapper field2 = new MockFieldMapper("bar");

        FieldAliasMapper alias1 = new FieldAliasMapper("food", "food", "foo");
        FieldAliasMapper alias2 = new FieldAliasMapper("barometer", "barometer", "bar");

        FieldTypeLookup lookup = new FieldTypeLookup(Arrays.asList(field1, field2), Arrays.asList(alias1, alias2));

        Collection<String> names = lookup.simpleMatchToFullName("b*");

        assertFalse(names.contains("foo"));
        assertFalse(names.contains("food"));

        assertTrue(names.contains("bar"));
        assertTrue(names.contains("barometer"));
    }

    public void testSimpleMatchToFullNameWithPrefixPattern() {
        List<FieldMapper> fieldMappers = Arrays.asList(
            new MockFieldMapper("fo"),
            new MockFieldMapper("foo"),
            new MockFieldMapper("foo.bar"),
            new MockFieldMapper("foo.bar.baz"),
            new MockFieldMapper("foo/bar")
        );
        FieldAliasMapper alias = new FieldAliasMapper("foo.alias", "foo.alias", "foo");

        FieldTypeLookup lookup = new FieldTypeLookup(fieldMappers, singletonList(alias));

        assertEquals(Set.of("foo.alias", "foo.bar", "foo.bar.baz"), lookup.simpleMatchToFullName("foo.*"));
        assertEquals(Set.of("foo.alias", "foo.bar", "foo.bar.baz"), lookup.simpleMatchToFullName("foo.**"));
        assertEquals(Set.of("foo", "foo.alias", "foo.bar", "foo.bar.baz", "foo/bar"), lookup.simpleMatchToFullName("foo*"));
        assertEquals(Set.of("fo", "foo", "foo.alias", "foo.bar", "foo.bar.baz", "foo/bar"), lookup.simpleMatchToFullName("*"));
        assertEquals(Set.of(), lookup.simpleMatchToFullName("bar*"));
        assertEquals(Set.of("foo.bar", "foo.bar.baz", "foo/bar"), lookup.simpleMatchToFullName("foo*bar*"));
        assertEquals(Set.of(), lookup.simpleMatchToFullName(null));
    }

    public void testSimpleMatchToFullNameMatchesFullScan() {
        Mapper.BuilderContext context = new Mapper.BuilderContext(MockFieldMapper.DEFAULT_SETTINGS, new ContentPath());
        List<FieldMapper> fieldMappers = new ArrayList<>();
        for (int i = randomIntBetween(0, 50); i > 0; i--) {
            fieldMappers.add(new MockFieldMapper(randomFieldName()));
        }
        fieldMappers.add(new FlatObjectFieldMapper.Builder(randomFieldName()).build(context));
        List<FieldAliasMapper> aliasMappers = new ArrayList<>();
        for (int i = randomIntBetween(0, 10); i > 0; i--) {
            String aliasName = randomFieldName();
            aliasMappers.add(new FieldAliasMapper(aliasName, aliasName, randomFieldName()));
        }

        FieldTypeLookup lookup = new FieldTypeLookup(fieldMappers, aliasMappers);

        for (int i = 0; i < 100; i++) {
            String pattern = randomPattern();
            assertEquals(pattern, fullScan(lookup, aliasMappers, pattern), lookup.simpleMatchToFullName(pattern));
        }
    }

    private static String randomFieldName() {
        StringBuilder name = new StringBuilder();
        for (int i = randomIntBetween(1, 4); i > 0; i--) {
            name.append(randomFrom('a', 'b', '.', Character.MAX_VALUE));
        }
        return name.toString();
    }

    private static String randomPattern() {
        switch (randomIntBetween(0, 4)) {
            case 0:
                return "*";
            case 1:
                return randomFieldName();
            case 2:
                return "*" + randomFieldName();
            case 3:
                return randomFieldName() + "*" + randomFieldName();
            default:
                return randomFieldName() + "*";
        }
    }

    /**
     * Reference implementation that matches the pattern against every field and alias name.
     */
    private static Set<String> fullScan(FieldTypeLookup lookup, Collection<FieldAliasMapper> aliasMappers, String pattern) {
        Set<String> fields = new HashSet<>();
        for (MappedFieldType fieldType : lookup) {
            if (Regex.simpleMatch(pattern, fieldType.name())) {
                fields.add(fieldType.name());
            }
        }
        for (FieldAliasMapper aliasMapper : aliasMappers) {
            if (Regex.simpleMatch(pattern, aliasMapper.name())) {
                fields.add(aliasMapper.name());
            }
        }
        return fields;
    }

    public void testSourcePathWithMultiFields() {
        Mapper.BuilderContext context = new Mapper.BuilderContext(MockFieldMapper.DEFAULT_SETTINGS, new ContentPath());

        MockFieldMapper field = new MockFieldMapper.Builder("field").addMultiField(new MockFieldMapper.Builder("field.subfield1"))
            .addMultiField(new MockFieldMapper.Builder("field.subfield2"))
            .build(context);

        FieldTypeLookup lookup = new FieldTypeLookup(singletonList(field), emptyList());

        assertEquals(Set.of("field"), lookup.sourcePaths("field"));
        assertEquals(Set.of("field"), lookup.sourcePaths("field.subfield1"));
        assertEquals(Set.of("field"), lookup.sourcePaths("field.subfield2"));
    }

    public void testSourcePathsWithCopyTo() {
        Mapper.BuilderContext context = new Mapper.BuilderContext(MockFieldMapper.DEFAULT_SETTINGS, new ContentPath());

        MockFieldMapper field = new MockFieldMapper.Builder("field").addMultiField(new MockFieldMapper.Builder("field.subfield1"))
            .build(context);

        MockFieldMapper otherField = new MockFieldMapper.Builder("other_field").copyTo("field").build(context);

        FieldTypeLookup lookup = new FieldTypeLookup(Arrays.asList(field, otherField), emptyList());

        assertEquals(Set.of("other_field", "field"), lookup.sourcePaths("field"));
        assertEquals(Set.of("other_field", "field"), lookup.sourcePaths("field.subfield1"));
    }

    public void testIteratorImmutable() {
        MockFieldMapper f1 = new MockFieldMapper("foo");
        FieldTypeLookup lookup = new FieldTypeLookup(Collections.singletonList(f1), emptyList());

        try {
            Iterator<MappedFieldType> itr = lookup.iterator();
            assertTrue(itr.hasNext());
            assertEquals(f1.fieldType(), itr.next());
            itr.remove();
            fail("remove should have failed");
        } catch (UnsupportedOperationException e) {
            // expected
        }
    }

    private int size(Iterator<MappedFieldType> iterator) {
        if (iterator == null) {
            throw new NullPointerException("iterator");
        }
        int count = 0;
        while (iterator.hasNext()) {
            count++;
            iterator.next();
        }
        return count;
    }
}
