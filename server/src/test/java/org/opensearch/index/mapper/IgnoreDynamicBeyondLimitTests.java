/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.mapper;

import org.apache.lucene.index.IndexableField;
import org.opensearch.common.compress.CompressedXContent;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.Set;
import java.util.TreeSet;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Tests for {@link MapperService#INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING}: what the document parser does with a new
 * field that does not fit within {@link MapperService#INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING}.
 */
public class IgnoreDynamicBeyondLimitTests extends MapperServiceTestCase {

    private static Settings settings(long limit, boolean ignoreDynamicBeyondLimit) {
        return Settings.builder()
            .put(MapperService.INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), limit)
            .put(MapperService.INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.getKey(), ignoreDynamicBeyondLimit)
            .build();
    }

    private DocumentMapper mapperWithLimit(long limit) throws IOException {
        return createDocumentMapper(settings(limit, true), mapping(b -> {}));
    }

    private static Set<String> ignoredFields(ParsedDocument doc) {
        Set<String> ignored = new TreeSet<>();
        for (IndexableField field : doc.rootDoc().getFields(IgnoredFieldMapper.NAME)) {
            ignored.add(field.stringValue());
        }
        return ignored;
    }

    private static void assertNotIndexed(ParsedDocument doc, String... fields) {
        for (String field : fields) {
            assertEquals("field [" + field + "] must not be indexed", 0, doc.rootDoc().getFields(field).length);
        }
    }

    public void testSettingIsOffByDefault() throws IOException {
        MapperService mapperService = createMapperService(
            Settings.builder().put(MapperService.INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), 1).build(),
            mapping(b -> {})
        );
        assertFalse(mapperService.getIndexSettings().isMappingIgnoreDynamicBeyondLimit());

        // the parser builds every new field, and the merge of the update is what fails
        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.field("a", 1).field("b", 2)));
        Mapping update = doc.dynamicMappingsUpdate();
        assertNotNull(update);
        assertNotNull(update.root().getMapper("a"));
        assertNotNull(update.root().getMapper("b"));
        assertThat(ignoredFields(doc), empty());

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> mapperService.merge(
                MapperService.SINGLE_MAPPING_NAME,
                new CompressedXContent(update.toString()),
                MapperService.MergeReason.MAPPING_UPDATE
            )
        );
        assertThat(e.getMessage(), containsString("Limit of total fields [1] has been exceeded"));
    }

    public void testFieldsBeyondLimitAreIgnored() throws IOException {
        MapperService mapperService = createMapperService(settings(1, true), mapping(b -> {}));

        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.field("a", 1).field("b", 2).field("c", 3)));
        Mapping update = doc.dynamicMappingsUpdate();
        assertNotNull(update);
        assertThat(update.root().getMapper("a"), instanceOf(NumberFieldMapper.class));
        assertNull(update.root().getMapper("b"));
        assertNull(update.root().getMapper("c"));

        assertEquals(Set.of("b", "c"), ignoredFields(doc));
        assertTrue(doc.rootDoc().getFields("a").length > 0);
        assertNotIndexed(doc, "b", "c");

        // what the parser asks for fits within the limit
        mapperService.merge(
            MapperService.SINGLE_MAPPING_NAME,
            new CompressedXContent(update.toString()),
            MapperService.MergeReason.MAPPING_UPDATE
        );
    }

    public void testMappedFieldsAreNotAffectedWhenTheMappingIsFull() throws IOException {
        DocumentMapper mapper = createDocumentMapper(settings(1, true), mapping(b -> b.startObject("a").field("type", "long").endObject()));

        ParsedDocument doc = mapper.parse(source(b -> b.field("a", 1).field("b", 2)));
        assertNull(doc.dynamicMappingsUpdate());
        assertTrue(doc.rootDoc().getFields("a").length > 0);
        assertEquals(Set.of("b"), ignoredFields(doc));
        assertNotIndexed(doc, "b");

        doc = mapper.parse(source(b -> b.field("a", 1)));
        assertNull(doc.dynamicMappingsUpdate());
        assertThat(ignoredFields(doc), empty());
    }

    public void testFieldIsAdmittedWithAllItsSubFieldsOrNotAtAll() throws IOException {
        // a string is mapped as a text field with a keyword sub-field, which counts as two
        ParsedDocument doc = mapperWithLimit(1).parse(source(b -> b.field("s", "some text")));
        assertNull(doc.dynamicMappingsUpdate());
        assertEquals(Set.of("s"), ignoredFields(doc));
        assertNotIndexed(doc, "s", "s.keyword");

        doc = mapperWithLimit(2).parse(source(b -> b.field("s", "some text")));
        assertNotNull(doc.dynamicMappingsUpdate());
        assertThat(doc.dynamicMappingsUpdate().root().getMapper("s"), instanceOf(TextFieldMapper.class));
        assertThat(ignoredFields(doc), empty());
    }

    public void testSmallerFieldCanUseTheRoomThatALargerOneCouldNot() throws IOException {
        ParsedDocument doc = mapperWithLimit(1).parse(source(b -> b.field("s", "some text").field("n", 1)));
        Mapping update = doc.dynamicMappingsUpdate();
        assertNotNull(update);
        assertNull(update.root().getMapper("s"));
        assertThat(update.root().getMapper("n"), instanceOf(NumberFieldMapper.class));
        assertEquals(Set.of("s"), ignoredFields(doc));
    }

    public void testDynamicTemplateWithSubFieldsCountsEveryField() throws IOException {
        XContentBuilder mapping = topMapping(b -> {
            b.startArray("dynamic_templates");
            {
                b.startObject();
                {
                    b.startObject("longs");
                    {
                        b.field("match_mapping_type", "long");
                        b.startObject("mapping");
                        {
                            b.field("type", "long");
                            b.startObject("fields");
                            {
                                b.startObject("as_keyword").field("type", "keyword").endObject();
                                b.startObject("as_text").field("type", "text").endObject();
                            }
                            b.endObject();
                        }
                        b.endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endArray();
        });

        ParsedDocument doc = createDocumentMapper(settings(2, true), mapping).parse(source(b -> b.field("n", 1)));
        assertNull(doc.dynamicMappingsUpdate());
        assertEquals(Set.of("n"), ignoredFields(doc));

        doc = createDocumentMapper(settings(3, true), mapping).parse(source(b -> b.field("n", 1)));
        assertNotNull(doc.dynamicMappingsUpdate());
        assertThat(ignoredFields(doc), empty());
    }

    public void testObjectThatDoesNotFitIsIgnoredWithItsContent() throws IOException {
        ParsedDocument doc = mapperWithLimit(1).parse(source(b -> {
            b.field("a", 1);
            b.startObject("o").field("p", 1).startObject("q").field("r", 2).endObject().endObject();
            b.field("z", 3);
        }));
        Mapping update = doc.dynamicMappingsUpdate();
        assertNotNull(update);
        assertNotNull(update.root().getMapper("a"));
        assertNull(update.root().getMapper("o"));

        // only the object itself is reported, and parsing carries on after it
        assertEquals(Set.of("o", "z"), ignoredFields(doc));
        assertNotIndexed(doc, "o.p", "o.q.r", "z");
    }

    public void testObjectFitsButNotAllOfItsFields() throws IOException {
        ParsedDocument doc = mapperWithLimit(2).parse(source(b -> b.startObject("o").field("p", 1).field("q", 2).endObject()));
        Mapping update = doc.dynamicMappingsUpdate();
        assertNotNull(update);
        ObjectMapper object = (ObjectMapper) update.root().getMapper("o");
        assertNotNull(object);
        assertNotNull(object.getMapper("p"));
        assertNull(object.getMapper("q"));

        assertEquals(Set.of("o.q"), ignoredFields(doc));
        assertTrue(doc.rootDoc().getFields("o.p").length > 0);
        assertNotIndexed(doc, "o.q");
    }

    public void testDottedNameWhoseParentDoesNotFit() throws IOException {
        ParsedDocument doc = mapperWithLimit(1).parse(source(b -> b.field("a", 1).field("x.y.z", 2).field("x.w", 3)));
        Mapping update = doc.dynamicMappingsUpdate();
        assertNotNull(update);
        assertNotNull(update.root().getMapper("a"));
        assertNull(update.root().getMapper("x"));

        assertEquals(Set.of("x"), ignoredFields(doc));
        assertNotIndexed(doc, "x.y.z", "x.w", "z", "w");
    }

    public void testDottedNameWhoseParentsFitButTheFieldDoesNot() throws IOException {
        ParsedDocument doc = mapperWithLimit(2).parse(source(b -> b.field("x.y.z", 2)));
        Mapping update = doc.dynamicMappingsUpdate();
        assertNotNull(update);
        ObjectMapper x = (ObjectMapper) update.root().getMapper("x");
        assertNotNull(x);
        ObjectMapper y = (ObjectMapper) x.getMapper("y");
        assertNotNull(y);
        assertNull(y.getMapper("z"));

        assertEquals(Set.of("x.y.z"), ignoredFields(doc));
        assertNotIndexed(doc, "x.y.z");
    }

    public void testFieldRepeatedInOneDocumentIsCountedOnce() throws IOException {
        ParsedDocument doc = mapperWithLimit(1).parse(source(b -> b.array("n", 1, 2, 3)));
        assertNotNull(doc.dynamicMappingsUpdate());
        assertNotNull(doc.dynamicMappingsUpdate().root().getMapper("n"));
        assertThat(ignoredFields(doc), empty());

        doc = mapperWithLimit(2).parse(source(b -> {
            b.startArray("o");
            b.startObject().field("p", 1).endObject();
            b.startObject().field("p", 2).endObject();
            b.endArray();
        }));
        assertNotNull(doc.dynamicMappingsUpdate());
        assertNotNull(((ObjectMapper) doc.dynamicMappingsUpdate().root().getMapper("o")).getMapper("p"));
        assertThat(ignoredFields(doc), empty());
    }

    public void testPathIgnoredOnceStaysIgnoredForTheRestOfTheDocument() throws IOException {
        // the text value needs two fields and does not fit. The number after it would fit, but must not be mapped: the
        // field would then have a type that its own first value cannot be indexed as.
        ParsedDocument doc = mapperWithLimit(1).parse(source(b -> b.startArray("v").value("some text").value(5).endArray()));
        assertNull(doc.dynamicMappingsUpdate());
        assertEquals(Set.of("v"), ignoredFields(doc));
        assertNotIndexed(doc, "v");

        doc = mapperWithLimit(1).parse(source(b -> {
            b.startArray("o");
            b.startObject().startObject("p").field("q", 1).endObject().endObject();
            b.startObject().field("p", 2).endObject();
            b.endArray();
        }));
        // [o] takes the only slot, so [o.p] is ignored as an object and stays ignored as a number
        assertNotNull(doc.dynamicMappingsUpdate());
        assertNull(((ObjectMapper) doc.dynamicMappingsUpdate().root().getMapper("o")).getMapper("p"));
        assertEquals(Set.of("o.p"), ignoredFields(doc));
    }

    public void testDynamicStrictStillRejects() throws IOException {
        DocumentMapper mapper = createDocumentMapper(settings(1, true), topMapping(b -> b.field("dynamic", "strict")));
        StrictDynamicMappingException e = expectThrows(
            StrictDynamicMappingException.class,
            () -> mapper.parse(source(b -> b.field("a", 1)))
        );
        assertThat(e.getMessage(), containsString("dynamic introduction of [a] within [_doc] is not allowed"));
    }

    public void testDynamicFalseStillSkipsWithoutReporting() throws IOException {
        DocumentMapper mapper = createDocumentMapper(settings(1, true), topMapping(b -> b.field("dynamic", "false")));
        ParsedDocument doc = mapper.parse(source(b -> b.field("a", 1).startObject("o").field("p", 1).endObject()));
        assertNull(doc.dynamicMappingsUpdate());
        assertThat(ignoredFields(doc), empty());
        assertNotIndexed(doc, "a", "o.p");
    }

    public void testStrictAllowTemplatesStillRejectsFieldWithoutTemplate() throws IOException {
        DocumentMapper mapper = createDocumentMapper(settings(1, true), topMapping(b -> b.field("dynamic", "strict_allow_templates")));
        expectThrows(StrictDynamicMappingException.class, () -> mapper.parse(source(b -> b.field("a", 1))));
    }

    public void testExceedsTotalFieldsLimit() throws IOException {
        // without the setting the parser asks for every new field, whether it fits or not
        MapperService mapperService = createMapperService(settings(2, false), mapping(b -> {}));
        CompressedXContent mappingBefore = mapperService.documentMapper().mappingSource();

        Mapping fits = mapperService.documentMapper().parse(source(b -> b.field("a", 1).field("b", 2))).dynamicMappingsUpdate();
        assertFalse(mapperService.exceedsTotalFieldsLimit(fits));

        Mapping tooMany = mapperService.documentMapper()
            .parse(source(b -> b.field("a", 1).field("b", 2).field("c", 3)))
            .dynamicMappingsUpdate();
        assertTrue(mapperService.exceedsTotalFieldsLimit(tooMany));

        // asking does not change the mapping
        assertEquals(mappingBefore, mapperService.documentMapper().mappingSource());
    }

    public void testUpdateFromAnOlderMappingNoLongerFits() throws IOException {
        MapperService mapperService = createMapperService(settings(2, true), mapping(b -> {}));

        // this document sees two free slots and asks for both
        SourceToParse source = source(b -> b.field("a", 1).field("b", 2));
        Mapping update = mapperService.documentMapper().parse(source).dynamicMappingsUpdate();
        assertFalse(mapperService.exceedsTotalFieldsLimit(update));

        // before its update is merged, a document on another shard takes one of them
        merge(mapperService, mapping(b -> b.startObject("c").field("type", "long").endObject()));
        assertTrue(mapperService.exceedsTotalFieldsLimit(update));

        // parsed again with the mapping of now, it asks for what still fits and leaves the rest out
        ParsedDocument doc = mapperService.documentMapper().parse(source);
        assertFalse(mapperService.exceedsTotalFieldsLimit(doc.dynamicMappingsUpdate()));
        assertNotNull(doc.dynamicMappingsUpdate().root().getMapper("a"));
        assertNull(doc.dynamicMappingsUpdate().root().getMapper("b"));
        assertEquals(Set.of("b"), ignoredFields(doc));
    }

    public void testOperationAppliedAgainNeverAddsFields() throws IOException {
        // there is room for every field of the document
        DocumentMapper mapper = createDocumentMapper(
            settings(10, true),
            mapping(b -> b.startObject("a").field("type", "long").endObject())
        );
        SourceToParse source = source(b -> b.field("a", 1).field("b", 2).startObject("o").field("p", 3).endObject());

        // but when it was first indexed these fields were left out, or they would be mapped by now
        ParsedDocument doc = mapper.parse(source.mayAddDynamicFields(false));
        assertNull(doc.dynamicMappingsUpdate());
        assertTrue(doc.rootDoc().getFields("a").length > 0);
        assertEquals(Set.of("b", "o"), ignoredFields(doc));
        assertNotIndexed(doc, "b", "o.p");

        // a primary that indexes the same document for the first time maps them
        doc = mapper.parse(source.mayAddDynamicFields(true));
        assertNotNull(doc.dynamicMappingsUpdate().root().getMapper("b"));
        assertNotNull(doc.dynamicMappingsUpdate().root().getMapper("o"));
        assertThat(ignoredFields(doc), empty());
    }

    public void testOperationAppliedAgainStillAsksForFieldsWithoutTheSetting() throws IOException {
        // without the setting no field is ever left out for want of room, and replaying an operation works as before
        DocumentMapper mapper = createDocumentMapper(settings(10, false), mapping(b -> {}));
        ParsedDocument doc = mapper.parse(source(b -> b.field("a", 1)).mayAddDynamicFields(false));
        assertNotNull(doc.dynamicMappingsUpdate().root().getMapper("a"));
        assertThat(ignoredFields(doc), empty());
    }

    public void testWhatTheParserAsksForAlwaysFits() throws IOException {
        // The primary and the cluster-manager both rely on this: merged into the mapping that a document was parsed with, the
        // update the parser asks for never exceeds the limit.
        final int limit = between(0, 16);
        MapperService mapperService = createMapperService(settings(limit, true), mapping(b -> {}));
        for (int i = 0; i < 20; i++) {
            ParsedDocument doc = mapperService.documentMapper().parse(source(b -> randomFields(b, 0)));
            Mapping update = doc.dynamicMappingsUpdate();
            if (update != null) {
                assertFalse(mapperService.exceedsTotalFieldsLimit(update));
                // the merge runs the limit check that rejects documents when the setting is off
                mapperService.merge(
                    MapperService.SINGLE_MAPPING_NAME,
                    new CompressedXContent(update.toString()),
                    MapperService.MergeReason.MAPPING_UPDATE
                );
            }
            assertTrue(mapperService.documentMapper().mappers().totalFieldsCount() <= limit);
        }
    }

    /**
     * Writes a random choice of fields. A name always gets the same kind of value, so that two documents never disagree on
     * the type of a field.
     */
    private static void randomFields(XContentBuilder b, int depth) throws IOException {
        for (String number : new String[] { "n1", "n2", "n3" }) {
            if (randomBoolean()) {
                b.field(number, randomInt());
            }
        }
        for (String string : new String[] { "s1", "s2" }) {
            if (randomBoolean()) {
                b.field(string, "some text");
            }
        }
        if (randomBoolean()) {
            b.array("l1", 1, 2);
        }
        if (depth == 2) {
            return;
        }
        for (String object : new String[] { "o1", "o2" }) {
            if (randomBoolean()) {
                b.startObject(object);
                randomFields(b, depth + 1);
                b.endObject();
            }
        }
        if (randomBoolean()) {
            b.field("o3.n1", randomInt());
        }
        if (randomBoolean()) {
            b.startArray("o4");
            for (int i = 0; i < 2; i++) {
                b.startObject();
                randomFields(b, 2);
                b.endObject();
            }
            b.endArray();
        }
    }
}
