/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a.java
 * compatible open source license.
 */

package org.opensearch.search.pipeline.common;

import org.apache.lucene.search.TotalHits;
import org.opensearch.OpenSearchParseException;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchResponseSections;
import org.opensearch.common.document.DocumentField;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.TermQueryBuilder;
import org.opensearch.ingest.RandomDocumentPicks;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class RenameFieldResponseProcessorTests extends OpenSearchTestCase {

    private SearchRequest createDummyRequest() {
        QueryBuilder query = new TermQueryBuilder("field", "value");
        SearchSourceBuilder source = new SearchSourceBuilder().query(query);
        return new SearchRequest().source(source);
    }

    private SearchResponse createTestResponse(int size, boolean includeMapping) {
        SearchHit[] hits = new SearchHit[size];
        for (int i = 0; i < size; i++) {
            Map<String, DocumentField> searchHitFields = new HashMap<>();
            if (includeMapping) {
                searchHitFields.put("field " + i, new DocumentField("value " + i, Collections.emptyList()));
            }
            searchHitFields.put("field " + i, new DocumentField("value " + i, Collections.emptyList()));
            hits[i] = new SearchHit(i, "doc " + i, searchHitFields, Collections.emptyMap());
            hits[i].sourceRef(new BytesArray("{ \"field " + i + "\" : \"value " + i + "\" }"));
            hits[i].score(i);
        }
        SearchHits searchHits = new SearchHits(hits, new TotalHits(size * 2L, TotalHits.Relation.EQUAL_TO), size);
        SearchResponseSections searchResponseSections = new SearchResponseSections(searchHits, null, null, false, false, null, 0);
        return new SearchResponse(searchResponseSections, null, 1, 1, 0, 10, null, null);
    }

    public void testRenameResponse() throws Exception {
        SearchRequest request = createDummyRequest();

        RenameFieldResponseProcessor renameFieldResponseProcessor = new RenameFieldResponseProcessor(
            null,
            null,
            false,
            "field 0",
            "new field",
            false
        );
        SearchResponse response = createTestResponse(2, false);
        SearchResponse renameResponse = renameFieldResponseProcessor.processResponse(request, createTestResponse(5, false));

        assertNotEquals(response.getHits(), renameResponse.getHits());
    }

    public void testRenameResponseWithMapping() throws Exception {
        SearchRequest request = createDummyRequest();

        RenameFieldResponseProcessor renameFieldResponseProcessor = new RenameFieldResponseProcessor(
            null,
            null,
            false,
            "field 0",
            "new field",
            true
        );
        SearchResponse response = createTestResponse(5, true);
        SearchResponse renameResponse = renameFieldResponseProcessor.processResponse(request, createTestResponse(5, true));

        assertNotEquals(response.getHits(), renameResponse.getHits());

        boolean foundField = false;
        for (SearchHit hit : renameResponse.getHits().getHits()) {
            if (hit.getFields().containsKey("new field")) {
                foundField = true;
            }
        }
        assertTrue(foundField);
    }

    public void testMissingField() throws Exception {
        SearchRequest request = createDummyRequest();
        RenameFieldResponseProcessor renameFieldResponseProcessor = new RenameFieldResponseProcessor(
            null,
            null,
            false,
            "field",
            "new field",
            false
        );
        assertThrows(
            IllegalArgumentException.class,
            () -> renameFieldResponseProcessor.processResponse(request, createTestResponse(3, true))
        );
    }

    public void testFactory() throws Exception {
        String oldField = RandomDocumentPicks.randomFieldName(random());
        String newField = RandomDocumentPicks.randomFieldName(random());
        Map<String, Object> config = new HashMap<>();
        config.put("field", oldField);
        config.put("target_field", newField);

        RenameFieldResponseProcessor.Factory factory = new RenameFieldResponseProcessor.Factory();
        RenameFieldResponseProcessor processor = factory.create(Collections.emptyMap(), null, null, false, config, null);
        assertEquals(processor.getType(), "rename_field");
        assertEquals(processor.getOldField(), oldField);
        assertEquals(processor.getNewField(), newField);
        assertFalse(processor.isIgnoreMissing());

        expectThrows(
            OpenSearchParseException.class,
            () -> factory.create(Collections.emptyMap(), null, null, false, Collections.emptyMap(), null)
        );
    }

    private SearchResponse createSingleHitResponse(String sourceJson) {
        SearchHit hit = new SearchHit(0, "doc-0", Collections.emptyMap(), Collections.emptyMap());
        hit.sourceRef(new BytesArray(sourceJson));
        hit.score(1.0f);
        SearchHits searchHits = new SearchHits(new SearchHit[] { hit }, new TotalHits(1L, TotalHits.Relation.EQUAL_TO), 1.0f);
        SearchResponseSections sections = new SearchResponseSections(searchHits, null, null, false, false, null, 0);
        return new SearchResponse(sections, null, 1, 1, 0, 10, null, null);
    }

    private Map<String, Object> sourceMap(SearchResponse response) {
        return XContentHelper.convertToMap(response.getHits().getAt(0).getSourceRef(), false, XContentType.JSON).v2();
    }

    @SuppressWarnings("unchecked")
    public void testRenameObjectFieldToTopLevel() throws Exception {
        String source = "{\"nationality\":\"USA\",\"user\":{\"name\":\"Alice\",\"age\":30}}";
        RenameFieldResponseProcessor processor = new RenameFieldResponseProcessor(null, null, false, "user.name", "userName", false);

        SearchResponse result = processor.processResponse(createDummyRequest(), createSingleHitResponse(source));
        Map<String, Object> resultMap = sourceMap(result);
        assertEquals("USA", resultMap.get("nationality"));
        assertEquals("Alice", resultMap.get("userName"));
        Map<String, Object> user = (Map<String, Object>) resultMap.get("user");
        assertFalse(user.containsKey("name"));
        assertEquals(30, user.get("age"));
    }

    @SuppressWarnings("unchecked")
    public void testRenameObjectFieldWithinSameAndDifferentObjects() throws Exception {
        String source = "{\"a\":{\"b\":{\"c\":\"val\",\"keep\":1}}}";
        RenameFieldResponseProcessor sameParent = new RenameFieldResponseProcessor(null, null, false, "a.b.c", "a.b.renamed", false);
        Map<String, Object> sameResult = sourceMap(sameParent.processResponse(createDummyRequest(), createSingleHitResponse(source)));
        Map<String, Object> inner = (Map<String, Object>) ((Map<String, Object>) sameResult.get("a")).get("b");
        assertFalse(inner.containsKey("c"));
        assertEquals("val", inner.get("renamed"));
        assertEquals(1, inner.get("keep"));

        RenameFieldResponseProcessor diffParent = new RenameFieldResponseProcessor(null, null, false, "a.b.c", "x.y.z", false);
        Map<String, Object> diffResult = sourceMap(diffParent.processResponse(createDummyRequest(), createSingleHitResponse(source)));
        Map<String, Object> oldInner = (Map<String, Object>) ((Map<String, Object>) diffResult.get("a")).get("b");
        assertFalse(oldInner.containsKey("c"));
        assertEquals(1, oldInner.get("keep"));
        Map<String, Object> newInner = (Map<String, Object>) ((Map<String, Object>) diffResult.get("x")).get("y");
        assertEquals("val", newInner.get("z"));
    }

    @SuppressWarnings("unchecked")
    public void testRenameNestedArrayOfObjectsToTopLevel() throws Exception {
        String source = "{\"nationality\":\"USA\",\"patients\":["
            + "{\"name\":\"John Doe\",\"age\":56,\"smoker\":true},"
            + "{\"name\":\"Mary Major\",\"age\":85,\"smoker\":false}"
            + "]}";
        RenameFieldResponseProcessor processor = new RenameFieldResponseProcessor(null, null, false, "patients.name", "pName", false);

        SearchResponse result = processor.processResponse(createDummyRequest(), createSingleHitResponse(source));
        Map<String, Object> resultMap = sourceMap(result);
        assertEquals("USA", resultMap.get("nationality"));
        assertEquals(List.of("John Doe", "Mary Major"), resultMap.get("pName"));
        List<Map<String, Object>> patients = (List<Map<String, Object>>) resultMap.get("patients");
        assertEquals(2, patients.size());
        assertFalse(patients.get(0).containsKey("name"));
        assertEquals(56, patients.get(0).get("age"));
        assertFalse(patients.get(1).containsKey("name"));
        assertEquals(85, patients.get(1).get("age"));
    }

    @SuppressWarnings("unchecked")
    public void testRenameNestedArrayOfObjectsInPlace() throws Exception {
        String source = "{\"nationality\":\"USA\",\"patients\":["
            + "{\"name\":\"John Doe\",\"age\":56},"
            + "{\"name\":\"Mary Major\",\"age\":85}"
            + "]}";
        RenameFieldResponseProcessor processor = new RenameFieldResponseProcessor(
            null,
            null,
            false,
            "patients.name",
            "patients.pName",
            false
        );

        SearchResponse result = processor.processResponse(createDummyRequest(), createSingleHitResponse(source));
        Map<String, Object> resultMap = sourceMap(result);
        assertFalse(resultMap.containsKey("pName"));
        List<Map<String, Object>> patients = (List<Map<String, Object>>) resultMap.get("patients");
        assertEquals(2, patients.size());
        assertFalse(patients.get(0).containsKey("name"));
        assertEquals("John Doe", patients.get(0).get("pName"));
        assertEquals(56, patients.get(0).get("age"));
        assertFalse(patients.get(1).containsKey("name"));
        assertEquals("Mary Major", patients.get(1).get("pName"));
        assertEquals(85, patients.get(1).get("age"));
    }

    @SuppressWarnings("unchecked")
    public void testRenameIndexedArrayElement() throws Exception {
        String source = "{\"patients\":[{\"name\":\"John Doe\"},{\"name\":\"Mary Major\"}]}";
        RenameFieldResponseProcessor processor = new RenameFieldResponseProcessor(
            null,
            null,
            false,
            "patients.0.name",
            "firstPatient",
            false
        );

        Map<String, Object> resultMap = sourceMap(processor.processResponse(createDummyRequest(), createSingleHitResponse(source)));
        assertEquals("John Doe", resultMap.get("firstPatient"));
        List<Map<String, Object>> patients = (List<Map<String, Object>>) resultMap.get("patients");
        assertFalse(patients.get(0).containsKey("name"));
        assertEquals("Mary Major", patients.get(1).get("name"));

        RenameFieldResponseProcessor sameIndexProcessor = new RenameFieldResponseProcessor(
            null,
            null,
            false,
            "patients.0.name",
            "patients.0.fullName",
            false
        );
        Map<String, Object> sameIdxResult = sourceMap(
            sameIndexProcessor.processResponse(createDummyRequest(), createSingleHitResponse(source))
        );
        List<Map<String, Object>> sameIdxPatients = (List<Map<String, Object>>) sameIdxResult.get("patients");
        assertFalse(sameIdxPatients.get(0).containsKey("name"));
        assertEquals("John Doe", sameIdxPatients.get(0).get("fullName"));
        assertEquals("Mary Major", sameIdxPatients.get(1).get("name"));

        RenameFieldResponseProcessor crossIndexProcessor = new RenameFieldResponseProcessor(
            null,
            null,
            false,
            "patients.0.name",
            "patients.1.firstPatientName",
            false
        );
        Map<String, Object> crossIdxResult = sourceMap(
            crossIndexProcessor.processResponse(createDummyRequest(), createSingleHitResponse(source))
        );
        List<Map<String, Object>> crossIdxPatients = (List<Map<String, Object>>) crossIdxResult.get("patients");
        assertFalse(crossIdxPatients.get(0).containsKey("name"));
        assertEquals("John Doe", crossIdxPatients.get(1).get("firstPatientName"));
        assertEquals("Mary Major", crossIdxPatients.get(1).get("name"));
    }

    @SuppressWarnings("unchecked")
    public void testRenameNestedNullValueAndMissingNestedField() throws Exception {
        String sourceWithNull = "{\"user\":{\"name\":null,\"age\":30}}";
        RenameFieldResponseProcessor processor = new RenameFieldResponseProcessor(null, null, false, "user.name", "userName", false);
        Map<String, Object> resultMap = sourceMap(processor.processResponse(createDummyRequest(), createSingleHitResponse(sourceWithNull)));
        assertTrue(resultMap.containsKey("userName"));
        assertNull(resultMap.get("userName"));
        assertFalse(((Map<String, Object>) resultMap.get("user")).containsKey("name"));

        String sourceMissing = "{\"user\":{\"age\":30}}";
        assertThrows(
            IllegalArgumentException.class,
            () -> processor.processResponse(createDummyRequest(), createSingleHitResponse(sourceMissing))
        );

        RenameFieldResponseProcessor ignoreMissingProcessor = new RenameFieldResponseProcessor(
            null,
            null,
            false,
            "user.name",
            "userName",
            true
        );
        Map<String, Object> unchanged = sourceMap(
            ignoreMissingProcessor.processResponse(createDummyRequest(), createSingleHitResponse(sourceMissing))
        );
        assertFalse(unchanged.containsKey("userName"));
        assertEquals(30, ((Map<String, Object>) unchanged.get("user")).get("age"));
    }

    public void testRenameLiteralDottedKey() throws Exception {
        String source = "{\"a.b\":\"literal\"}";
        RenameFieldResponseProcessor processor = new RenameFieldResponseProcessor(null, null, false, "a.b", "renamed", false);
        Map<String, Object> resultMap = sourceMap(processor.processResponse(createDummyRequest(), createSingleHitResponse(source)));
        assertFalse(resultMap.containsKey("a.b"));
        assertEquals("literal", resultMap.get("renamed"));
    }
}
