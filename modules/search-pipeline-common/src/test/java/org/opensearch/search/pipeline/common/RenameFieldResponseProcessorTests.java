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

    @SuppressWarnings("unchecked")
    public void testRenameSameFieldIsNoOp() throws Exception {
        String source = "{\"a\":\"v\",\"user\":{\"name\":\"Alice\"}}";
        RenameFieldResponseProcessor topLevel = new RenameFieldResponseProcessor(null, null, false, "a", "a", false);
        Map<String, Object> topResult = sourceMap(topLevel.processResponse(createDummyRequest(), createSingleHitResponse(source)));
        assertEquals("v", topResult.get("a"));

        RenameFieldResponseProcessor nested = new RenameFieldResponseProcessor(null, null, false, "user.name", "user.name", false);
        Map<String, Object> nestedResult = sourceMap(nested.processResponse(createDummyRequest(), createSingleHitResponse(source)));
        assertEquals("Alice", ((Map<String, Object>) nestedResult.get("user")).get("name"));
    }

    @SuppressWarnings("unchecked")
    public void testRenameIntoExistingObjectAndNonObjectIntermediateError() throws Exception {
        String source = "{\"a\":\"val\",\"target\":{\"keep\":1},\"scalar\":\"notAnObject\"}";

        RenameFieldResponseProcessor intoExisting = new RenameFieldResponseProcessor(null, null, false, "a", "target.moved", false);
        Map<String, Object> result = sourceMap(intoExisting.processResponse(createDummyRequest(), createSingleHitResponse(source)));
        assertFalse(result.containsKey("a"));
        Map<String, Object> target = (Map<String, Object>) result.get("target");
        assertEquals(1, target.get("keep"));
        assertEquals("val", target.get("moved"));

        RenameFieldResponseProcessor nonObjectIntermediate = new RenameFieldResponseProcessor(
            null,
            null,
            false,
            "a",
            "scalar.moved",
            false
        );
        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> nonObjectIntermediate.processResponse(createDummyRequest(), createSingleHitResponse(source))
        );
        assertTrue(ex.getMessage().contains("is not an object"));
    }

    @SuppressWarnings("unchecked")
    public void testRenameNestedListsAndIndexedEdgeCases() throws Exception {
        // Indexed element inside nested list (list of lists)
        String matrixSource = "{\"matrix\":[[{\"k\":1}]]}";
        RenameFieldResponseProcessor matrixProc = new RenameFieldResponseProcessor(
            null,
            null,
            false,
            "matrix.0.0.k",
            "matrix.0.0.v",
            false
        );
        Map<String, Object> matrixResult = sourceMap(
            matrixProc.processResponse(createDummyRequest(), createSingleHitResponse(matrixSource))
        );
        List<List<Map<String, Object>>> matrix = (List<List<Map<String, Object>>>) matrixResult.get("matrix");
        assertFalse(matrix.get(0).get(0).containsKey("k"));
        assertEquals(1, matrix.get(0).get(0).get("v"));

        // Non-indexed in-place rename across mixed list of maps, nested lists (matching & non-matching), and scalars
        String groupsSource = "{\"groups\":[[{\"other\":1}],[{\"name\":\"Bob\"}],{\"other\":2},\"scalar\"]}";
        RenameFieldResponseProcessor groupsProc = new RenameFieldResponseProcessor(null, null, false, "groups.name", "groups.pName", false);
        Map<String, Object> groupsResult = sourceMap(
            groupsProc.processResponse(createDummyRequest(), createSingleHitResponse(groupsSource))
        );
        List<Object> groups = (List<Object>) groupsResult.get("groups");
        List<Map<String, Object>> secondSubList = (List<Map<String, Object>>) groups.get(1);
        assertFalse(secondSubList.get(0).containsKey("name"));
        assertEquals("Bob", secondSubList.get(0).get("pName"));

        // Deep in-place rename on array of objects with non-numeric segments (both sourceDot > 0 and targetDot > 0)
        String deepListSource = "{\"patients\":[{\"info\":{\"name\":\"Alice\"}}]}";
        RenameFieldResponseProcessor deepListProc = new RenameFieldResponseProcessor(
            null,
            null,
            false,
            "patients.info.name",
            "patients.info.fullName",
            false
        );
        Map<String, Object> deepResult = sourceMap(
            deepListProc.processResponse(createDummyRequest(), createSingleHitResponse(deepListSource))
        );
        List<Map<String, Object>> deepPatients = (List<Map<String, Object>>) deepResult.get("patients");
        Map<String, Object> info = (Map<String, Object>) deepPatients.get(0).get("info");
        assertFalse(info.containsKey("name"));
        assertEquals("Alice", info.get("fullName"));

        // Direct indexed list element removal (dot < 0 in extractAndRemove)
        String tagsSource = "{\"tags\":[\"first\",\"second\"]}";
        RenameFieldResponseProcessor tagProc = new RenameFieldResponseProcessor(null, null, false, "tags.0", "primaryTag", false);
        Map<String, Object> tagResult = sourceMap(tagProc.processResponse(createDummyRequest(), createSingleHitResponse(tagsSource)));
        assertEquals("first", tagResult.get("primaryTag"));
        assertEquals(List.of("second"), tagResult.get("tags"));

        // Partial match when extracting from array of objects
        String partialSource = "{\"patients\":[{\"age\":10},{\"name\":\"Alice\"}]}";
        RenameFieldResponseProcessor partialProc = new RenameFieldResponseProcessor(null, null, false, "patients.name", "names", false);
        Map<String, Object> partialResult = sourceMap(
            partialProc.processResponse(createDummyRequest(), createSingleHitResponse(partialSource))
        );
        assertEquals(List.of("Alice"), partialResult.get("names"));

        // Cross-index target element is not an object -> throws IllegalArgumentException
        String nonObjectTargetSource = "{\"items\":[{\"a\":1},\"scalar\"]}";
        RenameFieldResponseProcessor crossNonObject = new RenameFieldResponseProcessor(null, null, false, "items.0.a", "items.1.b", false);
        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> crossNonObject.processResponse(createDummyRequest(), createSingleHitResponse(nonObjectTargetSource))
        );
        assertTrue(ex.getMessage().contains("is not an object"));
    }

    public void testRenameMissingAndInvalidPathEdgeCases() throws Exception {
        // Shared prefix where child is scalar (not Map or List)
        assertUnchanged("{\"user\":\"scalar\"}", "user.name", "user.fullName");

        // sourceDot > 0 and targetDot < 0 inside renameFieldInList
        assertUnchanged("{\"items\":[{\"a\":1}]}", "items.0.missing", "items.renamed");

        // Out-of-bounds targetIndex with valid sourceIndex, and out-of-bounds sourceIndex with valid targetIndex
        assertUnchanged("{\"items\":[{\"a\":1}]}", "items.0.a", "items.5.b");
        assertUnchanged("{\"items\":[{\"a\":1}]}", "items.5.a", "items.0.b");

        // Same index pointing to a scalar element
        assertUnchanged("{\"items\":[\"scalar\"]}", "items.0.a", "items.0.b");

        // Cross-index where source field is missing
        assertUnchanged("{\"items\":[{\"other\":1},{\"x\":2}]}", "items.0.missing", "items.1.b");

        // Missing intermediate map key and scalar intermediate in extractAndRemove
        assertUnchanged("{\"a\":1}", "missing.nested", "out");
        assertUnchanged("{\"a\":\"scalar\"}", "a.b", "out");

        // No match across list in extractAndRemove
        assertUnchanged("{\"patients\":[{\"age\":10}]}", "patients.name", "names");

        // parseIndex edge cases: empty segment, char < '0' ('-'), and integer overflow
        assertUnchanged("{\"items\":[{\"a\":1}]}", "items..a", "out");
        assertUnchanged("{\"items\":[{\"a\":1}]}", "items.-1.a", "out");
        assertUnchanged("{\"items\":[{\"a\":1}]}", "items.99999999999999999999.a", "out");
    }

    private void assertUnchanged(String sourceJson, String oldField, String newField) throws Exception {
        RenameFieldResponseProcessor processor = new RenameFieldResponseProcessor(null, null, false, oldField, newField, true);
        Map<String, Object> before = XContentHelper.convertToMap(new BytesArray(sourceJson), false, XContentType.JSON).v2();
        Map<String, Object> after = sourceMap(processor.processResponse(createDummyRequest(), createSingleHitResponse(sourceJson)));
        assertEquals(before, after);
    }
}
