/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.engine.exec;

import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.security.IndexReadAccessPolicy;
import org.opensearch.test.OpenSearchTestCase;

import java.util.List;
import java.util.Map;

public class FieldLevelSourceFilterTests extends OpenSearchTestCase {

    public void testRemovesHiddenTopLevelFields() throws Exception {
        assertEquals("{\"visible\":\"v\",\"number\":1}", filter("{\"visible\":\"v\",\"secret\":\"s\",\"number\":1}", "secret"));
    }

    public void testChecksDottedKeysByFullFieldName() throws Exception {
        assertEquals("{\"details.visible\":\"v\"}", filter("{\"details.secret\":\"s\",\"details.visible\":\"v\"}", "details.secret"));
    }

    public void testFiltersNestedObjects() throws Exception {
        assertEquals(
            "{\"details\":{\"visible\":\"v\",\"inner\":{\"visible\":\"v\"}}}",
            filter(
                "{\"details\":{\"secret\":\"s\",\"visible\":\"v\",\"inner\":{\"secret\":\"s\",\"visible\":\"v\"}}}",
                "details.secret",
                "details.inner.secret"
            )
        );
    }

    public void testRemovesObjectsWithoutAllowedFields() throws Exception {
        assertEquals(
            "{\"visible\":\"v\"}",
            filter(
                "{\"hidden\":{\"secret\":\"s\",\"inner\":{\"secret\":\"s\"}},\"empty\":{},\"visible\":\"v\"}",
                "hidden.secret",
                "hidden.inner.secret"
            )
        );
    }

    public void testFiltersArraysOfObjects() throws Exception {
        assertEquals(
            "{\"items\":[{\"visible\":\"v1\"},{\"visible\":\"v2\"}]}",
            filter(
                "{\"items\":[{\"visible\":\"v1\",\"secret\":\"s\"},{\"secret\":\"s\"},{\"visible\":\"v2\"}],\"hidden\":[{\"secret\":\"s\"}]}",
                "items.secret",
                "hidden.secret"
            )
        );
    }

    public void testKeepsOrRemovesArraysOfValuesAsAWhole() throws Exception {
        assertEquals(
            "{\"tags\":[\"a\",\"b\"],\"nested\":[[1,2],[3]]}",
            filter("{\"tags\":[\"a\",\"b\"],\"secret\":[\"x\",\"y\"],\"nested\":[[1,2],[3]],\"empty\":[]}", "secret")
        );
    }

    public void testKeepsAllowedNullValues() throws Exception {
        assertEquals("{\"visible\":null,\"values\":[null,1]}", filter("{\"visible\":null,\"secret\":null,\"values\":[null,1]}", "secret"));
    }

    public void testRemovesAllFields() throws Exception {
        assertEquals("{}", filter("{\"secret\":\"s\",\"details\":{\"secret\":\"s\"}}", "secret", "details"));
    }

    public void testKeepsContentType() throws Exception {
        XContentBuilder source = MediaTypeRegistry.contentBuilder(XContentType.CBOR)
            .startObject()
            .field("visible", "v")
            .field("secret", "s")
            .endObject();

        BytesReference filtered = FieldLevelSourceFilter.filter(BytesReference.bytes(source), hiding("secret"));

        assertEquals(XContentType.CBOR, MediaTypeRegistry.xContentType(filtered));
        assertEquals(Map.of("visible", "v"), XContentHelper.convertToMap(filtered, true).v2());
    }

    private static String filter(String source, String... hiddenFields) throws Exception {
        return FieldLevelSourceFilter.filter(new BytesArray(source), hiding(hiddenFields)).utf8ToString();
    }

    /** A rule hiding the given fields and everything below them. */
    private static IndexReadAccessPolicy.FieldLevel.Rule hiding(String... hiddenFields) {
        List<String> hidden = List.of(hiddenFields);
        return IndexReadAccessPolicy.FieldLevel.Rule.of(
            field -> hidden.stream().noneMatch(h -> field.equals(h) || field.startsWith(h + "."))
        );
    }
}
