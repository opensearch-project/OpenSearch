/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.indexaware;

import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.plugins.Plugin;
import org.opensearch.plugins.SearchPlugin;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Collections.singletonList;
import static org.opensearch.common.xcontent.XContentFactory.jsonBuilder;

/**
 * What an {@link IndexAwareSearchRequestProcessor} is told about an index that uses
 * <a href="https://docs.opensearch.org/latest/mappings/mapping-parameters/disable-objects/">{@code disable_objects}</a>,
 * where a dotted field name is one field's whole name rather than a path into object fields.
 * <p>
 * These assertions are made against mappings a real cluster produced, not hand-written ones, because what
 * needs checking is exactly the shape OpenSearch serializes into an index's metadata: on the mapping root,
 * {@code disable_objects} is a sibling of {@code properties} and so is not among the field mappings at all
 * ({@link IndexAwareContext#isObjectsDisabled}); on an object field it is an entry of that field's own
 * mapping. A test that wrote the mapping out itself would prove nothing about either.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.SUITE, numDataNodes = 1)
public class IndexAwareSearchRequestProcessorDisableObjectsIT extends OpenSearchIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return singletonList(ContextCapturingPlugin.class);
    }

    @Override
    public void setUp() throws Exception {
        super.setUp();
        ContextCapturingPlugin.CAPTURED.set(null);
    }

    /** The root disables objects: every key of the field mappings is a literal, possibly dotted, name. */
    public void testRootDisableObjects() throws Exception {
        XContentBuilder mapping = jsonBuilder().startObject()
            .field("disable_objects", true)
            .startObject("properties")
            .startObject("a.b.c")
            .field("type", "keyword")
            .endObject()
            .endObject()
            .endObject();
        IndexAwareContext context = searchAndCaptureContext("root_disable_objects", mapping);

        assertTrue(context.isObjectsDisabled("root_disable_objects"));
        // The flat field resolves by its whole name, and no prefix of it is a field.
        assertEquals("keyword", context.getFieldMapping("root_disable_objects", "a.b.c").get("type"));
        assertEquals(Collections.emptyMap(), context.getFieldMapping("root_disable_objects", "a.b"));
        assertEquals(Collections.emptyMap(), context.getFieldMapping("root_disable_objects", "a"));
        // The literal name is the key: the root's flag is the only way to know to read it as one.
        assertEquals(Collections.singleton("a.b.c"), context.getFieldMappings("root_disable_objects").keySet());
    }

    /** An ordinary root, so the same dotted name in the mapping becomes a path through object fields. */
    public void testWithoutDisableObjectsADottedMappingBecomesObjectFields() throws Exception {
        XContentBuilder mapping = jsonBuilder().startObject()
            .startObject("properties")
            .startObject("a.b.c")
            .field("type", "keyword")
            .endObject()
            .endObject()
            .endObject();
        IndexAwareContext context = searchAndCaptureContext("no_disable_objects", mapping);

        assertFalse(context.isObjectsDisabled("no_disable_objects"));
        assertEquals("keyword", context.getFieldMapping("no_disable_objects", "a.b.c").get("type"));
        // Resolving the same field name works either way; here the intermediate objects do exist.
        assertEquals(Collections.singleton("a"), context.getFieldMappings("no_disable_objects").keySet());
        assertTrue(context.getFieldMapping("no_disable_objects", "a").containsKey("properties"));
    }

    /**
     * {@code disable_objects} on an object field, with the leaf field created by indexing a document
     * rather than declared: the dynamic mapping of {@code {"attributes": {"foo": {"bar": ...}}}} is a
     * single field named {@code foo.bar} under {@code attributes}, with a {@code keyword} multi-field.
     */
    public void testDisableObjectsOnAnObjectFieldWithADynamicLeaf() throws Exception {
        XContentBuilder mapping = jsonBuilder().startObject()
            .startObject("properties")
            .startObject("attributes")
            .field("type", "object")
            .field("disable_objects", true)
            .endObject()
            .endObject()
            .endObject();
        String index = "object_disable_objects";
        client().admin().indices().prepareCreate(index).setMapping(mapping).get();
        client().prepareIndex(index).setId("1").setSource("{\"attributes\":{\"foo\":{\"bar\":\"baz\"}}}", MediaTypeRegistry.JSON).get();
        client().admin().indices().prepareRefresh(index).get();
        IndexAwareContext context = searchAndCaptureContext(index);

        // The root is ordinary; the flag that matters here is inside the "attributes" field's mapping.
        assertFalse(context.isObjectsDisabled(index));
        assertTrue(objectsDisabledEntryOf(context, index, "attributes"));

        // The leaf resolves by its full name, through "attributes" and then as one literal "foo.bar".
        assertEquals("text", context.getFieldMapping(index, "attributes.foo.bar").get("type"));
        // So does its multi-field, whose name adds a segment to a name that already holds a dot.
        assertEquals("keyword", context.getFieldMapping(index, "attributes.foo.bar.keyword").get("type"));
        // "attributes.foo" is not a field: there is no intermediate object for it.
        assertEquals(Collections.emptyMap(), context.getFieldMapping(index, "attributes.foo"));
    }

    /** Whether {@code fieldName} of {@code index} carries {@code disable_objects} in its own mapping. */
    private static boolean objectsDisabledEntryOf(IndexAwareContext context, String index, String fieldName) {
        return Boolean.TRUE.equals(context.getFieldMapping(index, fieldName).get("disable_objects"));
    }

    private IndexAwareContext searchAndCaptureContext(String index, XContentBuilder mapping) throws Exception {
        client().admin().indices().prepareCreate(index).setMapping(mapping).get();
        client().admin().indices().prepareRefresh(index).get();
        return searchAndCaptureContext(index);
    }

    /** Runs a search of {@code index} and returns the context its processor was given. */
    private IndexAwareContext searchAndCaptureContext(String index) {
        // An explicit source: a request without one never reaches a processor.
        client().prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).get();
        IndexAwareContext context = ContextCapturingPlugin.CAPTURED.get();
        assertNotNull("the processor did not run for a search of " + index, context);
        assertEquals("the captured context is not the one for " + index, Collections.singleton(index), context.getTargetIndices().keySet());
        return context;
    }

    /** Captures the context of the last search, and leaves every request alone. */
    public static class ContextCapturingPlugin extends Plugin implements SearchPlugin {

        static final AtomicReference<IndexAwareContext> CAPTURED = new AtomicReference<>();

        @Override
        public List<IndexAwareSearchRequestProcessor> getIndexAwareSearchRequestProcessors() {
            return singletonList((source, context, listener) -> {
                CAPTURED.set(context);
                listener.onResponse(source);
            });
        }
    }
}
