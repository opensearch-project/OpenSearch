/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.indexaware;

import org.opensearch.Version;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

public class IndexAwareContextTests extends OpenSearchTestCase {

    private static final String TITLE_TEXT = """
        {
          "properties": {
            "title": { "type": "text" }
          }
        }
        """;

    private static final String NO_FIELDS = """
        { "properties": {} }
        """;

    public void testGetTargetIndices() {
        IndexMetadata metadata = indexWithMapping("my-index", TITLE_TEXT);
        IndexAwareContext context = contextFor(Map.of("my-index", metadata), new IndexMappingSourceCache());

        assertEquals(Map.of("my-index", metadata), context.getTargetIndices());
    }

    public void testGetTargetIndicesIsUnmodifiable() {
        IndexMetadata metadata = indexWithMapping("my-index", NO_FIELDS);
        IndexAwareContext context = contextFor(new HashMap<>(Map.of("my-index", metadata)), new IndexMappingSourceCache());

        assertThrows(UnsupportedOperationException.class, () -> context.getTargetIndices().put("other-index", metadata));
    }

    public void testGetFieldMappings() {
        IndexAwareContext context = contextFor(Map.of("my-index", indexWithMapping("my-index", TITLE_TEXT)), new IndexMappingSourceCache());

        assertEquals(Map.of("title", Map.of("type", "text")), context.getFieldMappings("my-index"));
    }

    // Only the properties section: the rest of the mapping is in the index's IndexMetadata.
    public void testGetFieldMappingsLeavesOutTheRestOfTheMapping() {
        String mapping = """
            {
              "dynamic": "strict",
              "_meta": { "owner": "search" },
              "properties": {
                "title": { "type": "text" }
              }
            }
            """;
        IndexAwareContext context = contextFor(Map.of("my-index", indexWithMapping("my-index", mapping)), new IndexMappingSourceCache());

        assertEquals(Map.of("title", Map.of("type", "text")), context.getFieldMappings("my-index"));
    }

    // Two indices behind one request that map the same field differently: each index reports its own
    // mapping, so a processor can tell them apart.
    public void testGetFieldMappingsIsPerIndex() {
        String keywordMapping = """
            {
              "properties": {
                "title": { "type": "keyword" }
              }
            }
            """;
        IndexAwareContext context = contextFor(
            Map.of(
                "text-index",
                indexWithMapping("text-index", TITLE_TEXT),
                "keyword-index",
                indexWithMapping("keyword-index", keywordMapping)
            ),
            new IndexMappingSourceCache()
        );

        assertEquals(Map.of("title", Map.of("type", "text")), context.getFieldMappings("text-index"));
        assertEquals(Map.of("title", Map.of("type", "keyword")), context.getFieldMappings("keyword-index"));
    }

    // Two contexts stand in for two requests. Backed by the same node-level cache, the second must get
    // the map the first one parsed.
    public void testGetFieldMappingsIsSharedAcrossContexts() {
        IndexMetadata metadata = indexWithMapping("my-index", NO_FIELDS);
        IndexMappingSourceCache sharedCache = new IndexMappingSourceCache();
        IndexAwareContext firstRequestContext = contextFor(Map.of("my-index", metadata), sharedCache);
        IndexAwareContext secondRequestContext = contextFor(Map.of("my-index", metadata), sharedCache);

        Map<String, Object> first = firstRequestContext.getFieldMappings("my-index");
        Map<String, Object> second = secondRequestContext.getFieldMappings("my-index");
        assertSame(first, second);
    }

    public void testGetFieldMappingsUnknownIndexIsEmpty() {
        IndexAwareContext context = contextFor(Collections.emptyMap(), new IndexMappingSourceCache());

        assertEquals(Collections.emptyMap(), context.getFieldMappings("not-a-target-index"));
    }

    public void testGetFieldMappingsNoMappingIsEmpty() {
        IndexMetadata metadata = IndexMetadata.builder("my-index")
            .settings(settings(Version.CURRENT))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        IndexAwareContext context = contextFor(Map.of("my-index", metadata), new IndexMappingSourceCache());

        assertNull(metadata.mapping());
        assertEquals(Collections.emptyMap(), context.getFieldMappings("my-index"));
    }

    // --- getFieldMapping: dotted paths and aliases ---

    public void testGetFieldMappingTopLevelField() {
        IndexAwareContext context = contextFor(Map.of("my-index", indexWithMapping("my-index", TITLE_TEXT)), new IndexMappingSourceCache());

        assertEquals(Map.of("type", "text"), context.getFieldMapping("my-index", "title"));
    }

    // "user.name" walks into the "properties" of the object field "user".
    public void testGetFieldMappingResolvesADottedPathThroughAnObjectField() {
        String mapping = """
            {
              "properties": {
                "user": {
                  "properties": {
                    "name": { "type": "keyword" }
                  }
                }
              }
            }
            """;
        IndexAwareContext context = contextFor(Map.of("my-index", indexWithMapping("my-index", mapping)), new IndexMappingSourceCache());

        assertEquals(Map.of("type", "keyword"), context.getFieldMapping("my-index", "user.name"));
    }

    // The same path two levels deep.
    public void testGetFieldMappingResolvesADottedPathThroughNestedObjectFields() {
        String mapping = """
            {
              "properties": {
                "user": {
                  "properties": {
                    "address": {
                      "properties": {
                        "city": { "type": "keyword" }
                      }
                    }
                  }
                }
              }
            }
            """;
        IndexAwareContext context = contextFor(Map.of("my-index", indexWithMapping("my-index", mapping)), new IndexMappingSourceCache());

        assertEquals(Map.of("type", "keyword"), context.getFieldMapping("my-index", "user.address.city"));
    }

    // "title.keyword" walks into the "fields" of the multi-field "title", not its "properties".
    public void testGetFieldMappingResolvesADottedPathThroughAMultiField() {
        String mapping = """
            {
              "properties": {
                "title": {
                  "type": "text",
                  "fields": {
                    "keyword": { "type": "keyword" }
                  }
                }
              }
            }
            """;
        IndexAwareContext context = contextFor(Map.of("my-index", indexWithMapping("my-index", mapping)), new IndexMappingSourceCache());

        assertEquals(Map.of("type", "keyword"), context.getFieldMapping("my-index", "title.keyword"));
    }

    // A field alias is followed to the field its "path" names.
    public void testGetFieldMappingFollowsAFieldAlias() {
        String mapping = """
            {
              "properties": {
                "target": { "type": "text" },
                "alias_of_target": { "type": "alias", "path": "target" }
              }
            }
            """;
        IndexAwareContext context = contextFor(Map.of("my-index", indexWithMapping("my-index", mapping)), new IndexMappingSourceCache());

        assertEquals(Map.of("type", "text"), context.getFieldMapping("my-index", "alias_of_target"));
    }

    // An alias may point at a dotted path, resolved from the top of the mapping, not from the alias itself.
    public void testGetFieldMappingFollowsAFieldAliasToADottedPath() {
        String mapping = """
            {
              "properties": {
                "user": {
                  "properties": {
                    "name": { "type": "keyword" }
                  }
                },
                "user_name": { "type": "alias", "path": "user.name" }
              }
            }
            """;
        IndexAwareContext context = contextFor(Map.of("my-index", indexWithMapping("my-index", mapping)), new IndexMappingSourceCache());

        assertEquals(Map.of("type", "keyword"), context.getFieldMapping("my-index", "user_name"));
    }

    public void testGetFieldMappingUnknownFieldIsEmpty() {
        IndexAwareContext context = contextFor(Map.of("my-index", indexWithMapping("my-index", NO_FIELDS)), new IndexMappingSourceCache());

        assertEquals(Collections.emptyMap(), context.getFieldMapping("my-index", "no-such-field"));
    }

    // The first segment resolves to a leaf field (no "properties" or "fields"), so the rest of the path
    // cannot be resolved.
    public void testGetFieldMappingUnknownPathThroughALeafFieldIsEmpty() {
        IndexAwareContext context = contextFor(Map.of("my-index", indexWithMapping("my-index", TITLE_TEXT)), new IndexMappingSourceCache());

        assertEquals(Collections.emptyMap(), context.getFieldMapping("my-index", "title.nested"));
    }

    public void testGetFieldMappingUnknownIndexIsEmpty() {
        IndexAwareContext context = contextFor(Collections.emptyMap(), new IndexMappingSourceCache());

        assertEquals(Collections.emptyMap(), context.getFieldMapping("not-a-target-index", "title"));
    }

    // --- getFieldMapping: disable_objects, where a dotted name is one field's name ---

    // With disable_objects on the mapping root, "a.b.c" is a single flat field, not a path into objects.
    public void testGetFieldMappingResolvesALiteralDottedFieldUnderRootDisableObjects() {
        String mapping = """
            {
              "disable_objects": true,
              "properties": {
                "a.b.c": { "type": "keyword" }
              }
            }
            """;
        IndexAwareContext context = contextFor(Map.of("my-index", indexWithMapping("my-index", mapping)), new IndexMappingSourceCache());

        assertEquals(Map.of("type", "keyword"), context.getFieldMapping("my-index", "a.b.c"));
        // A prefix of a literal dotted field name is not itself a field.
        assertEquals(Collections.emptyMap(), context.getFieldMapping("my-index", "a"));
        assertEquals(Collections.emptyMap(), context.getFieldMapping("my-index", "a.b"));
    }

    // disable_objects on an object field: the root is ordinary, and below "attributes" the keys are
    // literal names. This is the arrangement the field_caps REST tests cover, and what dynamic mapping
    // of a nested document under such an object produces.
    public void testGetFieldMappingResolvesALiteralDottedFieldUnderAnObjectWithDisableObjects() {
        String mapping = """
            {
              "properties": {
                "attributes": {
                  "disable_objects": true,
                  "properties": {
                    "foo.bar": { "type": "text" }
                  }
                }
              }
            }
            """;
        IndexAwareContext context = contextFor(Map.of("my-index", indexWithMapping("my-index", mapping)), new IndexMappingSourceCache());

        assertEquals(Map.of("type", "text"), context.getFieldMapping("my-index", "attributes.foo.bar"));
    }

    // A multi-field of a literal dotted field: "attributes.foo.bar.raw" is the "raw" sub-field of the
    // field named "foo.bar" under "attributes", which is the field name the query path resolves too.
    public void testGetFieldMappingResolvesAMultiFieldOfALiteralDottedField() {
        String mapping = """
            {
              "properties": {
                "attributes": {
                  "disable_objects": true,
                  "properties": {
                    "foo.bar": {
                      "type": "text",
                      "fields": {
                        "raw": { "type": "keyword" }
                      }
                    }
                  }
                }
              }
            }
            """;
        IndexAwareContext context = contextFor(Map.of("my-index", indexWithMapping("my-index", mapping)), new IndexMappingSourceCache());

        assertEquals(Map.of("type", "keyword"), context.getFieldMapping("my-index", "attributes.foo.bar.raw"));
    }

    // Under disable_objects a field named "a.b" and a field named "a.b.c" are two unrelated flat fields,
    // and each resolves to itself. A mapping cannot also give "a.b" a "c" multi-field: that would be a
    // second field named "a.b.c", which MappingLookup rejects.
    public void testGetFieldMappingResolvesAFlatFieldWhoseNameExtendsAnother() {
        String mapping = """
            {
              "disable_objects": true,
              "properties": {
                "a.b": {
                  "type": "text",
                  "fields": {
                    "d": { "type": "keyword" }
                  }
                },
                "a.b.c": { "type": "integer" }
              }
            }
            """;
        IndexAwareContext context = contextFor(Map.of("my-index", indexWithMapping("my-index", mapping)), new IndexMappingSourceCache());

        assertEquals("integer", context.getFieldMapping("my-index", "a.b.c").get("type"));
        assertEquals("text", context.getFieldMapping("my-index", "a.b").get("type"));
        assertEquals("keyword", context.getFieldMapping("my-index", "a.b.d").get("type"));
    }

    // A key shorter than the path is tried too: here "a.b.c" is the "c" multi-field of the flat field
    // "a.b", the only field of that full name the mapping can hold.
    public void testGetFieldMappingResolvesAMultiFieldWhenNoFlatFieldHasTheWholeName() {
        String mapping = """
            {
              "disable_objects": true,
              "properties": {
                "a.b": {
                  "type": "text",
                  "fields": {
                    "c": { "type": "keyword" }
                  }
                },
                "a.b.d": { "type": "integer" }
              }
            }
            """;
        IndexAwareContext context = contextFor(Map.of("my-index", indexWithMapping("my-index", mapping)), new IndexMappingSourceCache());

        assertEquals(Map.of("type", "keyword"), context.getFieldMapping("my-index", "a.b.c"));
    }

    // An alias may point at a literal dotted field name.
    public void testGetFieldMappingFollowsAnAliasToALiteralDottedField() {
        String mapping = """
            {
              "disable_objects": true,
              "properties": {
                "a.b.c": { "type": "keyword" },
                "shortcut": { "type": "alias", "path": "a.b.c" }
              }
            }
            """;
        IndexAwareContext context = contextFor(Map.of("my-index", indexWithMapping("my-index", mapping)), new IndexMappingSourceCache());

        assertEquals(Map.of("type", "keyword"), context.getFieldMapping("my-index", "shortcut"));
    }

    public void testAllowPartialSearchResultsWhenTheRequestAllowsThem() {
        assertTrue(contextAllowingPartialResults(true).allowPartialSearchResults());
    }

    public void testAllowPartialSearchResultsWhenTheRequestForbidsThem() {
        assertFalse(contextAllowingPartialResults(false).allowPartialSearchResults());
    }

    public void testGetSearchTaskId() {
        TaskId searchTaskId = new TaskId("node", 7);
        IndexAwareContext context = IndexAwareContext.builder(Collections.emptyMap()).searchTaskId(searchTaskId).build();

        assertEquals(searchTaskId, context.getSearchTaskId());
    }

    public void testGetParentAction() {
        IndexAwareContext context = IndexAwareContext.builder(Collections.emptyMap())
            .parentAction("indices:data/write/delete/byquery")
            .build();

        assertEquals("indices:data/write/delete/byquery", context.getParentAction());
    }

    // The defaults a plugin's test gets for the values it does not set.
    public void testBuilderDefaults() {
        IndexAwareContext context = IndexAwareContext.builder(Collections.emptyMap()).build();

        assertEquals(TaskId.EMPTY_TASK_ID, context.getSearchTaskId());
        assertTrue(context.allowPartialSearchResults());
        assertNull(context.getParentAction());
    }

    // The context copies the target indices: a later change to the caller's map does not reach it.
    public void testTargetIndicesAreCopied() {
        IndexMetadata metadata = indexWithMapping("my-index", NO_FIELDS);
        Map<String, IndexMetadata> targetIndices = new HashMap<>(Map.of("my-index", metadata));
        IndexAwareContext context = IndexAwareContext.builder(targetIndices).build();

        targetIndices.put("other-index", metadata);

        assertEquals(Set.of("my-index"), context.getTargetIndices().keySet());
    }

    // Each build() makes a context with a cache of its own when no lookup is set: building twice from one
    // builder does not share a cache between the two contexts.
    public void testContextsBuiltFromOneBuilderDoNotShareTheDefaultCache() {
        IndexAwareContext.Builder builder = IndexAwareContext.builder(Map.of("my-index", indexWithMapping("my-index", TITLE_TEXT)));

        assertNotSame(builder.build().getFieldMappings("my-index"), builder.build().getFieldMappings("my-index"));
    }

    // A lookup a plugin supplies may return null; getFieldMappings still returns a map.
    public void testLookupReturningNullGivesAnEmptyMap() {
        IndexMetadata metadata = indexWithMapping("my-index", NO_FIELDS);
        IndexAwareContext context = IndexAwareContext.builder(Map.of("my-index", metadata)).fieldMappingsLookup(m -> null).build();

        assertEquals(Collections.emptyMap(), context.getFieldMappings("my-index"));
    }

    public void testBuilderRequiresTargetIndices() {
        expectThrows(NullPointerException.class, () -> IndexAwareContext.builder(null));
    }

    // Without a lookup, a context parses mappings itself, through a cache of its own.
    public void testBuilderDefaultParsesFieldMappings() {
        IndexAwareContext context = IndexAwareContext.builder(Map.of("my-index", indexWithMapping("my-index", TITLE_TEXT))).build();

        assertEquals(Map.of("title", Map.of("type", "text")), context.getFieldMappings("my-index"));
    }

    private static IndexAwareContext contextFor(Map<String, IndexMetadata> targetIndices, IndexMappingSourceCache cache) {
        return IndexAwareContext.builder(targetIndices).fieldMappingsLookup(cache::getFieldMappings).build();
    }

    private static IndexAwareContext contextAllowingPartialResults(boolean allowPartialSearchResults) {
        return IndexAwareContext.builder(Collections.emptyMap()).allowPartialSearchResults(allowPartialSearchResults).build();
    }

    /** An index whose mapping is {@code mapping}, the body a create-index request would send. */
    private static IndexMetadata indexWithMapping(String name, String mapping) {
        try {
            return IndexMetadata.builder(name)
                // A UUID of its own, as every real index has: the mapping cache is keyed by it.
                .settings(settings(Version.CURRENT).put(IndexMetadata.SETTING_INDEX_UUID, name + "-uuid"))
                .putMapping(mapping)
                .numberOfShards(1)
                .numberOfReplicas(0)
                .build();
        } catch (IOException e) {
            throw new AssertionError("could not parse the mapping of " + name, e);
        }
    }
}
