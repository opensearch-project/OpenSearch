/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.indices.pollingingest;

import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.mapper.MapperServiceTestCase;

import java.io.IOException;

public class IngestionMappingValidatorTests extends MapperServiceTestCase {

    private final IngestionMappingValidator validator = new IngestionMappingValidator();

    private static final Settings PULL_BASED = Settings.builder()
        .put(IndexMetadata.INGESTION_SOURCE_TYPE_SETTING.getKey(), "kafka")
        .put(IndexMetadata.INDEX_REPLICATION_TYPE_SETTING.getKey(), "SEGMENT")
        .build();

    private static final String UNMAPPED = "pull-based ingestion does not add fields from documents, so unmapped fields are not searchable";
    private static final String FUTURE = ". This will be rejected in a future major version.";

    public void testNoMappedFieldsWarns() throws IOException {
        for (XContentBuilder mapping : new XContentBuilder[] { topMapping(b -> {}), topMapping(b -> b.field("dynamic", "strict")) }) {
            validate(createMapperService(PULL_BASED, mapping));
            assertWarnings(
                "index [index] has no mapped fields: pull-based ingestion does not add fields from documents, so only queries such as "
                    + "[match_all] find them; map the fields and set [dynamic] to [strict] or [false]"
                    + FUTURE
            );
        }
    }

    public void testTheDefaultDynamicWarns() throws IOException {
        validate(createMapperService(PULL_BASED, mappingWithName(null)));
        assertWarnings("index [index] leaves [dynamic] at its default: " + UNMAPPED + "; set [dynamic] to [strict] or [false]" + FUTURE);
    }

    public void testDynamicValuesThatAddFieldsWarn() throws IOException {
        for (String dynamic : new String[] { "true", "strict_allow_templates", "false_allow_templates" }) {
            validate(createMapperService(PULL_BASED, mappingWithName(dynamic)));
            assertWarnings("index [index] sets [dynamic] to [" + dynamic + "]: " + UNMAPPED + "; set it to [strict] or [false]" + FUTURE);
        }
    }

    public void testAnObjectFieldThatAddsFieldsWarns() throws IOException {
        // turns dynamic mapping back on under a strict root
        validate(createMapperService(PULL_BASED, topMapping(b -> {
            b.field("dynamic", "strict");
            b.startObject("properties");
            b.startObject("address").field("type", "object").field("dynamic", "true");
            b.startObject("properties").startObject("city").field("type", "keyword").endObject().endObject();
            b.endObject();
            b.endObject();
        })));
        assertWarnings("index [index] sets [address.dynamic] to [true]: " + UNMAPPED + "; set it to [strict] or [false]" + FUTURE);
    }

    public void testStrictAndFalseDoNotWarn() throws IOException {
        for (String dynamic : new String[] { "strict", "false" }) {
            validate(createMapperService(PULL_BASED, mappingWithName(dynamic)));
        }
        // the test framework fails on unexpected warnings
    }

    public void testDynamicPropertiesDoNotWarn() throws IOException {
        // only dynamic_properties, and dynamic_properties with dynamic at its default, which they need
        validate(
            createMapperService(
                PULL_BASED,
                topMapping(b -> b.startObject("dynamic_properties").startObject("*_i").field("type", "integer").endObject().endObject())
            )
        );
        validate(createMapperService(PULL_BASED, topMapping(b -> {
            b.startObject("dynamic_properties").startObject("*_i").field("type", "integer").endObject().endObject();
            b.startObject("properties").startObject("name").field("type", "keyword").endObject().endObject();
        })));
        // the test framework fails on unexpected warnings
    }

    public void testIndicesWithoutAnIngestionSourceAreNotChecked() throws IOException {
        validate(createMapperService(Settings.EMPTY, topMapping(b -> b.field("dynamic", "true"))));
    }

    public void testResizedIndicesAreNotChecked() throws IOException {
        Settings resized = Settings.builder().put(PULL_BASED).put(IndexMetadata.INDEX_RESIZE_SOURCE_UUID.getKey(), "uuid").build();
        validate(createMapperService(resized, topMapping(b -> {})));
    }

    private void validate(MapperService mapperService) {
        validator.validate(mapperService, mapperService.getIndexSettings());
    }

    private XContentBuilder mappingWithName(String dynamic) throws IOException {
        return topMapping(b -> {
            if (dynamic != null) {
                b.field("dynamic", dynamic);
            }
            b.startObject("properties").startObject("name").field("type", "keyword").endObject().endObject();
        });
    }
}
