/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.indices.pollingingest;

import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.logging.DeprecationLogger;
import org.opensearch.common.logging.HeaderWarning;
import org.opensearch.index.IndexCreationValidator;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.mapper.DocumentMapper;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.mapper.ObjectMapper;

import java.util.Locale;
import java.util.Set;

/**
 * Warns about pull-based indices whose mappings leave fields unmapped. Pull-based shards never save dynamic mapping
 * updates, so fields that are not mapped explicitly cannot be searched, and an index without mappings is found only by
 * queries such as {@code match_all}. Runs on index creation, after templates are applied, and on mapping updates. Such
 * indices will be rejected in a future major version.
 *
 * @opensearch.internal
 */
public class IngestionMappingValidator implements IndexCreationValidator {

    private static final DeprecationLogger deprecationLogger = DeprecationLogger.getLogger(IngestionMappingValidator.class);

    // dynamic values that add fields while parsing, which pull-based shards never save
    private static final Set<ObjectMapper.Dynamic> ADDS_FIELDS = Set.of(
        ObjectMapper.Dynamic.TRUE,
        ObjectMapper.Dynamic.STRICT_ALLOW_TEMPLATES,
        ObjectMapper.Dynamic.FALSE_ALLOW_TEMPLATES
    );

    @Override
    public void validate(MapperService mapperService, IndexSettings indexSettings) {
        IndexMetadata indexMetadata = indexSettings.getIndexMetadata();
        if (indexMetadata.useIngestionSource() == false) {
            return;
        }
        // a resized index gets the source index's mappings later
        if (IndexMetadata.INDEX_RESIZE_SOURCE_UUID.exists(indexSettings.getSettings())) {
            return;
        }
        String index = indexMetadata.getIndex().getName();
        DocumentMapper documentMapper = mapperService.documentMapper();
        // fields matching dynamic_properties are indexed without a mapping update, which needs dynamic to stay enabled
        if (documentMapper != null && documentMapper.root().dynamicProperties().length > 0) {
            return;
        }
        if (documentMapper == null || documentMapper.root().iterator().hasNext() == false) {
            warn(
                "no_mappings",
                "index ["
                    + index
                    + "] has no mapped fields: pull-based ingestion does not add fields from documents, so only queries such as "
                    + "[match_all] find them; map the fields and set [dynamic] to [strict] or [false]"
            );
            return;
        }
        if (documentMapper.root().dynamic() == null) {
            warn(
                "default_dynamic",
                "index ["
                    + index
                    + "] leaves [dynamic] at its default: pull-based ingestion does not add fields from documents, so unmapped "
                    + "fields are not searchable; set [dynamic] to [strict] or [false]"
            );
        }
        checkDynamic(index, "dynamic", documentMapper.root().dynamic());
        for (ObjectMapper objectMapper : documentMapper.objectMappers().values()) {
            checkDynamic(index, objectMapper.fullPath() + ".dynamic", objectMapper.dynamic());
        }
    }

    private static void checkDynamic(String index, String path, ObjectMapper.Dynamic dynamic) {
        if (dynamic != null && ADDS_FIELDS.contains(dynamic)) {
            warn(
                "dynamic",
                "index ["
                    + index
                    + "] sets ["
                    + path
                    + "] to ["
                    + dynamic.name().toLowerCase(Locale.ROOT)
                    + "]: pull-based ingestion does not add fields from documents, so unmapped fields are not searchable; "
                    + "set it to [strict] or [false]"
            );
        }
    }

    // the header goes on every request; the deprecation log is rate-limited per key
    private static void warn(String key, String message) {
        String warning = message + ". This will be rejected in a future major version.";
        HeaderWarning.addWarning(warning);
        deprecationLogger.deprecate("pull_based_ingestion_" + key, warning);
    }
}
