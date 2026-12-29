/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.metadata;

import org.opensearch.common.Nullable;
import org.opensearch.common.settings.Settings;
import org.opensearch.indices.pollingingest.mappers.IngestionMessageMapper;

import java.util.Locale;
import java.util.Set;

/**
 * Checks the configuration of pull-based indices with {@code index.ingestion_source.write.enabled}, whose writes go to
 * the stream partition with the shard's number. Run on the settings an index will have after a create or an update,
 * so the result does not depend on whether a value came from a template or the request.
 */
public final class WriteEnabledIndexValidator {

    private static final String WRITE_ENABLED = IndexMetadata.INGESTION_SOURCE_WRITE_ENABLED_SETTING.getKey();

    private WriteEnabledIndexValidator() {}

    /**
     * Rejects write-enabled settings whose writes could not keep partition = shard or be read by the shards.
     *
     * @param settings    the index settings after the create or update
     * @param writerTypes the upper-case ingestion source types with a registered writer, or {@code null} to skip that check
     * @throws IllegalArgumentException if writes are enabled on an index that cannot take them
     */
    public static void validate(Settings settings, @Nullable Set<String> writerTypes) {
        if (IndexMetadata.INGESTION_SOURCE_WRITE_ENABLED_SETTING.get(settings) == false) {
            return;
        }
        String type = IndexMetadata.INGESTION_SOURCE_TYPE_SETTING.get(settings);
        if (IndexMetadata.NONE_INGESTION_SOURCE_TYPE.equals(type)) {
            throw new IllegalArgumentException("[" + WRITE_ENABLED + "] is only supported on pull-based indices");
        }
        if (writerTypes != null && writerTypes.contains(type.toUpperCase(Locale.ROOT)) == false) {
            throw new IllegalArgumentException(
                "["
                    + WRITE_ENABLED
                    + "] requires a source with a writer, but no writer is registered for ingestion source type ["
                    + type
                    + "]; the plugin that provides it must be installed on the cluster-manager nodes"
            );
        }
        if (IndexMetadata.INGESTION_SOURCE_PARTITION_STRATEGY_SETTING.get(settings) == IngestionSource.SourcePartitionStrategy.MODULO) {
            throw new IllegalArgumentException(
                "["
                    + WRITE_ENABLED
                    + "] is not supported with ["
                    + IndexMetadata.SETTING_INGESTION_SOURCE_PARTITION_STRATEGY
                    + "] [modulo]: writes go to the partition with the shard's number"
            );
        }
        IngestionMessageMapper.MapperType mapperType = IndexMetadata.INGESTION_SOURCE_MAPPER_TYPE_SETTING.get(settings);
        if (mapperType != IngestionMessageMapper.MapperType.DEFAULT) {
            throw new IllegalArgumentException(
                "["
                    + WRITE_ENABLED
                    + "] requires ["
                    + IndexMetadata.SETTING_INGESTION_SOURCE_MAPPER_TYPE
                    + "] [default], got ["
                    + mapperType.getName()
                    + "]"
            );
        }
        int routingPartitionSize = IndexMetadata.INDEX_ROUTING_PARTITION_SIZE_SETTING.get(settings);
        if (routingPartitionSize > 1) {
            throw new IllegalArgumentException(
                "["
                    + WRITE_ENABLED
                    + "] is not supported with ["
                    + IndexMetadata.SETTING_ROUTING_PARTITION_SIZE
                    + "] ["
                    + routingPartitionSize
                    + "]: each document must go to a single shard"
            );
        }
    }

    /**
     * Rejects resizing a write-enabled index, or resizing into one by enabling writes in the request. Split and shrink
     * change the number of shards, which breaks the mapping of shards to stream partitions; a clone copies the ingestion
     * settings, so it would read and write the same stream as the original.
     *
     * @param source         the index being resized
     * @param targetSettings the settings given in the resize request
     * @param resize         the resize operation: split, shrink or clone
     * @throws IllegalArgumentException if the source or the target is write-enabled
     */
    public static void validateResize(IndexMetadata source, Settings targetSettings, String resize) {
        boolean sourceWrites = IndexMetadata.INGESTION_SOURCE_WRITE_ENABLED_SETTING.get(source.getSettings());
        boolean targetWrites = IndexMetadata.INGESTION_SOURCE_WRITE_ENABLED_SETTING.exists(targetSettings)
            && IndexMetadata.INGESTION_SOURCE_WRITE_ENABLED_SETTING.get(targetSettings);
        if (sourceWrites || targetWrites) {
            String reason = "clone".equals(resize)
                ? "the copy would read and write the same stream as the original"
                : "changing the number of shards breaks the mapping of shards to stream partitions";
            String name = source.getIndex().getName();
            String what = sourceWrites
                ? "write-enabled pull-based index [" + name + "]"
                : "pull-based index [" + name + "] into a write-enabled index";
            throw new IllegalArgumentException("cannot " + resize + " " + what + ": " + reason);
        }
    }
}
