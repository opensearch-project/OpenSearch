/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.metadata;

import org.opensearch.common.settings.Settings;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Set;

public class WriteEnabledIndexValidatorTests extends OpenSearchTestCase {

    private static final Set<String> WRITER_TYPES = Set.of("FILE", "KAFKA");

    public void testAWellConfiguredIndexIsAccepted() {
        WriteEnabledIndexValidator.validate(writeEnabled("kafka").build(), WRITER_TYPES);
        WriteEnabledIndexValidator.validate(
            writeEnabled("kafka").put("index.ingestion_source.source_partition_strategy", "simple")
                .put("index.ingestion_source.mapper_type", "default")
                .put("index.routing_partition_size", 1)
                .build(),
            WRITER_TYPES
        );
    }

    public void testIndicesWithoutWritesAreNotChecked() {
        Settings settings = Settings.builder()
            .put("index.ingestion_source.type", "hive")
            .put("index.ingestion_source.mapper_type", "raw_payload")
            .put("index.ingestion_source.source_partition_strategy", "modulo")
            .put("index.routing_partition_size", 2)
            .build();
        WriteEnabledIndexValidator.validate(settings, WRITER_TYPES);
        WriteEnabledIndexValidator.validate(
            Settings.builder().put(settings).put("index.ingestion_source.write.enabled", false).build(),
            WRITER_TYPES
        );
    }

    public void testASourceWithoutAWriterIsRejected() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> WriteEnabledIndexValidator.validate(writeEnabled("hive").build(), WRITER_TYPES)
        );
        assertEquals(
            "[index.ingestion_source.write.enabled] requires a source with a writer, but no writer is registered for ingestion source "
                + "type [hive]; the plugin that provides it must be installed on the cluster-manager nodes",
            e.getMessage()
        );
    }

    public void testWritesNeedAPullBasedIndex() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> WriteEnabledIndexValidator.validate(
                Settings.builder().put("index.ingestion_source.write.enabled", true).build(),
                WRITER_TYPES
            )
        );
        assertEquals("[index.ingestion_source.write.enabled] is only supported on pull-based indices", e.getMessage());
    }

    public void testWriterTypesAreNotCheckedWhenUnknown() {
        // without the registered writer types, the other rules still apply
        WriteEnabledIndexValidator.validate(writeEnabled("hive").build(), null);
        expectThrows(
            IllegalArgumentException.class,
            () -> WriteEnabledIndexValidator.validate(writeEnabled("hive").put("index.routing_partition_size", 2).build(), null)
        );
    }

    public void testTheModuloPartitionStrategyIsRejected() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> WriteEnabledIndexValidator.validate(
                writeEnabled("kafka").put("index.ingestion_source.source_partition_strategy", "modulo").build(),
                WRITER_TYPES
            )
        );
        assertEquals(
            "[index.ingestion_source.write.enabled] is not supported with [index.ingestion_source.source_partition_strategy] [modulo]: "
                + "writes go to the partition with the shard's number",
            e.getMessage()
        );
    }

    public void testANonDefaultMapperIsRejected() {
        for (String mapper : new String[] { "raw_payload", "field_mapping" }) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> WriteEnabledIndexValidator.validate(
                    writeEnabled("kafka").put("index.ingestion_source.mapper_type", mapper).build(),
                    WRITER_TYPES
                )
            );
            assertEquals(
                "[index.ingestion_source.write.enabled] requires [index.ingestion_source.mapper_type] [default], got [" + mapper + "]",
                e.getMessage()
            );
        }
    }

    public void testARoutingPartitionSizeAboveOneIsRejected() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> WriteEnabledIndexValidator.validate(writeEnabled("kafka").put("index.routing_partition_size", 2).build(), WRITER_TYPES)
        );
        assertEquals(
            "[index.ingestion_source.write.enabled] is not supported with [index.routing_partition_size] [2]: "
                + "each document must go to a single shard",
            e.getMessage()
        );
    }

    public void testResizingAWriteEnabledIndexIsRejected() {
        IndexMetadata index = IndexMetadata.builder("orders")
            .settings(writeEnabled("kafka").put(IndexMetadata.SETTING_VERSION_CREATED, org.opensearch.Version.CURRENT))
            .numberOfShards(4)
            .numberOfReplicas(0)
            .build();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> WriteEnabledIndexValidator.validateResize(index, Settings.EMPTY, "split")
        );
        assertEquals(
            "cannot split write-enabled pull-based index [orders]: changing the number of shards breaks the mapping of shards to "
                + "stream partitions",
            e.getMessage()
        );
        e = expectThrows(IllegalArgumentException.class, () -> WriteEnabledIndexValidator.validateResize(index, Settings.EMPTY, "clone"));
        assertEquals(
            "cannot clone write-enabled pull-based index [orders]: the copy would read and write the same stream as the original",
            e.getMessage()
        );
        // an index without writes is not affected by this check
        IndexMetadata readOnly = IndexMetadata.builder("logs")
            .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, org.opensearch.Version.CURRENT))
            .numberOfShards(4)
            .numberOfReplicas(0)
            .build();
        WriteEnabledIndexValidator.validateResize(readOnly, Settings.EMPTY, "shrink");
        WriteEnabledIndexValidator.validateResize(
            readOnly,
            Settings.builder().put("index.ingestion_source.write.enabled", false).build(),
            "split"
        );

        // turning writes on in the resize request is rejected the same way
        Settings enablingWrites = Settings.builder().put("index.ingestion_source.write.enabled", true).build();
        for (String resize : new String[] { "split", "shrink", "clone" }) {
            e = expectThrows(
                IllegalArgumentException.class,
                () -> WriteEnabledIndexValidator.validateResize(readOnly, enablingWrites, resize)
            );
            assertTrue(
                e.getMessage(),
                e.getMessage().startsWith("cannot " + resize + " pull-based index [logs] into a write-enabled index: ")
            );
        }
    }

    private static Settings.Builder writeEnabled(String type) {
        return Settings.builder().put("index.ingestion_source.type", type).put("index.ingestion_source.write.enabled", true);
    }
}
