/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.fs;

import org.opensearch.action.admin.indices.shrink.ResizeType;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.util.Collection;
import java.util.List;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsString;

/**
 * Checks that the configuration of write-enabled pull-based indices is validated when an index is created, when its
 * settings are updated, and when it is resized, with values from the request or from a template.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
public class WriteEnabledIndexConfigIT extends OpenSearchIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(FilePlugin.class);
    }

    public void testASourceWithoutAWriterIsRejectedAtCreation() {
        internalCluster().startNode();
        // no plugin providing a kafka writer is installed in this cluster
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> prepareCreate("orders").setSettings(fileIndex().put("index.ingestion_source.type", "kafka")).get()
        );
        assertThat(e.getMessage(), containsString("no writer is registered for ingestion source type [kafka]"));
    }

    public void testAConflictingSettingFromATemplateIsRejected() {
        internalCluster().startNode();
        assertAcked(
            client().admin()
                .indices()
                .preparePutTemplate("raw")
                .setPatterns(List.of("orders*"))
                .setSettings(Settings.builder().put("index.ingestion_source.mapper_type", "raw_payload"))
                .get()
        );
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> prepareCreate("orders").setSettings(fileIndex()).get()
        );
        assertThat(e.getMessage(), containsString("requires [index.ingestion_source.mapper_type] [default], got [raw_payload]"));
    }

    public void testEnablingWritesLaterIsChecked() {
        internalCluster().startNode();
        assertAcked(
            prepareCreate("orders").setSettings(
                fileIndex().put("index.ingestion_source.write.enabled", false).put("index.ingestion_source.mapper_type", "raw_payload")
            )
        );
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> client().admin()
                .indices()
                .prepareUpdateSettings("orders")
                .setSettings(Settings.builder().put("index.ingestion_source.write.enabled", true))
                .get()
        );
        assertThat(e.getMessage(), containsString("requires [index.ingestion_source.mapper_type] [default], got [raw_payload]"));
    }

    public void testAWellConfiguredIndexIsAccepted() {
        internalCluster().startNode();
        assertAcked(prepareCreate("orders").setSettings(fileIndex()));
        // and writes can be turned off and on again
        assertAcked(
            client().admin()
                .indices()
                .prepareUpdateSettings("orders")
                .setSettings(Settings.builder().put("index.ingestion_source.write.enabled", false))
                .get()
        );
        assertAcked(
            client().admin()
                .indices()
                .prepareUpdateSettings("orders")
                .setSettings(Settings.builder().put("index.ingestion_source.write.enabled", true))
                .get()
        );
    }

    public void testResizingAWriteEnabledIndexIsRejected() {
        internalCluster().startNode();
        assertAcked(prepareCreate("orders").setSettings(fileIndex().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 2)));
        ensureGreen("orders");
        // resizing needs a write block on the source
        assertAcked(
            client().admin().indices().prepareUpdateSettings("orders").setSettings(Settings.builder().put("index.blocks.write", true)).get()
        );

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> client().admin()
                .indices()
                .prepareResizeIndex("orders", "orders-split")
                .setResizeType(ResizeType.SPLIT)
                .setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 4).build())
                .get()
        );
        assertThat(e.getMessage(), containsString("cannot split write-enabled pull-based index [orders]"));

        e = expectThrows(
            IllegalArgumentException.class,
            () -> client().admin()
                .indices()
                .prepareResizeIndex("orders", "orders-shrink")
                .setResizeType(ResizeType.SHRINK)
                .setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1).build())
                .get()
        );
        assertThat(e.getMessage(), containsString("cannot shrink write-enabled pull-based index [orders]"));

        // a clone keeps the shard count, but would read and write the same stream as the original
        e = expectThrows(
            IllegalArgumentException.class,
            () -> client().admin().indices().prepareResizeIndex("orders", "orders-clone").setResizeType(ResizeType.CLONE).get()
        );
        assertThat(e.getMessage(), containsString("cannot clone write-enabled pull-based index [orders]"));
        assertThat(e.getMessage(), containsString("would read and write the same stream as the original"));
    }

    public void testEnablingWritesInAResizeRequestIsRejected() {
        internalCluster().startNode();
        assertAcked(
            prepareCreate("logs").setSettings(
                fileIndex().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 2).put("index.ingestion_source.write.enabled", false)
            )
        );
        ensureGreen("logs");
        assertAcked(
            client().admin().indices().prepareUpdateSettings("logs").setSettings(Settings.builder().put("index.blocks.write", true)).get()
        );

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> client().admin()
                .indices()
                .prepareResizeIndex("logs", "logs-split")
                .setResizeType(ResizeType.SPLIT)
                .setSettings(
                    Settings.builder()
                        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 4)
                        // not copied from the source; without it the split would fail for another reason
                        .put("index.replication.type", "SEGMENT")
                        .put("index.ingestion_source.write.enabled", true)
                        .build()
                )
                .get()
        );
        assertThat(e.getMessage(), containsString("cannot split pull-based index [logs] into a write-enabled index"));
    }

    private Settings.Builder fileIndex() {
        return Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .put("index.replication.type", "SEGMENT")
            .put("index.ingestion_source.type", "FILE")
            .put("index.ingestion_source.pointer.init.reset", "earliest")
            .put("index.ingestion_source.param.stream", "stream")
            .put("index.ingestion_source.param.base_directory", createTempDir().toString())
            .put("index.ingestion_source.write.enabled", true);
    }
}
