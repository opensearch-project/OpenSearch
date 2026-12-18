/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.index;

import org.opensearch.Version;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.index.IngestionShardConsumer;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.transport.client.Client;

import static org.mockito.Mockito.mock;

public class IndexConsumerFactoryTests extends OpenSearchTestCase {

    private static IndexMetadata metadata(String indexName, String sourceIndex) {
        Settings.Builder settings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .put("index.replication.type", "SEGMENT")
            .put("index.ingestion_source.type", "INDEX")
            .put("index.ingestion_source.pointer.init.reset", "earliest");
        if (sourceIndex != null) {
            settings.put("index.ingestion_source.param.source_index", sourceIndex);
        }
        return IndexMetadata.builder(indexName).settings(settings).build();
    }

    private static IndexMetadata source(String name, int shards, boolean hidden, boolean system) {
        return source(name, shards, hidden, system, true);
    }

    private static IndexMetadata source(String name, int shards, boolean hidden, boolean system, boolean allowed) {
        return IndexMetadata.builder(name)
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, shards)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_INDEX_HIDDEN, hidden)
                    .put(IndexIngestionPlugin.ALLOW_AS_SOURCE.getKey(), allowed)
            )
            .system(system)
            .build();
    }

    private static IndexConsumerFactory factory(IndexMetadata... indices) {
        Metadata.Builder metadata = Metadata.builder();
        for (IndexMetadata index : indices) {
            metadata.put(index, false);
        }
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT).metadata(metadata).build();
        return new IndexConsumerFactory(() -> mock(Client.class), () -> state);
    }

    private IllegalArgumentException rejected(IndexConsumerFactory factory, String target, String source) {
        return expectThrows(IllegalArgumentException.class, () -> factory.createShardConsumer("client", 0, metadata(target, source)));
    }

    /** The message of the error a consumer reports on its first read, for a configuration error. */
    private String configError(IndexConsumerFactory factory, String target, String source) {
        IngestionShardConsumer<IndexOffset, IndexMessage> consumer = factory.createShardConsumer("client", 0, metadata(target, source));
        assertTrue(consumer instanceof IndexConfigErrorConsumer);
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> consumer.readNext(10, 100));
        expectThrows(IllegalStateException.class, consumer::latestPointer);
        assertEquals(-1, consumer.getPointerBasedLag(new IndexOffset(0)));
        return e.getMessage();
    }

    public void testParsePointerFromString() {
        IndexConsumerFactory factory = factory();
        assertEquals(12345L, factory.parsePointerFromString("12345").getSeqNo());
        expectThrows(NumberFormatException.class, () -> factory.parsePointerFromString("abc"));
    }

    public void testSourceIndexIsRequired() {
        IndexConsumerFactory factory = factory();
        IngestionShardConsumer<IndexOffset, IndexMessage> consumer = factory.createShardConsumer("client", 0, metadata("dst", null));
        assertTrue(consumer instanceof IndexConfigErrorConsumer);
    }

    public void testSourceIndexMustDifferFromTarget() {
        assertTrue(configError(factory(), "same", "same").contains("itself"));
    }

    public void testSourceMustAllowBeingRead() {
        IllegalArgumentException e = rejected(factory(source("src", 1, false, false, false)), "dst", "src");
        assertTrue(e.getMessage().contains("not allowed"));
        assertTrue(e.getMessage().contains(IndexIngestionPlugin.ALLOW_AS_SOURCE.getKey()));
    }

    public void testNothingIsAllowedByDefault() {
        IndexMetadata notConfigured = IndexMetadata.builder("src")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            )
            .build();
        assertTrue(rejected(factory(notConfigured), "dst", "src").getMessage().contains("not allowed"));
    }

    public void testHiddenAndSystemSourcesAreRejectedEvenWhenAllowed() {
        IndexConsumerFactory factory = factory(source("hid", 1, true, false), source(".sys", 1, false, true));
        assertTrue(configError(factory, "dst", "hid").contains("hidden or system"));
        assertTrue(configError(factory, "dst", ".sys").contains("hidden or system"));
    }

    public void testMissingSource() {
        IndexConsumerFactory factory = factory();
        assertTrue(configError(factory, "dst", "src").contains("no such index"));
    }

    public void testWildcardSourceIsRejected() {
        IndexConsumerFactory factory = factory(source("src", 1, false, false));
        assertTrue(configError(factory, "dst", "s*").contains("no such index"));
    }

    public void testAliasSourceIsRejected() {
        IndexMetadata aliased = IndexMetadata.builder("real")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            )
            .putAlias(org.opensearch.cluster.metadata.AliasMetadata.builder("src"))
            .build();
        assertTrue(configError(factory(aliased), "dst", "src").contains("concrete index"));
    }

    public void testShardCountMustMatch() {
        IndexConsumerFactory factory = factory(source("src", 3, false, false));
        assertTrue(configError(factory, "dst", "src").contains("same number of shards"));
    }

    public void testClientNotAvailable() {
        Metadata.Builder metadata = Metadata.builder().put(source("src", 1, false, false), false);
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT).metadata(metadata).build();
        IndexConsumerFactory factory = new IndexConsumerFactory(() -> null, () -> state);
        expectThrows(IllegalStateException.class, () -> factory.createShardConsumer("client", 0, metadata("dst", "src")));
    }

    public void testSourceThatDoesNotStoreSourceIsRejected() throws Exception {
        IndexMetadata noSource = IndexMetadata.builder("src")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            )
            .putMapping("{\"_source\":{\"enabled\":false}}")
            .build();
        assertTrue(configError(factory(noSource), "dst", "src").contains("must store _source"));
    }

    public void testClusterStateNotAvailable() {
        IndexConsumerFactory factory = new IndexConsumerFactory(() -> mock(Client.class), () -> null);
        // thrown, not a configuration error: the poller retries until the node has started
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> factory.createShardConsumer("client", 0, metadata("dst", "src"))
        );
        assertTrue(e.getMessage().contains("cluster state"));
    }

    public void testNullMetadata() {
        IndexConsumerFactory factory = factory();
        expectThrows(NullPointerException.class, () -> factory.createShardConsumer("client", 0, (IndexMetadata) null));
    }
}
