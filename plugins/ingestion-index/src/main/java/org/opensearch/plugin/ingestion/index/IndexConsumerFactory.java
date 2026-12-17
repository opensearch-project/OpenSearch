/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.index;

import org.opensearch.OpenSearchParseException;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexAbstraction;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IngestionSource;
import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.common.Booleans;
import org.opensearch.common.regex.Regex;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.IngestionConsumerFactory;
import org.opensearch.index.IngestionShardConsumer;
import org.opensearch.index.mapper.SourceFieldMapper;
import org.opensearch.transport.client.Client;

import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Factory for creating consumers that read from a source index.
 * <p>
 * The consumer runs without the identity of the user who created the target index, so the source is gated here: it must
 * match {@link IndexPlugin#ALLOWED_SOURCE_INDICES} and must not be a hidden or system index.
 * <p>
 * Configuration errors (a missing or mistyped source, a different shard count, an alias, a source that does not store
 * {@code _source}) yield an {@link IndexConfigErrorConsumer}, so the shard pauses and a settings update reinitializes it.
 * Conditions that can clear by themselves (source not yet allowed, node client, cluster state or source primary not
 * available) are thrown, so the poller retries.
 */
public class IndexConsumerFactory implements IngestionConsumerFactory<IngestionShardConsumer<IndexOffset, IndexMessage>, IndexOffset> {

    private final Supplier<Client> clientSupplier;
    private final Supplier<ClusterState> stateSupplier;
    private final Supplier<List<String>> allowedSourcesSupplier;

    /**
     * Constructor.
     * @param clientSupplier supplies the node client, which is only available once the node has started
     * @param stateSupplier supplies the current cluster state
     * @param allowedSourcesSupplier supplies the patterns of the source indices that may be read
     */
    public IndexConsumerFactory(
        Supplier<Client> clientSupplier,
        Supplier<ClusterState> stateSupplier,
        Supplier<List<String>> allowedSourcesSupplier
    ) {
        this.clientSupplier = clientSupplier;
        this.stateSupplier = stateSupplier;
        this.allowedSourcesSupplier = allowedSourcesSupplier;
    }

    @Override
    public IngestionShardConsumer<IndexOffset, IndexMessage> createShardConsumer(
        String clientId,
        int shardId,
        IndexMetadata indexMetadata
    ) {
        IngestionSource ingestionSource = indexMetadata.getIngestionSource();
        IndexSourceConfig config;
        try {
            config = new IndexSourceConfig(ingestionSource.getMaxPollSize(), ingestionSource.params());
            if (config.getSourceIndex().equals(indexMetadata.getIndex().getName())) {
                throw new IllegalArgumentException("[" + IndexSourceConfig.PROP_SOURCE_INDEX + "] must not be the ingesting index itself");
            }
        } catch (IllegalArgumentException | OpenSearchParseException e) {
            return new IndexConfigErrorConsumer(shardId, e);
        }
        String sourceName = config.getSourceIndex();
        // not a configuration error: the setting is dynamic and the retry picks up a change of it
        if (Regex.simpleMatch(allowedSourcesSupplier.get(), sourceName) == false) {
            throw new IllegalArgumentException(
                "source index ["
                    + sourceName
                    + "] is not allowed; add it to the ["
                    + IndexPlugin.ALLOWED_SOURCE_INDICES.getKey()
                    + "] cluster setting"
            );
        }
        final IndexMetadata source;
        try {
            source = validateSource(sourceName, indexMetadata);
            // a page larger than the source's result window fails every search, which would pause the shard for good
            int maxResultWindow = IndexSettings.MAX_RESULT_WINDOW_SETTING.get(source.getSettings());
            config = new IndexSourceConfig(ingestionSource.getMaxPollSize(), maxResultWindow, ingestionSource.params());
        } catch (IllegalArgumentException | IndexNotFoundException | OpenSearchParseException e) {
            return new IndexConfigErrorConsumer(shardId, e);
        }
        Client client = clientSupplier.get();
        if (client == null) {
            throw new IllegalStateException("the node client is not available yet");
        }
        IndexPartitionConsumer consumer = new IndexPartitionConsumer(
            client,
            config,
            shardId,
            allowedSourcesSupplier,
            source.getIndexUUID()
        );
        // fail here, so that the poller retries the initialization, rather than at the first read
        consumer.verifyAvailable();
        return consumer;
    }

    private IndexMetadata validateSource(String sourceName, IndexMetadata target) {
        ClusterState state = stateSupplier.get();
        if (state == null) {
            // thrown as is (not a configuration error): the node is still starting
            throw new IllegalStateException("the cluster state is not available yet");
        }
        IndexAbstraction abstraction = state.metadata().getIndicesLookup().get(sourceName);
        if (abstraction == null) {
            throw new IndexNotFoundException(sourceName);
        }
        if (abstraction.getType() != IndexAbstraction.Type.CONCRETE_INDEX) {
            throw new IllegalArgumentException("source index [" + sourceName + "] must be a concrete index, not an alias or data stream");
        }
        IndexMetadata source = state.metadata().index(sourceName);
        if (source.isSystem() || abstraction.isHidden()) {
            throw new IllegalArgumentException("source index [" + sourceName + "] must not be a hidden or system index");
        }
        if (source.getNumberOfShards() != target.getNumberOfShards() || source.getRoutingNumShards() != target.getRoutingNumShards()) {
            throw new IllegalArgumentException(
                "source index ["
                    + sourceName
                    + "] must have the same number of shards as the target ("
                    + source.getNumberOfShards()
                    + " vs "
                    + target.getNumberOfShards()
                    + ")"
            );
        }
        if (isSourceStored(source) == false) {
            throw new IllegalArgumentException("source index [" + sourceName + "] must store _source, but [_source.enabled] is false");
        }
        return source;
    }

    private static boolean isSourceStored(IndexMetadata index) {
        MappingMetadata mapping = index.mapping();
        if (mapping == null) {
            return true;
        }
        Object sourceMapping = mapping.sourceAsMap().get(SourceFieldMapper.NAME);
        if (sourceMapping instanceof Map<?, ?> sourceSettings) {
            Object enabled = sourceSettings.get("enabled");
            return enabled == null || Booleans.parseBoolean(enabled.toString(), true);
        }
        return true;
    }

    @Override
    public IndexOffset parsePointerFromString(String pointer) {
        return new IndexOffset(Long.parseLong(pointer));
    }
}
