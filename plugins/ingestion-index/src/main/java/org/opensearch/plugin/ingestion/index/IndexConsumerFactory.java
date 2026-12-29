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
import org.opensearch.common.unit.TimeValue;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.IngestionConsumerFactory;
import org.opensearch.index.IngestionShardConsumer;
import org.opensearch.index.mapper.SourceFieldMapper;
import org.opensearch.transport.client.Client;

import java.util.Map;
import java.util.function.Supplier;

import static org.opensearch.plugin.ingestion.index.IndexIngestionPlugin.ALLOW_AS_SOURCE;

/**
 * Factory for creating consumers that read from a source index.
 * <p>
 * The consumer runs without the identity of the user who created the target index, so the source is gated twice: when
 * the source is set, {@link SourceReadAccessFilter} requires the user to be able to read it; and here, it must have
 * {@link IndexIngestionPlugin#ALLOW_AS_SOURCE} enabled and must not be a hidden or system index.
 * <p>
 * Configuration errors (a missing or mistyped source, a different shard count, an alias, a source that does not store
 * {@code _source}) yield an {@link IndexConfigErrorConsumer}, so the shard pauses and a settings update reinitializes it.
 * Conditions that can clear by themselves (source not yet allowed, node client, cluster state or source primary not
 * available) are thrown, so the poller retries.
 */
public class IndexConsumerFactory implements IngestionConsumerFactory<IngestionShardConsumer<IndexOffset, IndexMessage>, IndexOffset> {

    private final Supplier<Client> clientSupplier;
    private final Supplier<ClusterState> stateSupplier;

    /**
     * Constructor.
     * @param clientSupplier supplies the node client, which is only available once the node has started
     * @param stateSupplier supplies the current cluster state
     */
    public IndexConsumerFactory(Supplier<Client> clientSupplier, Supplier<ClusterState> stateSupplier) {
        this.clientSupplier = clientSupplier;
        this.stateSupplier = stateSupplier;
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
        final IndexMetadata source;
        try {
            source = validateSource(sourceName, indexMetadata);
            // a page larger than the source's result window fails every search, which would pause the shard for good
            int maxResultWindow = IndexSettings.MAX_RESULT_WINDOW_SETTING.get(source.getSettings());
            config = new IndexSourceConfig(ingestionSource.getMaxPollSize(), maxResultWindow, ingestionSource.params());
        } catch (IllegalArgumentException | IndexNotFoundException | OpenSearchParseException e) {
            return new IndexConfigErrorConsumer(shardId, e);
        }
        // not a configuration error: the setting is dynamic and the retry picks up a change of it
        if (ALLOW_AS_SOURCE.get(source.getSettings()) == false) {
            throw new IllegalArgumentException(
                "source index [" + sourceName + "] is not allowed; set [" + ALLOW_AS_SOURCE.getKey() + "] to true on it"
            );
        }
        Client client = clientSupplier.get();
        if (client == null) {
            throw new IllegalStateException("the node client is not available yet");
        }
        IndexPartitionConsumer consumer = new IndexPartitionConsumer(
            client,
            config,
            shardId,
            () -> isAllowed(sourceName),
            source.getIndexUUID(),
            () -> refreshInterval(sourceName)
        );
        // fail here, so that the poller retries the initialization, rather than at the first read
        consumer.verifyAvailable();
        return consumer;
    }

    // read from the current cluster state: the setting is dynamic
    private TimeValue refreshInterval(String sourceName) {
        ClusterState state = stateSupplier.get();
        IndexMetadata source = state == null ? null : state.metadata().index(sourceName);
        return source == null
            ? IndexSettings.DEFAULT_REFRESH_INTERVAL
            : IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.get(source.getSettings());
    }

    // read from the current cluster state, so that revoking access takes effect on shards that are already running
    private boolean isAllowed(String sourceName) {
        ClusterState state = stateSupplier.get();
        IndexMetadata source = state == null ? null : state.metadata().index(sourceName);
        return source != null && ALLOW_AS_SOURCE.get(source.getSettings());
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
