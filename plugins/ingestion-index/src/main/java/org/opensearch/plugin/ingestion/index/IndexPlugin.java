/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.index;

import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Setting;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.env.Environment;
import org.opensearch.env.NodeEnvironment;
import org.opensearch.index.IngestionConsumerFactory;
import org.opensearch.plugins.IngestionConsumerPlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.plugins.SearchPipelinePlugin;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.script.ScriptService;
import org.opensearch.search.pipeline.Processor;
import org.opensearch.search.pipeline.SearchResponseProcessor;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.client.Client;
import org.opensearch.watcher.ResourceWatcherService;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Plugin that ingests documents from a <em>source</em> index into a <em>target</em> index using pull-based ingestion.
 * <p>
 * The source index is the permanent, append-only system of record. The target index is a searchable projection of it:
 * only the position (the source shard {@code _seq_no}) reached in each source shard is tracked, and nothing is ever
 * deleted or expired. Deletes are not supported. The plugin also provides the {@code source_from_index} search response
 * processor, which fills each hit's {@code _source} from the source index so the target index does not need to store it.
 */
public class IndexPlugin extends Plugin implements IngestionConsumerPlugin, SearchPipelinePlugin {

    /**
     * The type of the ingestion source.
     */
    public static final String TYPE = "INDEX";

    /**
     * The source indices that an {@code INDEX} ingestion may read, as names or simple patterns. Empty by default, so no
     * index can be read until an administrator allows it. Hidden and system indices are never allowed.
     */
    public static final Setting<List<String>> ALLOWED_SOURCE_INDICES = Setting.listSetting(
        "plugins.ingestion_index.allowed_source_indices",
        Collections.emptyList(),
        s -> s,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    // The ingestion consumer factories are requested before createComponents, so the client is handed over lazily.
    private final AtomicReference<Client> clientHolder = new AtomicReference<>();
    private final AtomicReference<ClusterService> clusterServiceHolder = new AtomicReference<>();

    /**
     * Constructor.
     */
    public IndexPlugin() {}

    @Override
    public Collection<Object> createComponents(
        Client client,
        ClusterService clusterService,
        ThreadPool threadPool,
        ResourceWatcherService resourceWatcherService,
        ScriptService scriptService,
        NamedXContentRegistry xContentRegistry,
        Environment environment,
        NodeEnvironment nodeEnvironment,
        NamedWriteableRegistry namedWriteableRegistry,
        IndexNameExpressionResolver indexNameExpressionResolver,
        Supplier<RepositoriesService> repositoriesServiceSupplier
    ) {
        clientHolder.set(client);
        clusterServiceHolder.set(clusterService);
        return Collections.emptyList();
    }

    @SuppressWarnings("rawtypes")
    @Override
    public Map<String, IngestionConsumerFactory> getIngestionConsumerFactories() {
        return Map.of(TYPE, new IndexConsumerFactory(clientHolder::get, () -> {
            ClusterService clusterService = clusterServiceHolder.get();
            return clusterService == null ? null : clusterService.state();
        }, () -> {
            // nothing is allowed until the node has started and the setting can be read
            ClusterService clusterService = clusterServiceHolder.get();
            return clusterService == null ? List.of() : clusterService.getClusterSettings().get(ALLOWED_SOURCE_INDICES);
        }));
    }

    @Override
    public List<Setting<?>> getSettings() {
        return List.of(ALLOWED_SOURCE_INDICES);
    }

    @Override
    public String getType() {
        return TYPE;
    }

    @Override
    public Map<String, Processor.Factory<SearchResponseProcessor>> getResponseProcessors(Parameters parameters) {
        return Map.of(SourceFromIndexResponseProcessor.TYPE, new SourceFromIndexResponseProcessor.Factory(parameters.client));
    }
}
