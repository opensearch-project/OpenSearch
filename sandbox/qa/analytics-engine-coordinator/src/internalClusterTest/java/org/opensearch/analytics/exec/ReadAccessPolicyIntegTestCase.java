/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.analytics.exec;

import org.opensearch.Version;
import org.opensearch.action.admin.indices.create.CreateIndexResponse;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.analytics.AnalyticsPlugin;
import org.opensearch.analytics.spi.AnalyticsSearchBackendPlugin;
import org.opensearch.arrow.allocator.ArrowBasePlugin;
import org.opensearch.arrow.flight.transport.FlightStreamPlugin;
import org.opensearch.be.datafusion.DataFusionPlugin;
import org.opensearch.be.lucene.LuceneAnalyticsBackendPlugin;
import org.opensearch.be.lucene.LucenePlugin;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.composite.CompositeDataFormatPlugin;
import org.opensearch.dsl.DslQueryExecutorPlugin;
import org.opensearch.index.security.IndexReadAccessPolicy;
import org.opensearch.index.security.ReadAccessPolicyProvider;
import org.opensearch.parquet.ParquetDataFormatPlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.plugins.PluginInfo;
import org.opensearch.ppl.TestPPLPlugin;
import org.opensearch.ppl.action.PPLRequest;
import org.opensearch.ppl.action.PPLResponse;
import org.opensearch.ppl.action.UnifiedPPLExecuteAction;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

/**
 * Base class for the integration tests of the {@link IndexReadAccessPolicy} policies on composite indices with Parquet as
 * the primary data format and Lucene as a secondary data format, with the DataFusion and Lucene analytics backends.
 *
 * <p>In a secured cluster the security plugin supplies the policies. Subclasses install a test provider instead, so that
 * policy propagation and enforcement can be tested independently of the security plugin.
 */
public abstract class ReadAccessPolicyIntegTestCase extends OpenSearchIntegTestCase {

    /** Returns the plugin that installs the {@link ReadAccessPolicyProvider} of the test. */
    protected abstract Class<? extends Plugin> accessPolicyProviderPlugin();

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(
            ArrowBasePlugin.class,
            CompositeDataFormatPlugin.class,
            LucenePlugin.class,
            TestPPLPlugin.class,
            DslQueryExecutorPlugin.class,
            accessPolicyProviderPlugin()
        );
    }

    @Override
    protected Collection<PluginInfo> additionalNodePlugins() {
        return List.of(
            classpathPlugin(FlightStreamPlugin.class, List.of(ArrowBasePlugin.class.getName())),
            // Named as the analytics plugin, which the DataFusion plugin extends.
            new PluginInfo(
                AnalyticsPlugin.class.getName(),
                "classpath plugin",
                "NA",
                Version.CURRENT,
                "1.8",
                AnalyticsWithLuceneBackendPlugin.class.getName(),
                null,
                Collections.emptyList(),
                false
            ),
            classpathPlugin(ParquetDataFormatPlugin.class, Collections.emptyList()),
            classpathPlugin(DataFusionPlugin.class, List.of(AnalyticsPlugin.class.getName()))
        );
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal))
            .put(FeatureFlags.PLUGGABLE_DATAFORMAT_EXPERIMENTAL_FLAG, true)
            .put(FeatureFlags.STREAM_TRANSPORT, true)
            .build();
    }

    private static PluginInfo classpathPlugin(Class<? extends Plugin> pluginClass, List<String> extendedPlugins) {
        return new PluginInfo(
            pluginClass.getName(),
            "classpath plugin",
            "NA",
            Version.CURRENT,
            "1.8",
            pluginClass.getName(),
            null,
            extendedPlugins,
            false
        );
    }

    /** Settings of a composite index with one shard, Parquet as primary and Lucene as secondary data format. */
    protected static Settings.Builder analyticsIndexSettings() {
        return Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .put("index.pluggable.dataformat.enabled", true)
            .put("index.pluggable.dataformat", "composite")
            .put("index.composite.primary_data_format", "parquet")
            .putList("index.composite.secondary_data_formats", "lucene");
    }

    /** Creates a composite index with {@code mapping}, given as JSON, which accepts documents with custom IDs. */
    protected void createAnalyticsIndex(String index, String mapping) {
        CreateIndexResponse response = client().admin()
            .indices()
            .prepareCreate(index)
            .setSettings(analyticsIndexSettings().put(IndexMetadata.INDEX_APPEND_ONLY_ENABLED_SETTING.getKey(), false))
            .setMapping(mapping)
            .get();
        assertTrue(response.isAcknowledged());
        ensureGreen(index);
    }

    /** Refreshes and flushes {@code index}, so that its documents are in Parquet files. */
    protected void refreshAndFlush(String index) {
        refresh(index);
        client().admin().indices().prepareFlush(index).get();
    }

    protected PPLResponse executePpl(String query) {
        return client().execute(UnifiedPPLExecuteAction.INSTANCE, new PPLRequest(query)).actionGet();
    }

    /** Executes a search that must find exactly one hit, and returns it. */
    protected SearchHit executeSearch(String index, SearchSourceBuilder source) {
        SearchResponse response = client().search(new SearchRequest(index).source(source)).actionGet();
        assertEquals(1, response.getHits().getHits().length);
        return response.getHits().getAt(0);
    }

    /** Asserts that {@code query} fails with {@code expectedMessage} in its exception chain. */
    protected void assertPplFailure(String query, String expectedMessage) {
        String message = exceptionChainMessages(expectThrows(Exception.class, () -> executePpl(query)));
        assertTrue(
            "expected error [" + expectedMessage + "] for query [" + query + "], but exception chain was: " + message,
            message.contains(expectedMessage)
        );
    }

    /** Returns the messages of {@code exception} and its causes, one per line. */
    protected static String exceptionChainMessages(Throwable exception) {
        StringBuilder messages = new StringBuilder();
        for (Throwable cause = exception; cause != null; cause = cause.getCause()) {
            if (cause.getMessage() != null) {
                messages.append(cause.getMessage()).append('\n');
            }
        }
        return messages.toString();
    }

    /**
     * The analytics plugin with the Lucene backend added directly. This emulates a node with both the DataFusion and
     * the Lucene plugins installed, whose analytics plugin loads both backends. That setup cannot be modelled with the
     * extension loading of plugins on the flat classpath of this test.
     *
     * <p>The analytics plugin loads the backends by SPI, through the classloader of each plugin that extends it. In an
     * installed node, each plugin has its own classloader, which only sees its own backend. On the flat classpath, all
     * plugins share one classloader, so the DataFusion plugin would also find the Lucene backend, whose constructor
     * takes the Lucene plugin, and fail to create it. Therefore only the classes of the Lucene backend are on the
     * classpath, without its SPI registration (see build.gradle), and its backend is added here.
     */
    public static class AnalyticsWithLuceneBackendPlugin extends AnalyticsPlugin {
        @Override
        public void loadExtensions(ExtensionLoader loader) {
            super.loadExtensions(new ExtensionLoader() {
                @Override
                public <T> List<T> loadExtensions(Class<T> extensionPointType) {
                    List<T> extensions = new ArrayList<>(loader.loadExtensions(extensionPointType));
                    if (extensionPointType == AnalyticsSearchBackendPlugin.class) {
                        // The backend only uses the data format of the plugin, which is the same for each instance.
                        extensions.add(extensionPointType.cast(new LuceneAnalyticsBackendPlugin(new LucenePlugin())));
                    }
                    return extensions;
                }
            });
        }
    }

    /**
     * A provider without any restriction. Subclasses override the methods of the policy types they restrict.
     */
    protected static class TestReadAccessPolicyProvider implements ReadAccessPolicyProvider {
        @Override
        public IndexReadAccessPolicy.DocumentLevel getDocumentLevelReadAccessPolicy(List<String> concreteIndices) {
            return IndexReadAccessPolicy.DocumentLevel.unrestricted();
        }

        @Override
        public IndexReadAccessPolicy.DocumentLevel getDocumentLevelReadAccessPolicy(String concreteIndex) {
            return getDocumentLevelReadAccessPolicy(List.of(concreteIndex));
        }

        @Override
        public boolean hasAnyDocumentLevelAccessPolicyRestrictions() {
            return false;
        }

        @Override
        public IndexReadAccessPolicy.FieldLevel getFieldLevelReadAccessPolicy(List<String> concreteIndices) {
            return IndexReadAccessPolicy.FieldLevel.unrestricted();
        }

        @Override
        public IndexReadAccessPolicy.FieldLevel getFieldLevelReadAccessPolicy(String concreteIndex) {
            return getFieldLevelReadAccessPolicy(List.of(concreteIndex));
        }

        @Override
        public boolean hasAnyFieldLevelAccessPolicyRestrictions() {
            return false;
        }

        @Override
        public IndexReadAccessPolicy.FieldValueTransformations getFieldValueTransformationPolicy(List<String> concreteIndices) {
            return IndexReadAccessPolicy.FieldValueTransformations.unrestricted();
        }

        @Override
        public IndexReadAccessPolicy.FieldValueTransformations getFieldValueTransformationPolicy(String concreteIndex) {
            return getFieldValueTransformationPolicy(List.of(concreteIndex));
        }

        @Override
        public boolean hasAnyFieldValueTransformationPolicyRestrictions() {
            return false;
        }

        @Override
        public IndexReadAccessPolicy.Combined getReadAccessPolicy(String concreteIndex) {
            return IndexReadAccessPolicy.Combined.of(
                getDocumentLevelReadAccessPolicy(concreteIndex),
                getFieldLevelReadAccessPolicy(concreteIndex),
                getFieldValueTransformationPolicy(concreteIndex)
            );
        }
    }
}
