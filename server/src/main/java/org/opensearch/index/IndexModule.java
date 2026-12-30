/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/*
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.opensearch.index;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.search.similarities.BM25Similarity;
import org.apache.lucene.search.similarities.Similarity;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.LockFactory;
import org.apache.lucene.util.Constants;
import org.opensearch.Version;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.CheckedFunction;
import org.opensearch.common.CheckedTriFunction;
import org.opensearch.common.Nullable;
import org.opensearch.common.SetOnce;
import org.opensearch.common.TriFunction;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.common.annotation.InternalApi;
import org.opensearch.common.annotation.PublicApi;
import org.opensearch.common.logging.DeprecationLogger;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Setting.Property;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.BigArrays;
import org.opensearch.common.util.io.IOUtils;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.indices.breaker.CircuitBreakerService;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.env.NodeEnvironment;
import org.opensearch.env.ShardLock;
import org.opensearch.index.analysis.AnalysisRegistry;
import org.opensearch.index.analysis.IndexAnalyzers;
import org.opensearch.index.cache.filteredstats.IndicesFilteredStatsCache;
import org.opensearch.index.cache.query.DisabledQueryCache;
import org.opensearch.index.cache.query.IndexQueryCache;
import org.opensearch.index.cache.query.QueryCache;
import org.opensearch.index.compositeindex.CompositeIndexSettings;
import org.opensearch.index.engine.Engine;
import org.opensearch.index.engine.EngineConfigFactory;
import org.opensearch.index.engine.EngineFactory;
import org.opensearch.index.engine.dataformat.DataFormatRegistry;
import org.opensearch.index.engine.exec.DataFormatAwareEngineFactory;
import org.opensearch.index.engine.exec.EngineBackedIndexerFactory;
import org.opensearch.index.engine.exec.IndexerFactory;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.security.ReadAccessPolicyProvider;
import org.opensearch.index.shard.IndexEventListener;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.shard.IndexingOperationListener;
import org.opensearch.index.shard.SearchOperationListener;
import org.opensearch.index.shard.ShardPath;
import org.opensearch.index.similarity.SimilarityService;
import org.opensearch.index.store.DataFormatAwareStoreDirectoryFactory;
import org.opensearch.index.store.DefaultCompositeDirectoryFactory;
import org.opensearch.index.store.FsDirectoryFactory;
import org.opensearch.index.store.Store;
import org.opensearch.index.store.remote.directory.RemoteSnapshotDirectoryFactory;
import org.opensearch.index.store.remote.filecache.FileCache;
import org.opensearch.index.store.remote.filecache.NodeCacheService;
import org.opensearch.index.translog.TranslogFactory;
import org.opensearch.indices.ClusterMergeSchedulerConfig;
import org.opensearch.indices.IndicesBitsetFilterCache;
import org.opensearch.indices.IndicesQueryCache;
import org.opensearch.indices.RemoteStoreSettings;
import org.opensearch.indices.fielddata.cache.IndicesFieldDataCache;
import org.opensearch.indices.mapper.MapperRegistry;
import org.opensearch.indices.recovery.RecoverySettings;
import org.opensearch.indices.recovery.RecoveryState;
import org.opensearch.plugins.IndexStorePlugin;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.script.ScriptService;
import org.opensearch.search.aggregations.support.ValuesSourceRegistry;
import org.opensearch.storage.directory.TieredDataFormatAwareStoreDirectoryFactory;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.client.Client;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * IndexModule represents the central extension point for index level custom implementations like:
 * <ul>
 *     <li>{@link Similarity} - New {@link Similarity} implementations can be registered through
 *     {@link #addSimilarity(String, TriFunction)} while existing Providers can be referenced through Settings under the
 *     {@link IndexModule#SIMILARITY_SETTINGS_PREFIX} prefix along with the "type" value.  For example, to reference the
 *     {@link BM25Similarity}, the configuration {@code "index.similarity.my_similarity.type : "BM25"} can be used.</li>
 *      <li>{@link IndexStorePlugin.DirectoryFactory} - Custom {@link IndexStorePlugin.DirectoryFactory} instances can be registered
 *      via {@link IndexStorePlugin}</li>
 *      <li>{@link IndexEventListener} - Custom {@link IndexEventListener} instances can be registered via
 *      {@link #addIndexEventListener(IndexEventListener)}</li>
 *      <li>Settings update listener - Custom settings update listener can be registered via
 *      {@link #addSettingsUpdateConsumer(Setting, Consumer)}</li>
 * </ul>
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public final class IndexModule {

    public static final Setting<Boolean> NODE_STORE_ALLOW_MMAP = Setting.boolSetting("node.store.allow_mmap", true, Property.NodeScope);

    private static final FsDirectoryFactory DEFAULT_DIRECTORY_FACTORY = new FsDirectoryFactory();
    private static final IndexStorePlugin.CompositeDirectoryFactory DEFAULT_COMPOSITE_DIRECTORY_FACTORY =
        new DefaultCompositeDirectoryFactory();

    private static final IndexStorePlugin.RecoveryStateFactory DEFAULT_RECOVERY_STATE_FACTORY = RecoveryState::new;

    public static final Setting<String> INDEX_STORE_TYPE_SETTING = new Setting<>(
        "index.store.type",
        "",
        Function.identity(),
        Property.IndexScope,
        Property.NodeScope
    );

    public static final Setting<String> INDEX_COMPOSITE_STORE_TYPE_SETTING = new Setting<>(
        "index.composite_store.type",
        "default",
        Function.identity(),
        Property.IndexScope,
        Property.NodeScope
    );

    /**
     * Index setting that selects a custom StoreFactory provided by plugins. If empty, the default store is used
     */
    public static final Setting<String> INDEX_STORE_FACTORY_SETTING = new Setting<>(
        "index.store.factory",
        "",
        Function.identity(),
        Property.IndexScope,
        Property.NodeScope
    );

    /**
     * Index setting which used to determine how the data is cached locally fully or partially.
     */
    public static final Setting<DataLocalityType> INDEX_STORE_LOCALITY_SETTING = new Setting<>(
        "index.store.data_locality",
        DataLocalityType.FULL.name(),
        DataLocalityType::getValueOf,
        Property.IndexScope,
        Property.NodeScope
    );

    public static final Setting<Boolean> IS_WARM_INDEX_SETTING = Setting.boolSetting("index.warm", false, Property.IndexScope);

    public static final Setting<String> INDEX_RECOVERY_TYPE_SETTING = new Setting<>(
        "index.recovery.type",
        "",
        Function.identity(),
        Property.IndexScope,
        Property.NodeScope
    );

    /** On which extensions to load data into the file-system cache upon opening of files.
     *  This only works with the mmap directory, and even in that case is still
     *  best-effort only. */
    public static final Setting<List<String>> INDEX_STORE_PRE_LOAD_SETTING = Setting.listSetting(
        "index.store.preload",
        Collections.emptyList(),
        Function.identity(),
        Property.IndexScope,
        Property.NodeScope
    );

    public static final Setting<String> INDEX_TIERING_STATE = new Setting<>(
        "index.tiering.state",
        TieringState.HOT.name(),
        Function.identity(),
        Property.IndexScope,
        Property.PrivateIndex
    );

    /** Which lucene file extensions to load with nio. All others will default to mmap.
     *  This is an expert setting.
     *  @see <a href="https://lucene.apache.org/core/9_9_0/core/org/apache/lucene/codecs/lucene99/package-summary.html#file-names">Lucene File Extensions</a>.
     */
    public static final Setting<List<String>> INDEX_STORE_HYBRID_NIO_EXTENSIONS = Setting.listSetting(
        "index.store.hybrid.nio.extensions",
        List.of(
            "segments_N",
            "write.lock",
            "si",
            "cfe",
            "fnm",
            "fdx",
            "fdt",
            "pos",
            "pay",
            "nvm",
            "dvm",
            "tvx",
            "tvd",
            "liv",
            "dii",
            "vem"
        ),
        Function.identity(),
        Property.IndexScope,
        Property.NodeScope
    );

    public static final String SIMILARITY_SETTINGS_PREFIX = "index.similarity";

    // whether to use the query cache
    public static final Setting<Boolean> INDEX_QUERY_CACHE_ENABLED_SETTING = Setting.boolSetting(
        "index.queries.cache.enabled",
        true,
        Property.IndexScope
    );

    // for test purposes only
    public static final Setting<Boolean> INDEX_QUERY_CACHE_EVERYTHING_SETTING = Setting.boolSetting(
        "index.queries.cache.everything",
        false,
        Property.IndexScope
    );

    private static final DeprecationLogger DEPRECATION_LOGGER = DeprecationLogger.getLogger(IndexModule.class);

    private final IndexSettings indexSettings;
    private final AnalysisRegistry analysisRegistry;
    private final IndexerFactory indexerFactory;
    private final EngineConfigFactory engineConfigFactory;
    private final SetOnce<Function<IndexService, CheckedFunction<DirectoryReader, DirectoryReader, IOException>>> indexReaderWrapper =
        new SetOnce<>();
    private final List<
        Function<IndexService, CheckedFunction<DirectoryReader, DirectoryReader, IOException>>> additionalIndexReaderWrappers =
            new ArrayList<>();
    private final Set<IndexEventListener> indexEventListeners = new HashSet<>();
    private final Map<String, TriFunction<Settings, Version, ScriptService, Similarity>> similarities = new HashMap<>();
    private final Map<String, IndexStorePlugin.DirectoryFactory> directoryFactories;
    private final Map<String, IndexStorePlugin.CompositeDirectoryFactory> compositeDirectoryFactories;
    private final Map<String, DataFormatAwareStoreDirectoryFactory> dataFormatAwareStoreDirectoryFactories;
    private final SetOnce<BiFunction<IndexSettings, IndicesQueryCache, QueryCache>> forceQueryCacheProvider = new SetOnce<>();
    private final List<SearchOperationListener> searchOperationListeners = new ArrayList<>();
    private final List<IndexingOperationListener> indexOperationListeners = new ArrayList<>();
    private final IndexNameExpressionResolver expressionResolver;
    private final AtomicBoolean frozen = new AtomicBoolean(false);
    private final BooleanSupplier allowExpensiveQueries;
    private final Map<String, IndexStorePlugin.RecoveryStateFactory> recoveryStateFactories;
    private final Map<String, IndexStorePlugin.StoreFactory> storeFactories;
    private final NodeCacheService nodeCacheService;
    private final ReadAccessPolicyProvider readAccessPolicyProvider;
    private final CompositeIndexSettings compositeIndexSettings;
    private IndicesFilteredStatsCache indicesFilteredStatsCache;

    /**
     * Construct the index module for the index with the specified index settings. The index module contains extension points for plugins
     * via {@link org.opensearch.plugins.PluginsService#onIndexModule(IndexModule)}.
     *
     * @param indexSettings      the index settings
     * @param analysisRegistry   the analysis registry
     * @param indexerFactory      the engine factory
     * @param directoryFactories the available store types
     */
    @InternalApi
    public IndexModule(
        final IndexSettings indexSettings,
        final AnalysisRegistry analysisRegistry,
        final IndexerFactory indexerFactory,
        final EngineConfigFactory engineConfigFactory,
        final Map<String, IndexStorePlugin.DirectoryFactory> directoryFactories,
        final Map<String, IndexStorePlugin.CompositeDirectoryFactory> compositeDirectoryFactories,
        final BooleanSupplier allowExpensiveQueries,
        final IndexNameExpressionResolver expressionResolver,
        final Map<String, IndexStorePlugin.RecoveryStateFactory> recoveryStateFactories,
        final Map<String, IndexStorePlugin.StoreFactory> storeFactories,
        final NodeCacheService nodeCacheService,
        final CompositeIndexSettings compositeIndexSettings,
        final Map<String, DataFormatAwareStoreDirectoryFactory> dataFormatAwareStoreDirectoryFactories,
        final ReadAccessPolicyProvider readAccessPolicyProvider
    ) {
        this.indexSettings = indexSettings;
        this.analysisRegistry = analysisRegistry;
        this.indexerFactory = Objects.requireNonNull(indexerFactory);
        this.engineConfigFactory = Objects.requireNonNull(engineConfigFactory);
        this.searchOperationListeners.add(new SearchSlowLog(indexSettings));
        this.indexOperationListeners.add(new IndexingSlowLog(indexSettings));
        this.directoryFactories = Collections.unmodifiableMap(directoryFactories);
        this.compositeDirectoryFactories = Collections.unmodifiableMap(compositeDirectoryFactories);
        this.dataFormatAwareStoreDirectoryFactories = Collections.unmodifiableMap(dataFormatAwareStoreDirectoryFactories);
        this.allowExpensiveQueries = allowExpensiveQueries;
        this.expressionResolver = expressionResolver;
        this.recoveryStateFactories = recoveryStateFactories;
        this.storeFactories = storeFactories;
        this.nodeCacheService = nodeCacheService;
        this.compositeIndexSettings = compositeIndexSettings;
        this.readAccessPolicyProvider = Objects.requireNonNull(readAccessPolicyProvider, "readAccessPolicyProvider must not be null");
    }

    @InternalApi
    public IndexModule(
        final IndexSettings indexSettings,
        final AnalysisRegistry analysisRegistry,
        final EngineFactory engineFactory,
        final EngineConfigFactory engineConfigFactory,
        final Map<String, IndexStorePlugin.DirectoryFactory> directoryFactories,
        final BooleanSupplier allowExpensiveQueries,
        final IndexNameExpressionResolver expressionResolver,
        final Map<String, IndexStorePlugin.RecoveryStateFactory> recoveryStateFactories
    ) {
        this(
            indexSettings,
            analysisRegistry,
            new EngineBackedIndexerFactory(engineFactory),
            engineConfigFactory,
            directoryFactories,
            Collections.emptyMap(),
            allowExpensiveQueries,
            expressionResolver,
            recoveryStateFactories,
            Collections.emptyMap(),
            null,
            null,
            Collections.emptyMap(),
            ReadAccessPolicyProvider.unrestricted()
        );
    }

    /**
     * Adds a Setting and it's consumer for this index.
     */
    public <T> void addSettingsUpdateConsumer(Setting<T> setting, Consumer<T> consumer) {
        ensureNotFrozen();
        if (setting == null) {
            throw new IllegalArgumentException("setting must not be null");
        }
        indexSettings.getScopedSettings().addSettingsUpdateConsumer(setting, consumer);
    }

    /**
     * Adds a Setting, it's consumer and validator for this index.
     */
    public <T> void addSettingsUpdateConsumer(Setting<T> setting, Consumer<T> consumer, Consumer<T> validator) {
        ensureNotFrozen();
        if (setting == null) {
            throw new IllegalArgumentException("setting must not be null");
        }
        indexSettings.getScopedSettings().addSettingsUpdateConsumer(setting, consumer, validator);
    }

    /**
     * Returns the index {@link Settings} for this index
     */
    public Settings getSettings() {
        return indexSettings.getSettings();
    }

    /**
     * Returns the index this module is associated with
     */
    public Index getIndex() {
        return indexSettings.getIndex();
    }

    /**
     * The engine factory provided during construction of this index module.
     *
     * @return the engine factory
     */
    IndexerFactory getIndexerFactory() {
        return indexerFactory;
    }

    /**
     * Adds an {@link IndexEventListener} for this index. All listeners added here
     * are maintained for the entire index lifecycle on this node. Once an index is closed or deleted these
     * listeners go out of scope.
     * <p>
     * Note: an index might be created on a node multiple times. For instance if the last shard from an index is
     * relocated to another node the internal representation will be destroyed which includes the registered listeners.
     * Once the node holds at least one shard of an index all modules are reloaded and listeners are registered again.
     * Listeners can't be unregistered they will stay alive for the entire time the index is allocated on a node.
     * </p>
     */
    public void addIndexEventListener(IndexEventListener listener) {
        ensureNotFrozen();
        if (listener == null) {
            throw new IllegalArgumentException("listener must not be null");
        }
        if (indexEventListeners.contains(listener)) {
            throw new IllegalArgumentException("listener already added");
        }

        this.indexEventListeners.add(listener);
    }

    /**
     * Adds an {@link SearchOperationListener} for this index. All listeners added here
     * are maintained for the entire index lifecycle on this node. Once an index is closed or deleted these
     * listeners go out of scope.
     * <p>
     * Note: an index might be created on a node multiple times. For instance if the last shard from an index is
     * relocated to another node the internal representation will be destroyed which includes the registered listeners.
     * Once the node holds at least one shard of an index all modules are reloaded and listeners are registered again.
     * Listeners can't be unregistered they will stay alive for the entire time the index is allocated on a node.
     * </p>
     */
    public void addSearchOperationListener(SearchOperationListener listener) {
        ensureNotFrozen();
        if (listener == null) {
            throw new IllegalArgumentException("listener must not be null");
        }
        if (searchOperationListeners.contains(listener)) {
            throw new IllegalArgumentException("listener already added");
        }

        this.searchOperationListeners.add(listener);
    }

    /**
     * Adds an {@link IndexingOperationListener} for this index. All listeners added here
     * are maintained for the entire index lifecycle on this node. Once an index is closed or deleted these
     * listeners go out of scope.
     * <p>
     * Note: an index might be created on a node multiple times. For instance if the last shard from an index is
     * relocated to another node the internal representation will be destroyed which includes the registered listeners.
     * Once the node holds at least one shard of an index all modules are reloaded and listeners are registered again.
     * Listeners can't be unregistered they will stay alive for the entire time the index is allocated on a node.
     * </p>
     */
    public void addIndexOperationListener(IndexingOperationListener listener) {
        ensureNotFrozen();
        if (listener == null) {
            throw new IllegalArgumentException("listener must not be null");
        }
        if (indexOperationListeners.contains(listener)) {
            throw new IllegalArgumentException("listener already added");
        }

        this.indexOperationListeners.add(listener);
    }

    /**
     * Registers the given {@link Similarity} with the given name.
     * The function takes as parameters:<ul>
     *   <li>settings for this similarity
     *   <li>version of OpenSearch when the index was created
     *   <li>ScriptService, for script-based similarities
     * </ul>
     *
     * @param name Name of the SimilarityProvider
     * @param similarity SimilarityProvider to register
     */
    public void addSimilarity(String name, TriFunction<Settings, Version, ScriptService, Similarity> similarity) {
        ensureNotFrozen();
        if (similarities.containsKey(name) || SimilarityService.BUILT_IN.containsKey(name)) {
            throw new IllegalArgumentException("similarity for name: [" + name + " is already registered");
        }
        similarities.put(name, similarity);
    }

    /**
     * Sets the factory for creating new {@link DirectoryReader} wrapper instances.
     * The factory ({@link Function}) is called once the IndexService is fully constructed.
     * NOTE: this method can only be called once per index. To register additional wrappers use {@link #addReaderWrapper}.
     * <p>
     * The {@link CheckedFunction} is invoked each time a {@link Engine.Searcher} is requested to do an operation,
     * for example search, and must return a new directory reader wrapping the provided directory reader or if no
     * wrapping was performed the provided directory reader.
     * The wrapped reader can filter out document just like delete documents etc. but must not change any term or
     * document content.
     * NOTE: The index reader wrapper ({@link CheckedFunction}) has a per-request lifecycle,
     * must delegate {@link IndexReader#getReaderCacheHelper()}, {@link LeafReader#getCoreCacheHelper()}
     * and must be an instance of {@link FilterDirectoryReader} that eventually exposes the original reader
     * via {@link FilterDirectoryReader#getDelegate()}.
     * The returned reader is closed once it goes out of scope.
     * </p>
     */
    public void setReaderWrapper(
        Function<IndexService, CheckedFunction<DirectoryReader, DirectoryReader, IOException>> indexReaderWrapperFactory
    ) {
        ensureNotFrozen();
        this.indexReaderWrapper.set(indexReaderWrapperFactory);
    }

    /**
     * Registers an additional {@link DirectoryReader} wrapper factory. Any number of wrappers may be added, and
     * they are applied to the reader in registration order. The wrapper installed with {@link #setReaderWrapper},
     * if any, is applied last so it stays outermost: this matters for wrappers that enforce document- or
     * field-level security, which must see everything the added wrappers expose. Each factory may return
     * {@code null} to decline wrapping for a given index.
     * The reader returned by each wrapper must satisfy the same contract as {@link #setReaderWrapper}.
     * When no added factory produces a wrapper for an index, the wrapper produced by {@link #setReaderWrapper}
     * (or {@code null}) is handed to the index unchanged.
     * Adding the same factory instance twice is rejected.
     */
    public void addReaderWrapper(
        Function<IndexService, CheckedFunction<DirectoryReader, DirectoryReader, IOException>> indexReaderWrapperFactory
    ) {
        ensureNotFrozen();
        if (indexReaderWrapperFactory == null) {
            throw new IllegalArgumentException("reader wrapper factory must not be null");
        }
        if (additionalIndexReaderWrappers.contains(indexReaderWrapperFactory)) {
            throw new IllegalArgumentException("reader wrapper factory already added");
        }

        this.additionalIndexReaderWrappers.add(indexReaderWrapperFactory);
    }

    /**
     * Composes the factories registered via {@link #addReaderWrapper} (inner) with the factory registered via
     * {@link #setReaderWrapper} (outer) into a single per-{@link IndexService} factory. When applied to an index,
     * each inner factory is resolved in registration order and the outer factory last; factories resolving to
     * {@code null} are skipped. If no inner factory resolves, the outer wrapper is returned unchanged ({@code null}
     * when no outer factory was registered), so indices without added wrappers behave exactly as before this method
     * existed. Otherwise the result applies the inner wrappers in registration order and the outer wrapper last, so
     * the {@link #setReaderWrapper} wrapper is always outermost.
     */
    static Function<IndexService, CheckedFunction<DirectoryReader, DirectoryReader, IOException>> composeReaderWrappers(
        List<Function<IndexService, CheckedFunction<DirectoryReader, DirectoryReader, IOException>>> inner,
        @Nullable Function<IndexService, CheckedFunction<DirectoryReader, DirectoryReader, IOException>> outer
    ) {
        return indexService -> {
            final List<CheckedFunction<DirectoryReader, DirectoryReader, IOException>> resolved = new ArrayList<>();
            for (Function<IndexService, CheckedFunction<DirectoryReader, DirectoryReader, IOException>> factory : inner) {
                final CheckedFunction<DirectoryReader, DirectoryReader, IOException> wrapper = factory.apply(indexService);
                if (wrapper != null) {
                    resolved.add(wrapper);
                }
            }
            final CheckedFunction<DirectoryReader, DirectoryReader, IOException> outerWrapper = outer == null
                ? null
                : outer.apply(indexService);
            if (resolved.isEmpty()) {
                // Nothing added for this index: return the outer wrapper (possibly null) untouched so behaviour
                // matches the pre-composition code path exactly.
                return outerWrapper;
            }
            return reader -> {
                // Added wrappers wrap the raw reader first, in registration order; the outer wrapper stays outermost.
                DirectoryReader wrapped = reader;
                for (CheckedFunction<DirectoryReader, DirectoryReader, IOException> wrapper : resolved) {
                    wrapped = wrapper.apply(wrapped);
                }
                return outerWrapper == null ? wrapped : outerWrapper.apply(wrapped);
            };
        };
    }

    IndexEventListener freeze() { // pkg private for testing
        if (this.frozen.compareAndSet(false, true)) {
            return new CompositeIndexEventListener(indexSettings, indexEventListeners);
        } else {
            throw new IllegalStateException("already frozen");
        }
    }

    /**
     * Type of file system
     *
     * @opensearch.api
     */
    @PublicApi(since = "1.0.0")
    public enum Type {
        HYBRIDFS("hybridfs"),
        NIOFS("niofs"),
        MMAPFS("mmapfs"),
        SIMPLEFS("simplefs"),
        FS("fs"),
        REMOTE_SNAPSHOT("remote_snapshot");

        private final String settingsKey;
        private final boolean deprecated;

        Type(final String settingsKey) {
            this(settingsKey, false);
        }

        Type(final String settingsKey, final boolean deprecated) {
            this.settingsKey = settingsKey;
            this.deprecated = deprecated;
        }

        private static final Map<String, Type> TYPES;

        static {
            final Map<String, Type> types = new HashMap<>(values().length);
            for (final Type type : values()) {
                types.put(type.settingsKey, type);
            }
            TYPES = Collections.unmodifiableMap(types);
        }

        public String getSettingsKey() {
            return this.settingsKey;
        }

        public boolean isDeprecated() {
            return deprecated;
        }

        static boolean containsSettingsKey(String key) {
            return TYPES.containsKey(key);
        }

        public static Type fromSettingsKey(final String key) {
            final Type type = TYPES.get(key);
            if (type == null) {
                throw new IllegalArgumentException("no matching store type for [" + key + "]");
            }
            if (type.isDeprecated()) {
                DEPRECATION_LOGGER.deprecate(type.getSettingsKey(), " is deprecated and will be removed in 2.0");
            }
            return type;
        }

        /**
         * Returns true iff this settings matches the type.
         */
        public boolean match(String setting) {
            return getSettingsKey().equals(setting);
        }

        /**
         * Convenience method to check whether the given {@link IndexSettings}
         * object contains an {@link #INDEX_STORE_TYPE_SETTING} set to the value of this type.
         */
        public boolean match(IndexSettings settings) {
            return match(settings.getSettings());
        }

        /**
         * Convenience method to check whether the given {@link Settings}
         * object contains an {@link #INDEX_STORE_TYPE_SETTING} set to the value of this type.
         */
        public boolean match(Settings settings) {
            return match(INDEX_STORE_TYPE_SETTING.get(settings));
        }
    }

    /**
     * Indicates the locality of the data - whether it will be cached fully or partially
     */
    public enum DataLocalityType {
        /**
         * Indicates that all the data will be cached locally
         */
        FULL,
        /**
         * Indicates that only a subset of the data will be cached locally
         */
        PARTIAL;

        private static final Map<String, DataLocalityType> LOCALITY_TYPES;

        static {
            final Map<String, DataLocalityType> localityTypes = new HashMap<>(values().length);
            for (final DataLocalityType dataLocalityType : values()) {
                localityTypes.put(dataLocalityType.name(), dataLocalityType);
            }
            LOCALITY_TYPES = Collections.unmodifiableMap(localityTypes);
        }

        public static DataLocalityType getValueOf(final String localityType) {
            Objects.requireNonNull(localityType, "No locality type given.");
            final String localityTypeName = localityType.trim().toUpperCase(Locale.ROOT);
            final DataLocalityType type = LOCALITY_TYPES.get(localityTypeName);
            if (type != null) {
                return type;
            }
            throw new IllegalArgumentException("Unknown locality type constant [" + localityType + "].");
        }
    }

    public static Type defaultStoreType(final boolean allowMmap) {
        if (allowMmap && Constants.JRE_IS_64BIT) {
            return Type.HYBRIDFS;
        } else {
            return Type.NIOFS;
        }
    }

    /**
     * Represents the tiering state of the index.
     */
    @ExperimentalApi
    public enum TieringState {
        HOT,
        HOT_TO_WARM,
        WARM,
        WARM_TO_HOT;
    }

    @Deprecated(forRemoval = true)
    public IndexService newIndexService(
        IndexService.IndexCreationContext indexCreationContext,
        NodeEnvironment environment,
        NamedXContentRegistry xContentRegistry,
        IndexService.ShardStoreDeleter shardStoreDeleter,
        CircuitBreakerService circuitBreakerService,
        BigArrays bigArrays,
        ThreadPool threadPool,
        ScriptService scriptService,
        ClusterService clusterService,
        Client client,
        IndicesQueryCache indicesQueryCache,
        MapperRegistry mapperRegistry,
        IndicesFieldDataCache indicesFieldDataCache,
        NamedWriteableRegistry namedWriteableRegistry,
        BooleanSupplier idFieldDataEnabled,
        ValuesSourceRegistry valuesSourceRegistry,
        IndexStorePlugin.DirectoryFactory remoteDirectoryFactory,
        BiFunction<IndexSettings, ShardRouting, TranslogFactory> translogFactorySupplier,
        Supplier<TimeValue> clusterDefaultRefreshIntervalSupplier,
        Supplier<Boolean> fixedRefreshIntervalSchedulingEnabled,
        Supplier<Boolean> shardLevelRefreshEnabled,
        RecoverySettings recoverySettings,
        RemoteStoreSettings remoteStoreSettings,
        Supplier<Integer> clusterDefaultMaxMergeAtOnceSupplier
    ) throws IOException {
        return newIndexService(
            indexCreationContext,
            environment,
            xContentRegistry,
            shardStoreDeleter,
            circuitBreakerService,
            bigArrays,
            threadPool,
            scriptService,
            clusterService,
            client,
            indicesQueryCache,
            mapperRegistry,
            indicesFieldDataCache,
            namedWriteableRegistry,
            idFieldDataEnabled,
            valuesSourceRegistry,
            remoteDirectoryFactory,
            translogFactorySupplier,
            clusterDefaultRefreshIntervalSupplier,
            fixedRefreshIntervalSchedulingEnabled,
            shardLevelRefreshEnabled,
            recoverySettings,
            remoteStoreSettings,
            s -> {},
            s -> null,
            clusterDefaultMaxMergeAtOnceSupplier
        );
    }

    @Deprecated(forRemoval = true)
    public IndexService newIndexService(
        IndexService.IndexCreationContext indexCreationContext,
        NodeEnvironment environment,
        NamedXContentRegistry xContentRegistry,
        IndexService.ShardStoreDeleter shardStoreDeleter,
        CircuitBreakerService circuitBreakerService,
        BigArrays bigArrays,
        ThreadPool threadPool,
        ScriptService scriptService,
        ClusterService clusterService,
        Client client,
        IndicesQueryCache indicesQueryCache,
        MapperRegistry mapperRegistry,
        IndicesFieldDataCache indicesFieldDataCache,
        NamedWriteableRegistry namedWriteableRegistry,
        BooleanSupplier idFieldDataEnabled,
        ValuesSourceRegistry valuesSourceRegistry,
        IndexStorePlugin.DirectoryFactory remoteDirectoryFactory,
        BiFunction<IndexSettings, ShardRouting, TranslogFactory> translogFactorySupplier,
        Supplier<TimeValue> clusterDefaultRefreshIntervalSupplier,
        Supplier<Boolean> fixedRefreshIntervalSchedulingEnabled,
        Supplier<Boolean> shardLevelRefreshEnabled,
        RecoverySettings recoverySettings,
        RemoteStoreSettings remoteStoreSettings,
        Consumer<IndexShard> replicator,
        Function<ShardId, ReplicationStats> segmentReplicationStatsProvider,
        Supplier<Integer> clusterDefaultMaxMergeAtOnceSupplier
    ) throws IOException {
        return newIndexService(
            indexCreationContext,
            environment,
            xContentRegistry,
            shardStoreDeleter,
            circuitBreakerService,
            bigArrays,
            threadPool,
            scriptService,
            clusterService,
            client,
            indicesQueryCache,
            mapperRegistry,
            indicesFieldDataCache,
            namedWriteableRegistry,
            idFieldDataEnabled,
            valuesSourceRegistry,
            remoteDirectoryFactory,
            translogFactorySupplier,
            clusterDefaultRefreshIntervalSupplier,
            fixedRefreshIntervalSchedulingEnabled,
            shardLevelRefreshEnabled,
            recoverySettings,
            remoteStoreSettings,
            replicator,
            segmentReplicationStatsProvider,
            clusterDefaultMaxMergeAtOnceSupplier,
            null
        );
    }

    /**
     * @deprecated Use the overload that accepts a {@code compositeEngineFactorySupplier} parameter.
     */
    @Deprecated(forRemoval = true)
    public IndexService newIndexService(
        IndexService.IndexCreationContext indexCreationContext,
        NodeEnvironment environment,
        NamedXContentRegistry xContentRegistry,
        IndexService.ShardStoreDeleter shardStoreDeleter,
        CircuitBreakerService circuitBreakerService,
        BigArrays bigArrays,
        ThreadPool threadPool,
        ScriptService scriptService,
        ClusterService clusterService,
        Client client,
        IndicesQueryCache indicesQueryCache,
        MapperRegistry mapperRegistry,
        IndicesFieldDataCache indicesFieldDataCache,
        NamedWriteableRegistry namedWriteableRegistry,
        BooleanSupplier idFieldDataEnabled,
        ValuesSourceRegistry valuesSourceRegistry,
        IndexStorePlugin.DirectoryFactory remoteDirectoryFactory,
        BiFunction<IndexSettings, ShardRouting, TranslogFactory> translogFactorySupplier,
        Supplier<TimeValue> clusterDefaultRefreshIntervalSupplier,
        Supplier<Boolean> fixedRefreshIntervalSchedulingEnabled,
        Supplier<Boolean> shardLevelRefreshEnabled,
        RecoverySettings recoverySettings,
        RemoteStoreSettings remoteStoreSettings,
        Consumer<IndexShard> replicator,
        Function<ShardId, ReplicationStats> segmentReplicationStatsProvider,
        Supplier<Integer> clusterDefaultMaxMergeAtOnceSupplier,
        ClusterMergeSchedulerConfig clusterMergeSchedulerConfig
    ) throws IOException {
        return newIndexService(
            indexCreationContext,
            environment,
            xContentRegistry,
            shardStoreDeleter,
            circuitBreakerService,
            bigArrays,
            threadPool,
            scriptService,
            clusterService,
            client,
            indicesQueryCache,
            mapperRegistry,
            indicesFieldDataCache,
            null,
            namedWriteableRegistry,
            idFieldDataEnabled,
            valuesSourceRegistry,
            remoteDirectoryFactory,
            translogFactorySupplier,
            clusterDefaultRefreshIntervalSupplier,
            fixedRefreshIntervalSchedulingEnabled,
            shardLevelRefreshEnabled,
            recoverySettings,
            remoteStoreSettings,
            replicator,
            segmentReplicationStatsProvider,
            clusterDefaultMaxMergeAtOnceSupplier,
            clusterMergeSchedulerConfig,
            (DataFormatRegistry) null
        );
    }

    /**
     * @deprecated Use the overload that accepts {@code indicesBitsetFilterCache} and {@code dataFormatRegistry} parameters.
     */
    @Deprecated(forRemoval = true)
    public IndexService newIndexService(
        IndexService.IndexCreationContext indexCreationContext,
        NodeEnvironment environment,
        NamedXContentRegistry xContentRegistry,
        IndexService.ShardStoreDeleter shardStoreDeleter,
        CircuitBreakerService circuitBreakerService,
        BigArrays bigArrays,
        ThreadPool threadPool,
        ScriptService scriptService,
        ClusterService clusterService,
        Client client,
        IndicesQueryCache indicesQueryCache,
        MapperRegistry mapperRegistry,
        IndicesFieldDataCache indicesFieldDataCache,
        NamedWriteableRegistry namedWriteableRegistry,
        BooleanSupplier idFieldDataEnabled,
        ValuesSourceRegistry valuesSourceRegistry,
        IndexStorePlugin.DirectoryFactory remoteDirectoryFactory,
        BiFunction<IndexSettings, ShardRouting, TranslogFactory> translogFactorySupplier,
        Supplier<TimeValue> clusterDefaultRefreshIntervalSupplier,
        Supplier<Boolean> fixedRefreshIntervalSchedulingEnabled,
        Supplier<Boolean> shardLevelRefreshEnabled,
        RecoverySettings recoverySettings,
        RemoteStoreSettings remoteStoreSettings,
        Consumer<IndexShard> replicator,
        Function<ShardId, ReplicationStats> segmentReplicationStatsProvider,
        Supplier<Integer> clusterDefaultMaxMergeAtOnceSupplier,
        ClusterMergeSchedulerConfig clusterMergeSchedulerConfig,
        CheckedTriFunction<
            ShardPath,
            MapperService,
            IndexSettings,
            DataFormatAwareEngineFactory,
            IOException> dataFormatAwareEngineFactorySupplier
    ) throws IOException {
        return newIndexService(
            indexCreationContext,
            environment,
            xContentRegistry,
            shardStoreDeleter,
            circuitBreakerService,
            bigArrays,
            threadPool,
            scriptService,
            clusterService,
            client,
            indicesQueryCache,
            mapperRegistry,
            indicesFieldDataCache,
            null,
            namedWriteableRegistry,
            idFieldDataEnabled,
            valuesSourceRegistry,
            remoteDirectoryFactory,
            translogFactorySupplier,
            clusterDefaultRefreshIntervalSupplier,
            fixedRefreshIntervalSchedulingEnabled,
            shardLevelRefreshEnabled,
            recoverySettings,
            remoteStoreSettings,
            replicator,
            segmentReplicationStatsProvider,
            clusterDefaultMaxMergeAtOnceSupplier,
            clusterMergeSchedulerConfig,
            (DataFormatRegistry) null
        );
    }

    /**
     * @deprecated Use the overload that accepts a {@code dataFormatRegistry} parameter.
     */
    @Deprecated(forRemoval = true)
    public IndexService newIndexService(
        IndexService.IndexCreationContext indexCreationContext,
        NodeEnvironment environment,
        NamedXContentRegistry xContentRegistry,
        IndexService.ShardStoreDeleter shardStoreDeleter,
        CircuitBreakerService circuitBreakerService,
        BigArrays bigArrays,
        ThreadPool threadPool,
        ScriptService scriptService,
        ClusterService clusterService,
        Client client,
        IndicesQueryCache indicesQueryCache,
        MapperRegistry mapperRegistry,
        IndicesFieldDataCache indicesFieldDataCache,
        IndicesBitsetFilterCache indicesBitsetFilterCache,
        NamedWriteableRegistry namedWriteableRegistry,
        BooleanSupplier idFieldDataEnabled,
        ValuesSourceRegistry valuesSourceRegistry,
        IndexStorePlugin.DirectoryFactory remoteDirectoryFactory,
        BiFunction<IndexSettings, ShardRouting, TranslogFactory> translogFactorySupplier,
        Supplier<TimeValue> clusterDefaultRefreshIntervalSupplier,
        Supplier<Boolean> fixedRefreshIntervalSchedulingEnabled,
        Supplier<Boolean> shardLevelRefreshEnabled,
        RecoverySettings recoverySettings,
        RemoteStoreSettings remoteStoreSettings,
        Consumer<IndexShard> replicator,
        Function<ShardId, ReplicationStats> segmentReplicationStatsProvider,
        Supplier<Integer> clusterDefaultMaxMergeAtOnceSupplier,
        ClusterMergeSchedulerConfig clusterMergeSchedulerConfig,
        CheckedTriFunction<
            ShardPath,
            MapperService,
            IndexSettings,
            DataFormatAwareEngineFactory,
            IOException> dataFormatAwareEngineFactorySupplier
    ) throws IOException {

        return newIndexService(
            indexCreationContext,
            environment,
            xContentRegistry,
            shardStoreDeleter,
            circuitBreakerService,
            bigArrays,
            threadPool,
            scriptService,
            clusterService,
            client,
            indicesQueryCache,
            mapperRegistry,
            indicesFieldDataCache,
            indicesBitsetFilterCache,
            namedWriteableRegistry,
            idFieldDataEnabled,
            valuesSourceRegistry,
            remoteDirectoryFactory,
            translogFactorySupplier,
            clusterDefaultRefreshIntervalSupplier,
            fixedRefreshIntervalSchedulingEnabled,
            shardLevelRefreshEnabled,
            recoverySettings,
            remoteStoreSettings,
            replicator,
            segmentReplicationStatsProvider,
            clusterDefaultMaxMergeAtOnceSupplier,
            clusterMergeSchedulerConfig,
            (DataFormatRegistry) null
        );
    }

    public IndexService newIndexService(
        IndexService.IndexCreationContext indexCreationContext,
        NodeEnvironment environment,
        NamedXContentRegistry xContentRegistry,
        IndexService.ShardStoreDeleter shardStoreDeleter,
        CircuitBreakerService circuitBreakerService,
        BigArrays bigArrays,
        ThreadPool threadPool,
        ScriptService scriptService,
        ClusterService clusterService,
        Client client,
        IndicesQueryCache indicesQueryCache,
        MapperRegistry mapperRegistry,
        IndicesFieldDataCache indicesFieldDataCache,
        IndicesBitsetFilterCache indicesBitsetFilterCache,
        NamedWriteableRegistry namedWriteableRegistry,
        BooleanSupplier idFieldDataEnabled,
        ValuesSourceRegistry valuesSourceRegistry,
        IndexStorePlugin.DirectoryFactory remoteDirectoryFactory,
        BiFunction<IndexSettings, ShardRouting, TranslogFactory> translogFactorySupplier,
        Supplier<TimeValue> clusterDefaultRefreshIntervalSupplier,
        Supplier<Boolean> fixedRefreshIntervalSchedulingEnabled,
        Supplier<Boolean> shardLevelRefreshEnabled,
        RecoverySettings recoverySettings,
        RemoteStoreSettings remoteStoreSettings,
        Consumer<IndexShard> replicator,
        Function<ShardId, ReplicationStats> segmentReplicationStatsProvider,
        Supplier<Integer> clusterDefaultMaxMergeAtOnceSupplier,
        ClusterMergeSchedulerConfig clusterMergeSchedulerConfig,
        DataFormatRegistry dataFormatRegistry
    ) throws IOException {
        final IndexEventListener eventListener = freeze();
        Function<IndexService, CheckedFunction<DirectoryReader, DirectoryReader, IOException>> readerWrapperFactory = composeReaderWrappers(
            additionalIndexReaderWrappers,
            indexReaderWrapper.get()
        );
        eventListener.beforeIndexCreated(indexSettings.getIndex(), indexSettings.getSettings());
        final IndexStorePlugin.DirectoryFactory directoryFactory = getDirectoryFactory(indexSettings, directoryFactories);
        final IndexStorePlugin.CompositeDirectoryFactory compositeDirectoryFactory = getCompositeDirectoryFactory(
            indexSettings,
            compositeDirectoryFactories
        );
        final DataFormatAwareStoreDirectoryFactory dataFormatAwareStoreDirectoryFactory = getDataFormatAwareStoreDirectoryFactory(
            indexSettings,
            dataFormatAwareStoreDirectoryFactories
        );
        final IndexStorePlugin.RecoveryStateFactory recoveryStateFactory = getRecoveryStateFactory(indexSettings, recoveryStateFactories);
        QueryCache queryCache = null;
        IndexAnalyzers indexAnalyzers = null;
        boolean success = false;
        try {
            if (indexSettings.getValue(INDEX_QUERY_CACHE_ENABLED_SETTING)) {
                BiFunction<IndexSettings, IndicesQueryCache, QueryCache> queryCacheProvider = forceQueryCacheProvider.get();
                if (queryCacheProvider == null) {
                    queryCache = new IndexQueryCache(indexSettings, indicesQueryCache);
                } else {
                    queryCache = queryCacheProvider.apply(indexSettings, indicesQueryCache);
                }
            } else {
                queryCache = new DisabledQueryCache(indexSettings);
            }
            if (IndexService.needsMapperService(indexSettings, indexCreationContext)) {
                indexAnalyzers = analysisRegistry.build(indexSettings);
            }
            final IndexService indexService = new IndexService(
                indexSettings,
                indexCreationContext,
                environment,
                xContentRegistry,
                new SimilarityService(indexSettings, scriptService, similarities),
                shardStoreDeleter,
                indexAnalyzers,
                indexerFactory,
                engineConfigFactory,
                circuitBreakerService,
                bigArrays,
                threadPool,
                scriptService,
                clusterService,
                client,
                queryCache,
                directoryFactory,
                compositeDirectoryFactory,
                remoteDirectoryFactory,
                resolveStoreFactory(indexSettings, storeFactories),
                eventListener,
                readerWrapperFactory,
                mapperRegistry,
                indicesFieldDataCache,
                indicesBitsetFilterCache,
                searchOperationListeners,
                indexOperationListeners,
                namedWriteableRegistry,
                idFieldDataEnabled,
                allowExpensiveQueries,
                expressionResolver,
                valuesSourceRegistry,
                recoveryStateFactory,
                translogFactorySupplier,
                clusterDefaultRefreshIntervalSupplier,
                fixedRefreshIntervalSchedulingEnabled,
                shardLevelRefreshEnabled.get(),
                recoverySettings,
                remoteStoreSettings,
                compositeIndexSettings,
                replicator,
                segmentReplicationStatsProvider,
                clusterDefaultMaxMergeAtOnceSupplier,
                clusterMergeSchedulerConfig,
                dataFormatRegistry,
                dataFormatAwareStoreDirectoryFactory,
                nodeCacheService,
                readAccessPolicyProvider,
                indicesFilteredStatsCache
            );
            success = true;
            return indexService;
        } finally {
            if (success == false) {
                IOUtils.closeWhileHandlingException(queryCache, indexAnalyzers);
            }
        }
    }

    private static IndexStorePlugin.DirectoryFactory getDirectoryFactory(
        final IndexSettings indexSettings,
        final Map<String, IndexStorePlugin.DirectoryFactory> indexStoreFactories
    ) {
        final String storeType = indexSettings.getValue(INDEX_STORE_TYPE_SETTING);
        final Type type;
        final Boolean allowMmap = NODE_STORE_ALLOW_MMAP.get(indexSettings.getNodeSettings());
        if (storeType.isEmpty() || Type.FS.getSettingsKey().equals(storeType)) {
            type = defaultStoreType(allowMmap);
        } else {
            if (Type.containsSettingsKey(storeType)) {
                type = Type.fromSettingsKey(storeType);
            } else {
                type = null;
            }
        }
        if (allowMmap == false && (type == Type.MMAPFS || type == Type.HYBRIDFS)) {
            throw new IllegalArgumentException("store type [" + storeType + "] is not allowed because mmap is disabled");
        }
        final IndexStorePlugin.DirectoryFactory factory;
        if (storeType.isEmpty()) {
            factory = DEFAULT_DIRECTORY_FACTORY;
        } else {
            factory = indexStoreFactories.get(storeType);
            if (factory == null) {
                throw new IllegalArgumentException("Unknown store type [" + storeType + "]");
            }
        }

        return new IndexStorePlugin.DirectoryFactory() {
            @Override
            public Directory newDirectory(IndexSettings indexSettings, ShardPath shardPath) throws IOException {
                return new BucketedCompositeDirectory(factory.newDirectory(indexSettings, shardPath));
            }

            @Override
            public Directory newFSDirectory(Path location, LockFactory lockFactory, IndexSettings indexSettings) throws IOException {
                return factory.newFSDirectory(location, lockFactory, indexSettings);
            }
        };
    }

    private static IndexStorePlugin.CompositeDirectoryFactory getCompositeDirectoryFactory(
        final IndexSettings indexSettings,
        final Map<String, IndexStorePlugin.CompositeDirectoryFactory> compositeDirectoryFactories
    ) {
        final String compositeStoreType = indexSettings.getValue(INDEX_COMPOSITE_STORE_TYPE_SETTING);
        final IndexStorePlugin.CompositeDirectoryFactory factory;
        if (compositeStoreType.isEmpty() || compositeDirectoryFactories.isEmpty()) {
            factory = DEFAULT_COMPOSITE_DIRECTORY_FACTORY;
        } else {
            factory = compositeDirectoryFactories.get(compositeStoreType);
            if (factory == null) {
                throw new IllegalArgumentException("Unknown composite store type [" + compositeStoreType + "]");
            }
        }
        return factory;
    }

    private static DataFormatAwareStoreDirectoryFactory getDataFormatAwareStoreDirectoryFactory(
        final IndexSettings indexSettings,
        final Map<String, DataFormatAwareStoreDirectoryFactory> dataFormatAwareStoreDirectoryFactories
    ) {
        if (dataFormatAwareStoreDirectoryFactories.isEmpty()) {
            return null;
        }
        if (indexSettings.isWarmIndex() && indexSettings.isPluggableDataFormatEnabled()) {
            DataFormatAwareStoreDirectoryFactory tiered = dataFormatAwareStoreDirectoryFactories.get(
                TieredDataFormatAwareStoreDirectoryFactory.FACTORY_KEY
            );
            if (tiered != null) {
                return tiered;
            }
        }
        return dataFormatAwareStoreDirectoryFactories.get("default");
    }

    private static IndexStorePlugin.RecoveryStateFactory getRecoveryStateFactory(
        final IndexSettings indexSettings,
        final Map<String, IndexStorePlugin.RecoveryStateFactory> recoveryStateFactories
    ) {
        final String recoveryType = indexSettings.getValue(INDEX_RECOVERY_TYPE_SETTING);

        if (recoveryType.isEmpty()) {
            return DEFAULT_RECOVERY_STATE_FACTORY;
        }

        IndexStorePlugin.RecoveryStateFactory factory = recoveryStateFactories.get(recoveryType);
        if (factory == null) {
            throw new IllegalArgumentException("Unknown recovery type [" + recoveryType + "]");
        }

        return factory;
    }

    private static IndexStorePlugin.StoreFactory resolveStoreFactory(
        final IndexSettings indexSettings,
        final Map<String, IndexStorePlugin.StoreFactory> storeFactories
    ) {
        final String key = indexSettings.getValue(INDEX_STORE_FACTORY_SETTING);
        if (key == null || key.isEmpty()) {
            return new IndexStorePlugin.StoreFactory() {

                @Override
                public Store newStore(
                    ShardId shardId,
                    IndexSettings indexSettings,
                    Directory directory,
                    ShardLock shardLock,
                    Store.OnClose onClose,
                    ShardPath shardPath
                ) throws IOException {
                    return new Store(shardId, indexSettings, directory, shardLock, onClose, shardPath);
                }

                @Override
                public Store newStore(
                    ShardId shardId,
                    IndexSettings indexSettings,
                    Directory directory,
                    ShardLock shardLock,
                    Store.OnClose onClose,
                    ShardPath shardPath,
                    IndexStorePlugin.DirectoryFactory directoryFactory
                ) throws IOException {
                    return new Store(shardId, indexSettings, directory, shardLock, onClose, shardPath, directoryFactory);
                }
            };
        }
        final IndexStorePlugin.StoreFactory factory = storeFactories.get(key);
        if (factory == null) {
            throw new IllegalArgumentException("Unknown store factory [" + key + "]");
        }
        return factory;
    }

    /**
     * creates a new mapper service to do administrative work like mapping updates. This *should not* be used for document parsing.
     * doing so will result in an exception.
     */
    public MapperService newIndexMapperService(
        NamedXContentRegistry xContentRegistry,
        MapperRegistry mapperRegistry,
        ScriptService scriptService,
        DataFormatRegistry dataFormatRegistry
    ) throws IOException {
        return new MapperService(
            indexSettings,
            analysisRegistry.build(indexSettings),
            xContentRegistry,
            new SimilarityService(indexSettings, scriptService, similarities),
            mapperRegistry,
            () -> {
                throw new UnsupportedOperationException("no index query shard context available");
            },
            () -> false,
            scriptService,
            dataFormatRegistry
        );
    }

    /**
     * creates a new mapper service to do administrative work like mapping updates. This *should not* be used for document parsing.
     * doing so will result in an exception.
     * <p>
     * Overload retained for binary compatibility; delegates with no pluggable data format registry.
     */
    public MapperService newIndexMapperService(
        NamedXContentRegistry xContentRegistry,
        MapperRegistry mapperRegistry,
        ScriptService scriptService
    ) throws IOException {
        return newIndexMapperService(xContentRegistry, mapperRegistry, scriptService, null);
    }

    /**
     * Forces a certain query cache to use instead of the default one. If this is set
     * and query caching is not disabled with {@code index.queries.cache.enabled}, then
     * the given provider will be used.
     * NOTE: this can only be set once
     *
     * @see #INDEX_QUERY_CACHE_ENABLED_SETTING
     */
    public void forceQueryCacheProvider(BiFunction<IndexSettings, IndicesQueryCache, QueryCache> queryCacheProvider) {
        ensureNotFrozen();
        this.forceQueryCacheProvider.set(queryCacheProvider);
    }

    /**
     * Sets the node-level cache that scoped relevance statistics for this index are stored in. Without one they are
     * computed on every request.
     *
     * @param indicesFilteredStatsCache the node-level cache
     */
    @ExperimentalApi
    public void setIndicesFilteredStatsCache(IndicesFilteredStatsCache indicesFilteredStatsCache) {
        ensureNotFrozen();
        this.indicesFilteredStatsCache = indicesFilteredStatsCache;
    }

    private void ensureNotFrozen() {
        if (this.frozen.get()) {
            throw new IllegalStateException("Can't modify IndexModule once the index service has been created");
        }
    }

    public static Map<String, IndexStorePlugin.DirectoryFactory> createBuiltInDirectoryFactories(
        Supplier<RepositoriesService> repositoriesService,
        ThreadPool threadPool,
        FileCache remoteStoreFileCache
    ) {
        final Map<String, IndexStorePlugin.DirectoryFactory> factories = new HashMap<>();
        for (Type type : Type.values()) {
            switch (type) {
                case HYBRIDFS:
                case NIOFS:
                case FS:
                case MMAPFS:
                case SIMPLEFS:
                    factories.put(type.getSettingsKey(), DEFAULT_DIRECTORY_FACTORY);
                    break;
                case REMOTE_SNAPSHOT:
                    factories.put(
                        type.getSettingsKey(),
                        new RemoteSnapshotDirectoryFactory(repositoriesService, threadPool, remoteStoreFileCache)
                    );
                    break;
                default:
                    throw new IllegalStateException("No directory factory mapping for built-in type " + type);
            }
        }
        return factories;
    }
}
