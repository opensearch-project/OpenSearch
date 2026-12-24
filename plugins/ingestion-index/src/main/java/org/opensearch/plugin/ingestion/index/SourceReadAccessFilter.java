/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.index;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.admin.indices.create.CreateIndexAction;
import org.opensearch.action.admin.indices.create.CreateIndexRequest;
import org.opensearch.action.admin.indices.settings.put.UpdateSettingsAction;
import org.opensearch.action.admin.indices.settings.put.UpdateSettingsRequest;
import org.opensearch.action.admin.indices.shrink.ResizeAction;
import org.opensearch.action.admin.indices.shrink.ResizeRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.action.support.ActionRequestMetadata;
import org.opensearch.action.support.ContextPreservingActionListener;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.metadata.MetadataIndexTemplateService;
import org.opensearch.common.Nullable;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.tasks.Task;
import org.opensearch.transport.client.Client;

import java.util.Locale;
import java.util.function.Supplier;

/**
 * Requires the user who points an index at an {@code INDEX} ingestion source to be able to read that source.
 * <p>
 * The consumer reads the source with the node's identity, so without this check any user who can create an index could
 * copy a source they cannot read. Before an index is created, resized or has its source changed, the filter searches the
 * source <em>as the calling user</em>; the request only proceeds if that search succeeds. With the security plugin
 * installed the search is authorized like any other request of the user, so a user without read permission on the source
 * is rejected.
 * <p>
 * Limits: the check is made once, when the source is set. Permissions revoked later, and document- or field-level
 * security on the source, are not enforced on the copy, because the consumer has no user identity.
 */
public class SourceReadAccessFilter implements ActionFilter {

    static final String TYPE_KEY = IndexMetadata.SETTING_INGESTION_SOURCE_TYPE;
    static final String SOURCE_INDEX_KEY = IndexMetadata.INGESTION_SOURCE_PARAMS_SETTING.getKey() + IndexSourceConfig.PROP_SOURCE_INDEX;

    private final Supplier<Client> clientSupplier;
    private final Supplier<ClusterState> stateSupplier;
    private final Supplier<IndexNameExpressionResolver> resolverSupplier;

    /**
     * Constructor.
     * @param clientSupplier supplies the node client
     * @param stateSupplier supplies the current cluster state
     * @param resolverSupplier supplies the index name expression resolver, used to resolve date math in index names
     */
    public SourceReadAccessFilter(
        Supplier<Client> clientSupplier,
        Supplier<ClusterState> stateSupplier,
        Supplier<IndexNameExpressionResolver> resolverSupplier
    ) {
        this.clientSupplier = clientSupplier;
        this.stateSupplier = stateSupplier;
        this.resolverSupplier = resolverSupplier;
    }

    /**
     * After the security plugin's filter, which runs first and authenticates the user.
     */
    @Override
    public int order() {
        return 0;
    }

    @Override
    public <Request extends ActionRequest, Response extends ActionResponse> void apply(
        Task task,
        String action,
        Request request,
        ActionRequestMetadata<Request, Response> actionRequestMetadata,
        ActionListener<Response> listener,
        ActionFilterChain<Request, Response> chain
    ) {
        final String sourceIndex;
        try {
            sourceIndex = requestedSource(action, request);
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        }
        if (sourceIndex == null) {
            chain.proceed(task, action, request, listener);
            return;
        }
        Client client = clientSupplier.get();
        if (client == null) {
            listener.onFailure(new IllegalStateException("the node client is not available yet"));
            return;
        }
        // run in the current thread context: it carries the calling user, so the search is authorized as that user
        SearchRequest check = new SearchRequest(sourceIndex).indicesOptions(IndicesOptions.strictSingleIndexNoExpandForbidClosed())
            .source(new SearchSourceBuilder().size(0).trackTotalHits(false).terminateAfter(1));
        ActionListener<Response> preserving = ContextPreservingActionListener.wrapPreservingContext(
            listener,
            client.threadPool().getThreadContext()
        );
        client.search(
            check,
            ActionListener.wrap(response -> chain.proceed(task, action, request, preserving), e -> preserving.onFailure(e))
        );
    }

    /**
     * Returns the source index whose read access must be verified for the request, or {@code null} if none.
     */
    @Nullable
    String requestedSource(String action, ActionRequest request) {
        switch (action) {
            case CreateIndexAction.NAME:
                return sourceOfNewIndex((CreateIndexRequest) request);
            case ResizeAction.NAME: {
                ResizeRequest resize = (ResizeRequest) request;
                ClusterState state = requireState();
                IndexMetadata resized = state.metadata().index(resize.getSourceIndex());
                // the target inherits the settings of the resized index; a missing one fails in the resize itself
                Settings inherited = resized == null ? Settings.EMPTY : resized.getSettings();
                return sourceOf(Settings.builder().put(inherited).put(normalized(resize.getTargetIndexRequest().settings())).build());
            }
            case UpdateSettingsAction.NAME: {
                // the type is not dynamic: only a new source of an existing ingestion needs a check
                String source = normalized(((UpdateSettingsRequest) request).settings()).get(SOURCE_INDEX_KEY);
                return source == null || source.isEmpty() ? null : source;
            }
            default:
                return null;
        }
    }

    private String sourceOfNewIndex(CreateIndexRequest request) {
        Settings requested = normalized(request.settings());
        // the settings of matching templates apply too, so that a template cannot be used to get around the check
        Settings fromTemplates = templateSettings(request.index(), requested);
        return sourceOf(Settings.builder().put(fromTemplates).put(requested).build());
    }

    private Settings templateSettings(String index, Settings requested) {
        ClusterState state = requireState();
        IndexNameExpressionResolver resolver = resolverSupplier.get();
        String name = resolver == null ? index : resolver.resolveDateMathExpression(index);
        Metadata metadata = state.metadata();
        Boolean hidden = IndexMetadata.INDEX_HIDDEN_SETTING.exists(requested) ? IndexMetadata.INDEX_HIDDEN_SETTING.get(requested) : null;
        String v2Template = MetadataIndexTemplateService.findV2Template(metadata, name, Boolean.TRUE.equals(hidden));
        if (v2Template != null) {
            return MetadataIndexTemplateService.resolveSettings(metadata, v2Template);
        }
        return MetadataIndexTemplateService.resolveSettings(MetadataIndexTemplateService.findV1Templates(metadata, name, hidden));
    }

    @Nullable
    private static String sourceOf(Settings settings) {
        String type = settings.get(TYPE_KEY);
        if (type == null || IndexIngestionPlugin.TYPE.equals(type.toUpperCase(Locale.ROOT)) == false) {
            return null;
        }
        String source = settings.get(SOURCE_INDEX_KEY);
        // a missing source is a configuration error that the consumer reports
        return source == null || source.isEmpty() ? null : source;
    }

    // the create and update settings actions accept keys without the "index." prefix
    private static Settings normalized(Settings settings) {
        return Settings.builder().put(settings).normalizePrefix(IndexMetadata.INDEX_SETTING_PREFIX).build();
    }

    private ClusterState requireState() {
        ClusterState state = stateSupplier.get();
        if (state == null) {
            throw new IllegalStateException("the cluster state is not available yet");
        }
        return state;
    }
}
