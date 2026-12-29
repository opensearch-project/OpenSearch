/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.index;

import org.opensearch.OpenSearchSecurityException;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.admin.indices.template.put.PutIndexTemplateRequest;
import org.opensearch.action.search.SearchAction;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.action.support.ActionRequestMetadata;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.plugins.ActionPlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.tasks.Task;
import org.opensearch.test.OpenSearchSingleNodeTestCase;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;

/**
 * Setting an {@code INDEX} ingestion source requires the calling user to be able to read it. Read permissions are
 * simulated by a filter that, like the security plugin's, runs first and denies searches on {@link #SECRET}.
 */
public class SourceReadAccessFilterTests extends OpenSearchSingleNodeTestCase {
    private static final String READABLE = "readable";
    private static final String SECRET = "secret";

    /** Stands in for the security plugin: the caller cannot read {@link #SECRET}. */
    public static class DenySecretPlugin extends Plugin implements ActionPlugin {
        @Override
        public List<ActionFilter> getActionFilters() {
            return List.of(new ActionFilter() {
                @Override
                public int order() {
                    return Integer.MIN_VALUE;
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
                    if (action.equals(SearchAction.NAME) && Arrays.asList(((SearchRequest) request).indices()).contains(SECRET)) {
                        listener.onFailure(new OpenSearchSecurityException("no permissions for [" + SECRET + "]", RestStatus.FORBIDDEN));
                        return;
                    }
                    chain.proceed(task, action, request, listener);
                }
            });
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(IndexIngestionPlugin.class, DenySecretPlugin.class);
    }

    private void createSources() {
        for (String name : List.of(READABLE, SECRET)) {
            createIndex(
                name,
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexIngestionPlugin.ALLOW_AS_SOURCE.getKey(), true)
                    .build()
            );
        }
    }

    private static Settings target(String source) {
        // without the "index." prefix, as users commonly write them
        return Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .put("index.replication.type", "SEGMENT")
            .put("ingestion_source.type", "index")
            .put("ingestion_source.pointer.init.reset", "earliest")
            .put("ingestion_source.param.source_index", source)
            .build();
    }

    public void testTargetOfAReadableSourceIsCreated() {
        createSources();
        assertTrue(client().admin().indices().prepareCreate("dst").setSettings(target(READABLE)).get().isAcknowledged());
    }

    public void testTargetOfAnUnreadableSourceIsRejected() {
        createSources();
        OpenSearchSecurityException e = expectThrows(
            OpenSearchSecurityException.class,
            () -> client().admin().indices().prepareCreate("dst").setSettings(target(SECRET)).get()
        );
        assertEquals(RestStatus.FORBIDDEN, e.status());
        assertFalse(client().admin().indices().prepareExists("dst").get().isExists());
    }

    public void testTargetOfAMissingSourceIsRejected() {
        // otherwise a source created later would never be checked
        expectThrows(
            IndexNotFoundException.class,
            () -> client().admin().indices().prepareCreate("dst").setSettings(target("missing")).get()
        );
    }

    public void testSourceFromATemplateIsChecked() {
        createSources();
        PutIndexTemplateRequest template = new PutIndexTemplateRequest("ingest").patterns(List.of("dst*")).settings(target(SECRET));
        assertTrue(client().admin().indices().putTemplate(template).actionGet().isAcknowledged());
        expectThrows(OpenSearchSecurityException.class, () -> client().admin().indices().prepareCreate("dst-1").get());
    }

    public void testChangingTheSourceToAnUnreadableIndexIsRejected() {
        createSources();
        client().admin().indices().prepareCreate("dst").setSettings(target(READABLE)).get();
        expectThrows(
            OpenSearchSecurityException.class,
            () -> client().admin()
                .indices()
                .prepareUpdateSettings("dst")
                .setSettings(Settings.builder().put("ingestion_source.param.source_index", SECRET))
                .get()
        );
        assertEquals(
            READABLE,
            client().admin().indices().prepareGetSettings("dst").get().getSetting("dst", SourceReadAccessFilter.SOURCE_INDEX_KEY)
        );
    }

    public void testIndicesWithoutAnIndexSourceAreNotChecked() {
        createIndex("plain", Settings.builder().put("index.ingestion_source.param.unrelated", SECRET).build());
        client().admin().indices().prepareUpdateSettings("plain").setSettings(Settings.builder().put("index.number_of_replicas", 0)).get();
    }
}
