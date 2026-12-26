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
 *     http://www.apache.org/licenses/LICENSE-2.0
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

package org.opensearch.cluster.metadata;

import org.opensearch.action.admin.indices.mapping.put.PutMappingClusterStateUpdateRequest;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.ClusterStateTaskExecutor;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.compress.CompressedXContent;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.index.Index;
import org.opensearch.index.IndexService;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.InternalSettingsPlugin;
import org.opensearch.test.OpenSearchSingleNodeTestCase;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

public class MetadataMappingServiceTests extends OpenSearchSingleNodeTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return Collections.singleton(InternalSettingsPlugin.class);
    }

    public void testMappingClusterStateUpdateDoesntChangeExistingIndices() throws Exception {
        final IndexService indexService = createIndex("test", client().admin().indices().prepareCreate("test").setMapping());
        final CompressedXContent currentMapping = indexService.mapperService().documentMapper().mappingSource();

        final MetadataMappingService mappingService = getInstanceFromNode(MetadataMappingService.class);
        final ClusterService clusterService = getInstanceFromNode(ClusterService.class);
        // TODO - it will be nice to get a random mapping generator
        final PutMappingClusterStateUpdateRequest request = new PutMappingClusterStateUpdateRequest(
            "{ \"properties\": { \"field\": { \"type\": \"text\" }}}"
        );
        request.indices(new Index[] { indexService.index() });
        final ClusterStateTaskExecutor.ClusterTasksResult<PutMappingClusterStateUpdateRequest> result = mappingService.putMappingExecutor
            .execute(clusterService.state(), Collections.singletonList(request));
        // the task completed successfully
        assertThat(result.executionResults.size(), equalTo(1));
        assertTrue(result.executionResults.values().iterator().next().isSuccess());
        // the task really was a mapping update
        assertThat(
            indexService.mapperService().documentMapper().mappingSource(),
            not(equalTo(result.resultingState.metadata().index("test").mapping().source()))
        );
        // since we never committed the cluster state update, the in-memory state is unchanged
        assertThat(indexService.mapperService().documentMapper().mappingSource(), equalTo(currentMapping));
    }

    public void testClusterStateIsNotChangedWithIdenticalMappings() throws Exception {
        createIndex("test", client().admin().indices().prepareCreate("test"));

        final MetadataMappingService mappingService = getInstanceFromNode(MetadataMappingService.class);
        final ClusterService clusterService = getInstanceFromNode(ClusterService.class);
        final PutMappingClusterStateUpdateRequest request = new PutMappingClusterStateUpdateRequest(
            "{ \"properties\" { \"field\": { \"type\": \"text\" }}}"
        );
        ClusterState result = mappingService.putMappingExecutor.execute(
            clusterService.state(),
            Collections.singletonList(request)
        ).resultingState;

        assertFalse(result != clusterService.state());

        ClusterState result2 = mappingService.putMappingExecutor.execute(result, Collections.singletonList(request)).resultingState;

        assertSame(result, result2);
    }

    public void testMappingVersion() throws Exception {
        final IndexService indexService = createIndex("test", client().admin().indices().prepareCreate("test"));
        final long previousVersion = indexService.getMetadata().getMappingVersion();
        final MetadataMappingService mappingService = getInstanceFromNode(MetadataMappingService.class);
        final ClusterService clusterService = getInstanceFromNode(ClusterService.class);
        final PutMappingClusterStateUpdateRequest request = new PutMappingClusterStateUpdateRequest(
            "{ \"properties\": { \"field\": { \"type\": \"text\" }}}"
        );
        request.indices(new Index[] { indexService.index() });
        final ClusterStateTaskExecutor.ClusterTasksResult<PutMappingClusterStateUpdateRequest> result = mappingService.putMappingExecutor
            .execute(clusterService.state(), Collections.singletonList(request));
        assertThat(result.executionResults.size(), equalTo(1));
        assertTrue(result.executionResults.values().iterator().next().isSuccess());
        assertThat(result.resultingState.metadata().index("test").getMappingVersion(), equalTo(1 + previousVersion));
    }

    public void testMappingVersionUnchanged() throws Exception {
        final IndexService indexService = createIndex("test", client().admin().indices().prepareCreate("test").setMapping());
        final long previousVersion = indexService.getMetadata().getMappingVersion();
        final MetadataMappingService mappingService = getInstanceFromNode(MetadataMappingService.class);
        final ClusterService clusterService = getInstanceFromNode(ClusterService.class);
        final PutMappingClusterStateUpdateRequest request = new PutMappingClusterStateUpdateRequest("{ \"properties\": {}}");
        request.indices(new Index[] { indexService.index() });
        final ClusterStateTaskExecutor.ClusterTasksResult<PutMappingClusterStateUpdateRequest> result = mappingService.putMappingExecutor
            .execute(clusterService.state(), Collections.singletonList(request));
        assertThat(result.executionResults.size(), equalTo(1));
        assertTrue(result.executionResults.values().iterator().next().isSuccess());
        assertThat(result.resultingState.metadata().index("test").getMappingVersion(), equalTo(previousVersion));
    }

    private IndexService createIndexWithTwoLongFields(long limit, boolean ignoreDynamicBeyondLimit) {
        return createIndex(
            "test",
            client().admin()
                .indices()
                .prepareCreate("test")
                .setSettings(
                    Settings.builder()
                        .put(MapperService.INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), limit)
                        .put(MapperService.INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.getKey(), ignoreDynamicBeyondLimit)
                )
                .setMapping("a", "type=long", "b", "type=long")
        );
    }

    private static PutMappingClusterStateUpdateRequest addLongField(IndexService indexService, String field, boolean dynamicUpdate) {
        return new PutMappingClusterStateUpdateRequest("{ \"properties\": { \"" + field + "\": { \"type\": \"long\" }}}").indices(
            new Index[] { indexService.index() }
        ).dynamicUpdate(dynamicUpdate);
    }

    @SuppressWarnings("unchecked")
    private static Set<String> mappedFields(ClusterState state) {
        return ((Map<String, Object>) state.metadata().index("test").mapping().sourceAsMap().get("properties")).keySet();
    }

    public void testDynamicUpdateBeyondLimitLeavesTheMappingAsItIs() throws Exception {
        final IndexService indexService = createIndexWithTwoLongFields(2, true);
        final ClusterState state = getInstanceFromNode(ClusterService.class).state();
        final PutMappingClusterStateUpdateRequest request = addLongField(indexService, "c", true);

        final ClusterStateTaskExecutor.ClusterTasksResult<PutMappingClusterStateUpdateRequest> result = getInstanceFromNode(
            MetadataMappingService.class
        ).putMappingExecutor.execute(state, Collections.singletonList(request));

        // the shard that asked is told to carry on, and finds out from the mapping it already should have that there is no room
        assertTrue(result.executionResults.get(request).isSuccess());
        assertSame(state, result.resultingState);
    }

    public void testDynamicUpdateWithinLimitIsApplied() throws Exception {
        final IndexService indexService = createIndexWithTwoLongFields(3, true);
        final ClusterState state = getInstanceFromNode(ClusterService.class).state();
        final PutMappingClusterStateUpdateRequest request = addLongField(indexService, "c", true);

        final ClusterStateTaskExecutor.ClusterTasksResult<PutMappingClusterStateUpdateRequest> result = getInstanceFromNode(
            MetadataMappingService.class
        ).putMappingExecutor.execute(state, Collections.singletonList(request));

        assertTrue(result.executionResults.get(request).isSuccess());
        assertEquals(Set.of("a", "b", "c"), mappedFields(result.resultingState));
        assertThat(
            result.resultingState.metadata().index("test").getMappingVersion(),
            equalTo(1 + state.metadata().index("test").getMappingVersion())
        );
    }

    public void testTwoDynamicUpdatesForTheLastSlot() throws Exception {
        final IndexService indexService = createIndexWithTwoLongFields(3, true);
        final ClusterState state = getInstanceFromNode(ClusterService.class).state();
        // two shards saw one free slot each, and each asks for a field of its own
        final PutMappingClusterStateUpdateRequest first = addLongField(indexService, "c", true);
        final PutMappingClusterStateUpdateRequest second = addLongField(indexService, "d", true);

        final ClusterStateTaskExecutor.ClusterTasksResult<PutMappingClusterStateUpdateRequest> result = getInstanceFromNode(
            MetadataMappingService.class
        ).putMappingExecutor.execute(state, List.of(first, second));

        assertTrue(result.executionResults.get(first).isSuccess());
        assertTrue(result.executionResults.get(second).isSuccess());
        assertEquals(Set.of("a", "b", "c"), mappedFields(result.resultingState));
        assertThat(
            result.resultingState.metadata().index("test").getMappingVersion(),
            equalTo(1 + state.metadata().index("test").getMappingVersion())
        );
    }

    public void testDynamicUpdateBeyondLimitFailsWithoutTheSetting() throws Exception {
        final IndexService indexService = createIndexWithTwoLongFields(2, false);
        final ClusterState state = getInstanceFromNode(ClusterService.class).state();
        final PutMappingClusterStateUpdateRequest request = addLongField(indexService, "c", true);

        final ClusterStateTaskExecutor.ClusterTasksResult<PutMappingClusterStateUpdateRequest> result = getInstanceFromNode(
            MetadataMappingService.class
        ).putMappingExecutor.execute(state, Collections.singletonList(request));

        assertFalse(result.executionResults.get(request).isSuccess());
        assertThat(
            result.executionResults.get(request).getFailure().getMessage(),
            containsString("Limit of total fields [2] has been exceeded")
        );
        assertSame(state, result.resultingState);
    }

    public void testPutMappingBeyondLimitStillFailsWithTheSetting() throws Exception {
        final IndexService indexService = createIndexWithTwoLongFields(2, true);
        final ClusterState state = getInstanceFromNode(ClusterService.class).state();
        // a user asking for a field by name must be told that it was not added
        final PutMappingClusterStateUpdateRequest request = addLongField(indexService, "c", false);

        final ClusterStateTaskExecutor.ClusterTasksResult<PutMappingClusterStateUpdateRequest> result = getInstanceFromNode(
            MetadataMappingService.class
        ).putMappingExecutor.execute(state, Collections.singletonList(request));

        assertFalse(result.executionResults.get(request).isSuccess());
        assertThat(
            result.executionResults.get(request).getFailure().getMessage(),
            containsString("Limit of total fields [2] has been exceeded")
        );
        assertSame(state, result.resultingState);
    }
}
