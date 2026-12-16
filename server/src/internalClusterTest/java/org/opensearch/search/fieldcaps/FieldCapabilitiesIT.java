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

package org.opensearch.search.fieldcaps;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.opensearch.action.NoShardAvailableActionException;
import org.opensearch.action.fieldcaps.FieldCapabilities;
import org.opensearch.action.fieldcaps.FieldCapabilitiesAction;
import org.opensearch.action.fieldcaps.FieldCapabilitiesIndexRequest;
import org.opensearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.opensearch.action.index.IndexRequestBuilder;
import org.opensearch.cluster.ClusterState;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.plugins.MapperPlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.ParameterizedStaticSettingsOpenSearchIntegTestCase;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.transport.TransportService;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Predicate;

import static org.opensearch.search.SearchService.CLUSTER_CONCURRENT_SEGMENT_SEARCH_SETTING;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;

public class FieldCapabilitiesIT extends ParameterizedStaticSettingsOpenSearchIntegTestCase {

    public FieldCapabilitiesIT(Settings staticSettings) {
        super(staticSettings);
    }

    @ParametersFactory
    public static Collection<Object[]> parameters() {
        return Arrays.asList(
            new Object[] { Settings.builder().put(CLUSTER_CONCURRENT_SEGMENT_SEARCH_SETTING.getKey(), false).build() },
            new Object[] { Settings.builder().put(CLUSTER_CONCURRENT_SEGMENT_SEARCH_SETTING.getKey(), true).build() }
        );
    }

    @Before
    public void setUp() throws Exception {
        super.setUp();

        XContentBuilder oldIndexMapping = XContentFactory.jsonBuilder()
            .startObject()
            .startObject("_doc")
            .startObject("properties")
            .startObject("distance")
            .field("type", "double")
            .endObject()
            .startObject("route_length_miles")
            .field("type", "alias")
            .field("path", "distance")
            .endObject()
            .startObject("playlist")
            .field("type", "text")
            .endObject()
            .startObject("secret_soundtrack")
            .field("type", "alias")
            .field("path", "playlist")
            .endObject()
            .startObject("old_field")
            .field("type", "long")
            .endObject()
            .startObject("new_field")
            .field("type", "alias")
            .field("path", "old_field")
            .endObject()
            .endObject()
            .endObject()
            .endObject();
        assertAcked(prepareCreate("old_index").setMapping(oldIndexMapping));

        XContentBuilder newIndexMapping = XContentFactory.jsonBuilder()
            .startObject()
            .startObject("_doc")
            .startObject("properties")
            .startObject("distance")
            .field("type", "text")
            .endObject()
            .startObject("route_length_miles")
            .field("type", "double")
            .endObject()
            .startObject("new_field")
            .field("type", "long")
            .endObject()
            .endObject()
            .endObject()
            .endObject();
        assertAcked(prepareCreate("new_index").setMapping(newIndexMapping));
        assertAcked(client().admin().indices().prepareAliases().addAlias("new_index", "current"));
    }

    public static class FieldFilterPlugin extends Plugin implements MapperPlugin {
        @Override
        public Function<String, Predicate<String>> getFieldFilter() {
            return index -> field -> !field.equals("playlist");
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return Arrays.asList(FieldFilterPlugin.class, MockTransportService.TestPlugin.class);
    }

    public void testFieldAlias() {
        FieldCapabilitiesResponse response = client().prepareFieldCaps().setFields("distance", "route_length_miles").get();

        assertIndices(response, "old_index", "new_index");
        // Ensure the response has entries for both requested fields.
        assertTrue(response.get().containsKey("distance"));
        assertTrue(response.get().containsKey("route_length_miles"));

        // Check the capabilities for the 'distance' field.
        Map<String, FieldCapabilities> distance = response.getField("distance");
        assertEquals(2, distance.size());

        assertTrue(distance.containsKey("double"));
        assertEquals(
            new FieldCapabilities("distance", "double", true, true, new String[] { "old_index" }, null, null, Collections.emptyMap()),
            distance.get("double")
        );

        assertTrue(distance.containsKey("text"));
        assertEquals(
            new FieldCapabilities("distance", "text", true, false, new String[] { "new_index" }, null, null, Collections.emptyMap()),
            distance.get("text")
        );

        // Check the capabilities for the 'route_length_miles' alias.
        Map<String, FieldCapabilities> routeLength = response.getField("route_length_miles");
        assertEquals(1, routeLength.size());

        assertTrue(routeLength.containsKey("double"));
        assertEquals(
            new FieldCapabilities("route_length_miles", "double", true, true, null, null, null, Collections.emptyMap()),
            routeLength.get("double")
        );
    }

    public void testFieldAliasWithWildcard() {
        FieldCapabilitiesResponse response = client().prepareFieldCaps().setFields("route*").get();

        assertIndices(response, "old_index", "new_index");
        assertEquals(1, response.get().size());
        assertTrue(response.get().containsKey("route_length_miles"));
    }

    public void testFieldAliasFiltering() {
        FieldCapabilitiesResponse response = client().prepareFieldCaps().setFields("secret-soundtrack", "route_length_miles").get();
        assertIndices(response, "old_index", "new_index");
        assertEquals(1, response.get().size());
        assertTrue(response.get().containsKey("route_length_miles"));
    }

    public void testFieldAliasFilteringWithWildcard() {
        FieldCapabilitiesResponse response = client().prepareFieldCaps().setFields("distance", "secret*").get();
        assertIndices(response, "old_index", "new_index");
        assertEquals(1, response.get().size());
        assertTrue(response.get().containsKey("distance"));
    }

    public void testWithUnmapped() {
        FieldCapabilitiesResponse response = client().prepareFieldCaps().setFields("new_field", "old_field").setIncludeUnmapped(true).get();
        assertIndices(response, "old_index", "new_index");

        assertEquals(2, response.get().size());
        assertTrue(response.get().containsKey("old_field"));

        Map<String, FieldCapabilities> oldField = response.getField("old_field");
        assertEquals(2, oldField.size());

        assertTrue(oldField.containsKey("long"));
        assertEquals(
            new FieldCapabilities("old_field", "long", true, true, new String[] { "old_index" }, null, null, Collections.emptyMap()),
            oldField.get("long")
        );

        assertTrue(oldField.containsKey("unmapped"));
        assertEquals(
            new FieldCapabilities("old_field", "unmapped", false, false, new String[] { "new_index" }, null, null, Collections.emptyMap()),
            oldField.get("unmapped")
        );

        Map<String, FieldCapabilities> newField = response.getField("new_field");
        assertEquals(1, newField.size());

        assertTrue(newField.containsKey("long"));
        assertEquals(
            new FieldCapabilities("new_field", "long", true, true, null, null, null, Collections.emptyMap()),
            newField.get("long")
        );
    }

    public void testWithIndexAlias() {
        FieldCapabilitiesResponse response = client().prepareFieldCaps("current").setFields("*").get();
        assertIndices(response, "new_index");

        FieldCapabilitiesResponse response1 = client().prepareFieldCaps("current", "old_index").setFields("*").get();
        assertIndices(response1, "old_index", "new_index");
        FieldCapabilitiesResponse response2 = client().prepareFieldCaps("current", "old_index", "new_index").setFields("*").get();
        assertEquals(response1, response2);
    }

    public void testWithIndexFilter() throws InterruptedException {
        assertAcked(prepareCreate("index-1").setMapping("timestamp", "type=date", "field1", "type=keyword"));
        assertAcked(prepareCreate("index-2").setMapping("timestamp", "type=date", "field1", "type=long"));

        List<IndexRequestBuilder> reqs = new ArrayList<>();
        reqs.add(client().prepareIndex("index-1").setSource("timestamp", "2015-07-08"));
        reqs.add(client().prepareIndex("index-1").setSource("timestamp", "2018-07-08"));
        reqs.add(client().prepareIndex("index-2").setSource("timestamp", "2019-10-12"));
        reqs.add(client().prepareIndex("index-2").setSource("timestamp", "2020-07-08"));
        indexRandom(true, reqs);

        FieldCapabilitiesResponse response = client().prepareFieldCaps("index-*").setFields("*").get();
        assertIndices(response, "index-1", "index-2");
        Map<String, FieldCapabilities> newField = response.getField("field1");
        assertEquals(2, newField.size());
        assertTrue(newField.containsKey("long"));
        assertTrue(newField.containsKey("keyword"));

        response = client().prepareFieldCaps("index-*")
            .setFields("*")
            .setIndexFilter(QueryBuilders.rangeQuery("timestamp").gte("2019-11-01"))
            .get();
        assertIndices(response, "index-2");
        newField = response.getField("field1");
        assertEquals(1, newField.size());
        assertTrue(newField.containsKey("long"));

        response = client().prepareFieldCaps("index-*")
            .setFields("*")
            .setIndexFilter(QueryBuilders.rangeQuery("timestamp").lte("2017-01-01"))
            .get();
        assertIndices(response, "index-1");
        newField = response.getField("field1");
        assertEquals(1, newField.size());
        assertTrue(newField.containsKey("keyword"));
    }

    public void testDynamicPropertiesAcrossShards() throws Exception {
        assertAcked(
            prepareCreate("dynamic-fields").setSettings(Settings.builder().put("number_of_shards", 2).put("number_of_replicas", 0))
                .setMapping(dynamicPropertiesMapping("long"))
        );
        ensureGreen("dynamic-fields");
        String originalMapping = client().admin()
            .indices()
            .prepareGetMappings("dynamic-fields")
            .get()
            .mappings()
            .get("dynamic-fields")
            .source()
            .toString();
        client().prepareIndex("dynamic-fields")
            .setRouting(routingKeyForShard("dynamic-fields", 0))
            .setSource("first_i", 1, "playlist", "hidden")
            .get();
        client().prepareIndex("dynamic-fields")
            .setRouting(routingKeyForShard("dynamic-fields", 1))
            .setSource("second_i", 3, "name_s", "value")
            .get();
        refresh("dynamic-fields");

        FieldCapabilitiesResponse defaultResponse = client().prepareFieldCaps("dynamic-fields").setFields("*").get();
        assertFalse(defaultResponse.get().containsKey("first_i"));
        assertFalse(defaultResponse.get().containsKey("second_i"));
        assertFalse(defaultResponse.get().containsKey("name_s"));

        FieldCapabilitiesResponse response = client().prepareFieldCaps("dynamic-fields")
            .setFields("*")
            .setIncludeDynamicProperties(true)
            .get();
        assertTrue(response.get().keySet().containsAll(Set.of("first_i", "second_i", "name_s")));
        assertFalse(response.get().containsKey("playlist"));
        assertTrue(response.getField("first_i").get("long").isSearchable());
        assertTrue(response.getField("first_i").get("long").isAggregatable());

        response = client().prepareFieldCaps("dynamic-fields").setFields("*_i").setIncludeDynamicProperties(true).get();
        assertEquals(Set.of("first_i", "second_i"), response.get().keySet());

        FieldCapabilitiesResponse unseen = client().prepareFieldCaps("dynamic-fields").setFields("never_seen_i").get();
        assertTrue(unseen.get().containsKey("never_seen_i"));
        assertEquals(unseen, client().prepareFieldCaps("dynamic-fields").setFields("never_seen_i").setIncludeDynamicProperties(true).get());
        assertEquals(
            originalMapping,
            client().admin().indices().prepareGetMappings("dynamic-fields").get().mappings().get("dynamic-fields").source().toString()
        );
    }

    public void testDynamicPropertiesAcrossIndices() throws Exception {
        assertAcked(prepareCreate("dynamic-long").setMapping(dynamicPropertiesMapping("long")));
        assertAcked(prepareCreate("dynamic-keyword").setMapping(dynamicPropertiesMapping("keyword")));
        client().prepareIndex("dynamic-long").setSource("shared_i", 1, "only_i", 2).get();
        client().prepareIndex("dynamic-keyword").setSource("shared_i", "value").get();
        refresh("dynamic-long", "dynamic-keyword");

        FieldCapabilitiesResponse response = client().prepareFieldCaps("dynamic-long", "dynamic-keyword")
            .setFields("*_i")
            .setIncludeDynamicProperties(true)
            .setIncludeUnmapped(true)
            .get();
        assertIndices(response, "dynamic-long", "dynamic-keyword");
        assertEquals(Set.of("long", "keyword"), response.getField("shared_i").keySet());
        assertArrayEquals(new String[] { "dynamic-long" }, response.getField("shared_i").get("long").indices());
        assertArrayEquals(new String[] { "dynamic-keyword" }, response.getField("shared_i").get("keyword").indices());
        assertEquals(Set.of("long", "unmapped"), response.getField("only_i").keySet());
        assertArrayEquals(new String[] { "dynamic-keyword" }, response.getField("only_i").get("unmapped").indices());
    }

    public void testDynamicPropertiesIndexFilterIncludesFieldsFromEveryShard() throws Exception {
        assertAcked(
            prepareCreate("dynamic-filtered").setSettings(Settings.builder().put("number_of_shards", 2).put("number_of_replicas", 0))
                .setMapping(dynamicPropertiesMapping("long"))
        );
        assertAcked(prepareCreate("dynamic-excluded").setMapping(dynamicPropertiesMapping("long")));
        ensureGreen("dynamic-filtered", "dynamic-excluded");
        client().prepareIndex("dynamic-filtered")
            .setRouting(routingKeyForShard("dynamic-filtered", 0))
            .setSource("timestamp", "2015-01-01", "early_i", 1)
            .get();
        client().prepareIndex("dynamic-filtered")
            .setRouting(routingKeyForShard("dynamic-filtered", 1))
            .setSource("timestamp", "2020-01-01", "late_i", 2)
            .get();
        client().prepareIndex("dynamic-excluded").setSource("timestamp", "2010-01-01", "excluded_i", 3).get();
        refresh("dynamic-filtered", "dynamic-excluded");

        FieldCapabilitiesResponse response = client().prepareFieldCaps("dynamic-filtered", "dynamic-excluded")
            .setFields("*_i")
            .setIncludeDynamicProperties(true)
            .setIndexFilter(QueryBuilders.rangeQuery("timestamp").gte("2019-01-01"))
            .get();
        assertIndices(response, "dynamic-filtered");
        assertEquals(Set.of("early_i", "late_i"), response.get().keySet());
    }

    public void testDynamicPropertiesFailWhenOneShardFails() throws Exception {
        assertAcked(
            prepareCreate("dynamic-partial").setSettings(
                Settings.builder().put("index.number_of_shards", 2).put("index.number_of_replicas", 0)
            ).setMapping(dynamicPropertiesMapping("long"))
        );
        ensureGreen("dynamic-partial");
        for (int shard = 0; shard < 2; shard++) {
            client().prepareIndex("dynamic-partial")
                .setRouting(routingKeyForShard("dynamic-partial", shard))
                .setSource("shard_" + shard + "_i", shard)
                .get();
        }
        refresh("dynamic-partial");
        assertEquals(
            Set.of("shard_0_i", "shard_1_i"),
            client().prepareFieldCaps("dynamic-partial").setFields("*_i").setIncludeDynamicProperties(true).get().get().keySet()
        );

        ClusterState state = client().admin().cluster().prepareState().get().getState();
        String failedNode = state.nodes()
            .get(state.routingTable().index("dynamic-partial").shard(1).primaryShard().currentNodeId())
            .getName();
        MockTransportService service = (MockTransportService) internalCluster().getInstance(TransportService.class, failedNode);
        AtomicBoolean shardFailed = new AtomicBoolean();
        service.<FieldCapabilitiesIndexRequest>addRequestHandlingBehavior(
            FieldCapabilitiesAction.NAME + "[index][s]",
            (handler, request, channel, task) -> {
                if (request.shardId().id() == 1) {
                    shardFailed.set(true);
                    channel.sendResponse(new NoShardAvailableActionException(request.shardId(), "simulated shard failure"));
                } else {
                    handler.messageReceived(request, channel, task);
                }
            }
        );
        try {
            expectThrows(
                NoShardAvailableActionException.class,
                () -> client().prepareFieldCaps("dynamic-partial").setFields("*_i").setIncludeDynamicProperties(true).get()
            );
            assertTrue("the shard failure must be exercised", shardFailed.get());
            FieldCapabilitiesResponse defaultResponse = client().prepareFieldCaps("dynamic-partial").setFields("timestamp").get();
            assertIndices(defaultResponse, "dynamic-partial");
            assertTrue(defaultResponse.get().containsKey("timestamp"));
        } finally {
            service.clearInboundRules();
        }
    }

    public void testDynamicPropertiesRetryStartedReplica() throws Exception {
        assertAcked(
            prepareCreate("dynamic-retry").setSettings(
                Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 1)
            ).setMapping(dynamicPropertiesMapping("long"))
        );
        allowNodes("dynamic-retry", 2);
        ensureGreen("dynamic-retry");
        client().prepareIndex("dynamic-retry").setSource("count_i", 42).get();
        refresh("dynamic-retry");

        ClusterState state = client().admin().cluster().prepareState().get().getState();
        String primaryNode = state.nodes()
            .get(state.routingTable().index("dynamic-retry").shard(0).primaryShard().currentNodeId())
            .getName();
        MockTransportService primaryService = (MockTransportService) internalCluster().getInstance(TransportService.class, primaryNode);
        AtomicBoolean primaryAttempted = new AtomicBoolean();
        primaryService.addRequestHandlingBehavior(FieldCapabilitiesAction.NAME + "[index][s]", (handler, request, channel, task) -> {
            primaryAttempted.set(true);
            channel.sendResponse(new NoShardAvailableActionException(null, "simulated primary failure"));
        });
        try {
            FieldCapabilitiesResponse response = client().prepareFieldCaps("dynamic-retry")
                .setFields("*_i")
                .setIncludeDynamicProperties(true)
                .get();
            assertTrue("the primary copy must be attempted before the replica", primaryAttempted.get());
            assertEquals(Set.of("count_i"), response.get().keySet());
            assertTrue(response.getField("count_i").containsKey("long"));
        } finally {
            primaryService.clearInboundRules();
        }
    }

    private XContentBuilder dynamicPropertiesMapping(String integerType) throws IOException {
        return XContentFactory.jsonBuilder()
            .startObject()
            .startObject("dynamic_properties")
            .startObject("*_i")
            .field("type", integerType)
            .endObject()
            .startObject("*_s")
            .field("type", "keyword")
            .endObject()
            .startObject("*list")
            .field("type", "keyword")
            .endObject()
            .endObject()
            .startObject("properties")
            .startObject("timestamp")
            .field("type", "date")
            .endObject()
            .endObject()
            .endObject();
    }

    private void assertIndices(FieldCapabilitiesResponse response, String... indices) {
        assertNotNull(response.getIndices());
        Arrays.sort(indices);
        Arrays.sort(response.getIndices());
        assertArrayEquals(indices, response.getIndices());
    }
}
