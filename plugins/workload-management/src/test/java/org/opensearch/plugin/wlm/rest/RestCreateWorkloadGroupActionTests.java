/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.wlm.rest;

import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.plugin.wlm.WlmClusterSettingValuesProvider;
import org.opensearch.plugin.wlm.WorkloadManagementTestUtils;
import org.opensearch.plugin.wlm.action.CreateWorkloadGroupAction;
import org.opensearch.plugin.wlm.action.CreateWorkloadGroupRequest;
import org.opensearch.rest.RestChannel;
import org.opensearch.rest.RestRequest;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.rest.FakeRestRequest;
import org.opensearch.transport.client.node.NodeClient;

import java.util.HashMap;
import java.util.Map;

import org.mockito.ArgumentCaptor;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

public class RestCreateWorkloadGroupActionTests extends OpenSearchTestCase {

    public void testPrepareRequestThrowsWhenWlmModeDisabled() {
        try {
            WlmClusterSettingValuesProvider nonPluginSettingValuesProvider = WorkloadManagementTestUtils
                .setUpNonPluginSettingValuesProvider("disabled");
            RestCreateWorkloadGroupAction restCreateWorkloadGroupAction = new RestCreateWorkloadGroupAction(nonPluginSettingValuesProvider);
            restCreateWorkloadGroupAction.prepareRequest(mock(RestRequest.class), mock(NodeClient.class));
            fail("Expected exception when WLM mode is DISABLED");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("create"));
        }
    }

    public void testPrepareRequestThrowsWhenWlmModeMonitorOnly() {
        try {
            WlmClusterSettingValuesProvider nonPluginSettingValuesProvider = WorkloadManagementTestUtils
                .setUpNonPluginSettingValuesProvider("monitor_only");
            RestCreateWorkloadGroupAction restCreateWorkloadGroupAction = new RestCreateWorkloadGroupAction(nonPluginSettingValuesProvider);
            restCreateWorkloadGroupAction.prepareRequest(mock(RestRequest.class), mock(NodeClient.class));
            fail("Expected exception when WLM mode is MONITOR_ONLY");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("create"));
        }
    }

    // handleRequest rejects a parameter the handler does not read, so this also proves cluster_manager_timeout is read.
    public void testClusterManagerTimeoutReachesTheRequest() throws Exception {
        NodeClient nodeClient = mock(NodeClient.class);
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withContent(
            new BytesArray("{\"name\":\"analytics\",\"resiliency_mode\":\"soft\",\"resource_limits\":{\"memory\":0.4}}"),
            MediaTypeRegistry.JSON
        ).withParams(new HashMap<>(Map.of("cluster_manager_timeout", "45s"))).build();
        new RestCreateWorkloadGroupAction(WorkloadManagementTestUtils.setUpNonPluginSettingValuesProvider("enabled")).handleRequest(
            request,
            mock(RestChannel.class),
            nodeClient
        );
        ArgumentCaptor<CreateWorkloadGroupRequest> captor = ArgumentCaptor.forClass(CreateWorkloadGroupRequest.class);
        verify(nodeClient).execute(eq(CreateWorkloadGroupAction.INSTANCE), captor.capture(), any());
        assertEquals(TimeValue.timeValueSeconds(45), captor.getValue().clusterManagerNodeTimeout());
    }
}
