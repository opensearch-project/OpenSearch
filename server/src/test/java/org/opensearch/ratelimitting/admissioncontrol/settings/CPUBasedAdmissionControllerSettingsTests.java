/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.ratelimitting.admissioncontrol.settings;

import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.ratelimitting.admissioncontrol.enums.AdmissionControlMode;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.util.Arrays;
import java.util.Set;

public class CPUBasedAdmissionControllerSettingsTests extends OpenSearchTestCase {
    private ClusterService clusterService;
    private ThreadPool threadPool;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        threadPool = new TestThreadPool("admission_controller_settings_test");
        clusterService = ClusterServiceUtils.createClusterService(
            Settings.EMPTY,
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
            threadPool
        );
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        threadPool.shutdownNow();
    }

    public void testSettingsExists() {
        Set<Setting<?>> settings = ClusterSettings.BUILT_IN_CLUSTER_SETTINGS;
        assertTrue(
            "All the cpu based admission controller settings should be supported built in settings",
            settings.containsAll(
                Arrays.asList(
                    CpuBasedAdmissionControllerSettings.CPU_BASED_ADMISSION_CONTROLLER_TRANSPORT_LAYER_MODE,
                    CpuBasedAdmissionControllerSettings.SEARCH_CPU_USAGE_LIMIT,
                    CpuBasedAdmissionControllerSettings.INDEXING_CPU_USAGE_LIMIT,
                    CpuBasedAdmissionControllerSettings.CLUSTER_ADMIN_CPU_USAGE_LIMIT,
                    CpuBasedAdmissionControllerSettings.FORCE_MERGE_CPU_USAGE_LIMIT
                )
            )
        );
    }

    public void testForceMergeCpuLimitDefaultConfiguredAndDynamicUpdate() {
        CpuBasedAdmissionControllerSettings defaults = new CpuBasedAdmissionControllerSettings(
            clusterService.getClusterSettings(),
            Settings.EMPTY
        );
        assertEquals(CpuBasedAdmissionControllerSettings.Defaults.CPU_USAGE_LIMIT, defaults.getForceMergeCPULimit());

        Settings configured = Settings.builder().put(CpuBasedAdmissionControllerSettings.FORCE_MERGE_CPU_USAGE_LIMIT.getKey(), 70).build();
        CpuBasedAdmissionControllerSettings cpuSettings = new CpuBasedAdmissionControllerSettings(
            clusterService.getClusterSettings(),
            configured
        );
        assertEquals(70, cpuSettings.getForceMergeCPULimit());

        clusterService.getClusterSettings()
            .applySettings(Settings.builder().put(CpuBasedAdmissionControllerSettings.FORCE_MERGE_CPU_USAGE_LIMIT.getKey(), 40).build());
        assertEquals(40, cpuSettings.getForceMergeCPULimit());
        // updating the force merge limit must not touch the limits of other workloads
        assertEquals(CpuBasedAdmissionControllerSettings.Defaults.CPU_USAGE_LIMIT, cpuSettings.getIndexingCPULimit().longValue());
        assertEquals(CpuBasedAdmissionControllerSettings.Defaults.CPU_USAGE_LIMIT, cpuSettings.getSearchCPULimit().longValue());
    }

    public void testForceMergeCpuLimitValidation() {
        String key = CpuBasedAdmissionControllerSettings.FORCE_MERGE_CPU_USAGE_LIMIT.getKey();
        expectThrows(
            IllegalArgumentException.class,
            () -> CpuBasedAdmissionControllerSettings.FORCE_MERGE_CPU_USAGE_LIMIT.get(Settings.builder().put(key, 101).build())
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> CpuBasedAdmissionControllerSettings.FORCE_MERGE_CPU_USAGE_LIMIT.get(Settings.builder().put(key, -1).build())
        );
    }

    public void testDefaultSettings() {
        CpuBasedAdmissionControllerSettings cpuBasedAdmissionControllerSettings = new CpuBasedAdmissionControllerSettings(
            clusterService.getClusterSettings(),
            Settings.EMPTY
        );
        long percent = 95;
        // CPU-based transport admission control is enforced by default.
        assertEquals(cpuBasedAdmissionControllerSettings.getTransportLayerAdmissionControllerMode(), AdmissionControlMode.ENFORCED);
        assertEquals(cpuBasedAdmissionControllerSettings.getIndexingCPULimit().longValue(), percent);
        assertEquals(cpuBasedAdmissionControllerSettings.getSearchCPULimit().longValue(), percent);
    }

    public void testGetConfiguredSettings() {
        long percent = 95;
        long indexingPercent = 85;
        Settings settings = Settings.builder()
            .put(
                CpuBasedAdmissionControllerSettings.CPU_BASED_ADMISSION_CONTROLLER_TRANSPORT_LAYER_MODE.getKey(),
                AdmissionControlMode.ENFORCED.getMode()
            )
            .put(CpuBasedAdmissionControllerSettings.INDEXING_CPU_USAGE_LIMIT.getKey(), indexingPercent)
            .build();

        CpuBasedAdmissionControllerSettings cpuBasedAdmissionControllerSettings = new CpuBasedAdmissionControllerSettings(
            clusterService.getClusterSettings(),
            settings
        );
        assertEquals(cpuBasedAdmissionControllerSettings.getTransportLayerAdmissionControllerMode(), AdmissionControlMode.ENFORCED);
        assertEquals(cpuBasedAdmissionControllerSettings.getSearchCPULimit().longValue(), percent);
        assertEquals(cpuBasedAdmissionControllerSettings.getIndexingCPULimit().longValue(), indexingPercent);
    }

    public void testUpdateAfterGetDefaultSettings() {
        long percent = 95;
        long searchPercent = 80;
        CpuBasedAdmissionControllerSettings cpuBasedAdmissionControllerSettings = new CpuBasedAdmissionControllerSettings(
            clusterService.getClusterSettings(),
            Settings.EMPTY
        );
        Settings settings = Settings.builder()
            .put(
                CpuBasedAdmissionControllerSettings.CPU_BASED_ADMISSION_CONTROLLER_TRANSPORT_LAYER_MODE.getKey(),
                AdmissionControlMode.ENFORCED.getMode()
            )
            .put(CpuBasedAdmissionControllerSettings.SEARCH_CPU_USAGE_LIMIT.getKey(), searchPercent)
            .build();
        clusterService.getClusterSettings().applySettings(settings);
        assertEquals(cpuBasedAdmissionControllerSettings.getTransportLayerAdmissionControllerMode(), AdmissionControlMode.ENFORCED);
        assertEquals(cpuBasedAdmissionControllerSettings.getSearchCPULimit().longValue(), searchPercent);
        assertEquals(cpuBasedAdmissionControllerSettings.getIndexingCPULimit().longValue(), percent);
    }

    public void testUpdateAfterGetConfiguredSettings() {
        long percent = 95;
        long indexingPercent = 85;
        long searchPercent = 80;
        Settings settings = Settings.builder()
            .put(
                CpuBasedAdmissionControllerSettings.CPU_BASED_ADMISSION_CONTROLLER_TRANSPORT_LAYER_MODE.getKey(),
                AdmissionControlMode.ENFORCED.getMode()
            )
            .put(CpuBasedAdmissionControllerSettings.SEARCH_CPU_USAGE_LIMIT.getKey(), searchPercent)
            .build();

        CpuBasedAdmissionControllerSettings cpuBasedAdmissionControllerSettings = new CpuBasedAdmissionControllerSettings(
            clusterService.getClusterSettings(),
            settings
        );
        assertEquals(cpuBasedAdmissionControllerSettings.getTransportLayerAdmissionControllerMode(), AdmissionControlMode.ENFORCED);
        assertEquals(cpuBasedAdmissionControllerSettings.getSearchCPULimit().longValue(), searchPercent);
        assertEquals(cpuBasedAdmissionControllerSettings.getIndexingCPULimit().longValue(), percent);

        Settings updatedSettings = Settings.builder()
            .put(
                CpuBasedAdmissionControllerSettings.CPU_BASED_ADMISSION_CONTROLLER_TRANSPORT_LAYER_MODE.getKey(),
                AdmissionControlMode.MONITOR.getMode()
            )
            .put(CpuBasedAdmissionControllerSettings.INDEXING_CPU_USAGE_LIMIT.getKey(), indexingPercent)
            .build();
        clusterService.getClusterSettings().applySettings(updatedSettings);
        assertEquals(cpuBasedAdmissionControllerSettings.getTransportLayerAdmissionControllerMode(), AdmissionControlMode.MONITOR);
        assertEquals(cpuBasedAdmissionControllerSettings.getSearchCPULimit().longValue(), searchPercent);
        assertEquals(cpuBasedAdmissionControllerSettings.getIndexingCPULimit().longValue(), indexingPercent);

        searchPercent = 70;

        updatedSettings = Settings.builder()
            .put(updatedSettings)
            .put(CpuBasedAdmissionControllerSettings.SEARCH_CPU_USAGE_LIMIT.getKey(), searchPercent)
            .build();
        clusterService.getClusterSettings().applySettings(updatedSettings);

        assertEquals(cpuBasedAdmissionControllerSettings.getSearchCPULimit().longValue(), searchPercent);
        assertEquals(cpuBasedAdmissionControllerSettings.getIndexingCPULimit().longValue(), indexingPercent);
    }

    public void testConfiguredSettingsForAdmin() {
        Settings settings = Settings.builder()
            .put(
                CpuBasedAdmissionControllerSettings.CPU_BASED_ADMISSION_CONTROLLER_TRANSPORT_LAYER_MODE.getKey(),
                AdmissionControlMode.ENFORCED.getMode()
            )
            .put(CpuBasedAdmissionControllerSettings.CLUSTER_ADMIN_CPU_USAGE_LIMIT.getKey(), 50)
            .build();

        CpuBasedAdmissionControllerSettings cpuBasedAdmissionControllerSettings = new CpuBasedAdmissionControllerSettings(
            clusterService.getClusterSettings(),
            settings
        );
        assertEquals(cpuBasedAdmissionControllerSettings.getTransportLayerAdmissionControllerMode(), AdmissionControlMode.ENFORCED);
        assertEquals(cpuBasedAdmissionControllerSettings.getClusterAdminCPULimit().longValue(), 50);

        Settings updatedSettings = Settings.builder()
            .put(
                CpuBasedAdmissionControllerSettings.CPU_BASED_ADMISSION_CONTROLLER_TRANSPORT_LAYER_MODE.getKey(),
                AdmissionControlMode.MONITOR.getMode()
            )
            .put(CpuBasedAdmissionControllerSettings.CLUSTER_ADMIN_CPU_USAGE_LIMIT.getKey(), 90)
            .build();
        clusterService.getClusterSettings().applySettings(updatedSettings);
        assertEquals(cpuBasedAdmissionControllerSettings.getTransportLayerAdmissionControllerMode(), AdmissionControlMode.MONITOR);
        assertEquals(cpuBasedAdmissionControllerSettings.getClusterAdminCPULimit().longValue(), 90);

    }
}
