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

package org.opensearch.action.admin.cluster.settings;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.opensearch.OpenSearchException;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.clustermanager.TransportClusterManagerNodeAction;
import org.opensearch.cluster.AckedClusterStateUpdateTask;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.block.ClusterBlockException;
import org.opensearch.cluster.block.ClusterBlockLevel;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.allocation.AllocationService;
import org.opensearch.cluster.service.ClusterManagerTaskThrottler;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.Nullable;
import org.opensearch.common.Priority;
import org.opensearch.common.inject.Inject;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.settings.SettingsException;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.node.remotestore.RemoteStoreNodeService;
import org.opensearch.script.ScriptService;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;

import java.io.IOException;

import static org.opensearch.cluster.routing.allocation.decider.ShardsLimitAllocationDecider.CLUSTER_TOTAL_PRIMARY_SHARDS_PER_NODE_SETTING;
import static org.opensearch.cluster.service.ClusterManagerTask.CLUSTER_UPDATE_SETTINGS;
import static org.opensearch.index.remote.RemoteStoreUtils.checkAndFinalizeRemoteStoreMigration;
import static org.opensearch.script.ScriptService.SCRIPT_MAX_SIZE_IN_BYTES;

/**
 * Transport action for updating cluster settings
 *
 * @opensearch.internal
 */
public class TransportClusterUpdateSettingsAction extends TransportClusterManagerNodeAction<
    ClusterUpdateSettingsRequest,
    ClusterUpdateSettingsResponse> {

    private static final Logger logger = LogManager.getLogger(TransportClusterUpdateSettingsAction.class);

    private final AllocationService allocationService;

    private final ClusterSettings clusterSettings;

    private final Settings settings;

    private final ClusterManagerTaskThrottler.ThrottlingKey clusterUpdateSettingTaskKey;

    @Inject
    public TransportClusterUpdateSettingsAction(
        TransportService transportService,
        ClusterService clusterService,
        ThreadPool threadPool,
        AllocationService allocationService,
        ActionFilters actionFilters,
        IndexNameExpressionResolver indexNameExpressionResolver,
        ClusterSettings clusterSettings,
        Settings settings
    ) {
        super(
            ClusterUpdateSettingsAction.NAME,
            false,
            transportService,
            clusterService,
            threadPool,
            actionFilters,
            ClusterUpdateSettingsRequest::new,
            indexNameExpressionResolver
        );
        this.allocationService = allocationService;
        this.clusterSettings = clusterSettings;
        this.settings = settings;

        // Task is onboarded for throttling, it will get retried from associated TransportClusterManagerNodeAction.
        clusterUpdateSettingTaskKey = clusterService.registerClusterManagerTask(CLUSTER_UPDATE_SETTINGS, true);

    }

    @Override
    protected String executor() {
        return ThreadPool.Names.SAME;
    }

    @Override
    protected ClusterBlockException checkBlock(ClusterUpdateSettingsRequest request, ClusterState state) {
        // allow for dedicated changes to the metadata blocks, so we don't block those to allow to "re-enable" it
        if (request.transientSettings().size() + request.persistentSettings().size() == 1) {
            // only one setting
            if (Metadata.SETTING_READ_ONLY_SETTING.exists(request.persistentSettings())
                || Metadata.SETTING_READ_ONLY_SETTING.exists(request.transientSettings())
                || Metadata.SETTING_READ_ONLY_ALLOW_DELETE_SETTING.exists(request.transientSettings())
                || Metadata.SETTING_READ_ONLY_ALLOW_DELETE_SETTING.exists(request.persistentSettings())) {
                // one of the settings above as the only setting in the request means - resetting the block!
                return null;
            }
        }
        return state.blocks().globalBlockedException(ClusterBlockLevel.METADATA_WRITE);
    }

    @Override
    protected ClusterUpdateSettingsResponse read(StreamInput in) throws IOException {
        return new ClusterUpdateSettingsResponse(in);
    }

    @Override
    protected void clusterManagerOperation(
        final ClusterUpdateSettingsRequest request,
        final ClusterState state,
        final ActionListener<ClusterUpdateSettingsResponse> listener
    ) {
        final SettingsUpdater updater = new SettingsUpdater(clusterSettings);
        clusterService.submitStateUpdateTask(
            "cluster_update_settings",
            new AckedClusterStateUpdateTask<ClusterUpdateSettingsResponse>(Priority.IMMEDIATE, request, listener) {

                private volatile boolean changed = false;

                @Override
                public ClusterManagerTaskThrottler.ThrottlingKey getClusterManagerThrottlingKey() {
                    return clusterUpdateSettingTaskKey;
                }

                @Override
                protected ClusterUpdateSettingsResponse newResponse(boolean acknowledged) {
                    return new ClusterUpdateSettingsResponse(acknowledged, updater.getTransientUpdates(), updater.getPersistentUpdate());
                }

                @Override
                public void onAllNodesAcked(@Nullable Exception e) {
                    if (changed) {
                        reroute(true);
                    } else {
                        super.onAllNodesAcked(e);
                    }
                }

                @Override
                public void onAckTimeout() {
                    if (changed) {
                        reroute(false);
                    } else {
                        super.onAckTimeout();
                    }
                }

                private void reroute(final boolean updateSettingsAcked) {
                    // We're about to send a second update task, so we need to check if we're still the elected cluster-manager
                    // For example the minimum_master_node could have been breached and we're no longer elected cluster-manager,
                    // so we should *not* execute the reroute.
                    if (!clusterService.state().nodes().isLocalNodeElectedClusterManager()) {
                        logger.debug("Skipping reroute after cluster update settings, because node is no longer cluster-manager");
                        listener.onResponse(
                            new ClusterUpdateSettingsResponse(
                                updateSettingsAcked,
                                updater.getTransientUpdates(),
                                updater.getPersistentUpdate()
                            )
                        );
                        return;
                    }

                    // The reason the reroute needs to be send as separate update task, is that all the *cluster* settings are encapsulate
                    // in the components (e.g. FilterAllocationDecider), so the changes made by the first call aren't visible
                    // to the components until the ClusterStateListener instances have been invoked, but are visible after
                    // the first update task has been completed.
                    clusterService.submitStateUpdateTask(
                        "reroute_after_cluster_update_settings",
                        new AckedClusterStateUpdateTask<ClusterUpdateSettingsResponse>(Priority.URGENT, request, listener) {

                            @Override
                            public boolean mustAck(DiscoveryNode discoveryNode) {
                                // we wait for the reroute ack only if the update settings was acknowledged
                                return updateSettingsAcked;
                            }

                            @Override
                            // we return when the cluster reroute is acked or it times out but the acknowledged flag depends on whether the
                            // update settings was acknowledged
                            protected ClusterUpdateSettingsResponse newResponse(boolean acknowledged) {
                                return new ClusterUpdateSettingsResponse(
                                    updateSettingsAcked && acknowledged,
                                    updater.getTransientUpdates(),
                                    updater.getPersistentUpdate()
                                );
                            }

                            @Override
                            public void onNoLongerClusterManager(String source) {
                                logger.debug(
                                    "failed to preform reroute after cluster settings were updated - current node is no longer a cluster-manager"
                                );
                                listener.onResponse(
                                    new ClusterUpdateSettingsResponse(
                                        updateSettingsAcked,
                                        updater.getTransientUpdates(),
                                        updater.getPersistentUpdate()
                                    )
                                );
                            }

                            @Override
                            public void onFailure(String source, Exception e) {
                                // if the reroute fails we only log
                                logger.debug(() -> new ParameterizedMessage("failed to perform [{}]", source), e);
                                listener.onFailure(new OpenSearchException("reroute after update settings failed", e));
                            }

                            @Override
                            public ClusterState execute(final ClusterState currentState) {
                                // now, reroute in case things that require it changed (e.g. number of replicas)
                                return allocationService.reroute(currentState, "reroute after cluster update settings");
                            }
                        }
                    );
                }

                @Override
                public void onFailure(String source, Exception e) {
                    logger.debug(() -> new ParameterizedMessage("failed to perform [{}]", source), e);
                    super.onFailure(source, e);
                }

                @Override
                public ClusterState execute(final ClusterState currentState) {
                    validateClusterTotalPrimaryShardsPerNodeSetting(currentState, request);
                    boolean isCompatibilityModeChanging = validateCompatibilityModeSettingRequest(request, state);
                    ClusterState clusterState = updater.updateSettings(
                        currentState,
                        clusterSettings.upgradeSettings(request.transientSettings()),
                        clusterSettings.upgradeSettings(request.persistentSettings()),
                        logger
                    );
                    // Validate against the post-update state so the effective value is checked against the existing
                    // stored scripts before this state is published. This stateful invariant cannot be enforced by a
                    // Setting.Validator; rejecting here avoids throwing at apply time.
                    validateScriptMaxSizeInBytes(request, clusterState);
                    clusterState = checkAndFinalizeRemoteStoreMigration(isCompatibilityModeChanging, request, clusterState, logger);
                    changed = clusterState != currentState;
                    return clusterState;
                }
            }
        );
    }

    /**
     * Runs various checks associated with changing cluster compatibility mode
     *
     * @param request cluster settings update request, for settings to be updated and new values
     * @param clusterState current state of cluster, for information on nodes
     * @return true if the incoming cluster settings update request is switching compatibility modes
     */
    public boolean validateCompatibilityModeSettingRequest(ClusterUpdateSettingsRequest request, ClusterState clusterState) {
        Settings settings = Settings.builder().put(request.persistentSettings()).put(request.transientSettings()).build();
        if (RemoteStoreNodeService.REMOTE_STORE_COMPATIBILITY_MODE_SETTING.exists(settings)) {
            validateAllNodesOfSameVersion(clusterState.nodes());
            final RemoteStoreNodeService.CompatibilityMode requestedMode = RemoteStoreNodeService.REMOTE_STORE_COMPATIBILITY_MODE_SETTING
                .get(settings);
            if (requestedMode == RemoteStoreNodeService.CompatibilityMode.STRICT) {
                validateAllNodesOfSameType(clusterState.nodes());
            } else if (requestedMode == RemoteStoreNodeService.CompatibilityMode.MIXED) {
                validateNoIndexIsFenced(clusterState.metadata());
            }
            return true;
        }
        return false;
    }

    /**
     * Verifies that while trying to change the compatibility mode, all nodes must have the same version.
     * If not, it throws SettingsException error
     * @param discoveryNodes current discovery nodes in the cluster
     */
    private void validateAllNodesOfSameVersion(DiscoveryNodes discoveryNodes) {
        if (discoveryNodes.getMaxNodeVersion().equals(discoveryNodes.getMinNodeVersion()) == false) {
            throw new SettingsException("can not change the compatibility mode when all the nodes in cluster are not of the same version");
        }
    }

    /**
     * Verifies that while trying to switch to MIXED compatibility mode, no index has remote store fencing enabled.
     * In mixed mode the shards of a remote store backed index can be allocated to document replication nodes, and a
     * copy there never touches the fence, so a fenced index would get a writer its fence cannot stop. The index
     * setting is final, so it cannot be turned off first. If such an index exists, it throws SettingsException error
     * @param metadata current cluster metadata
     */
    private void validateNoIndexIsFenced(Metadata metadata) {
        for (IndexMetadata indexMetadata : metadata) {
            if (IndexMetadata.INDEX_REMOTE_STORE_FENCING_ENABLED_SETTING.get(indexMetadata.getSettings())) {
                throw new SettingsException(
                    "can not switch to MIXED compatibility mode while index ["
                        + indexMetadata.getIndex().getName()
                        + "] has ["
                        + IndexMetadata.SETTING_REMOTE_STORE_FENCING_ENABLED
                        + "] enabled"
                );
            }
        }
    }

    /**
     * Verifies that while trying to switch to STRICT compatibility mode, all nodes must be of the
     * same type (all remote or all non-remote). If not, it throws SettingsException error
     * @param discoveryNodes current discovery nodes in the cluster
     */
    private void validateAllNodesOfSameType(DiscoveryNodes discoveryNodes) {
        boolean allNodesDocrepEnabled = discoveryNodes.getNodes()
            .values()
            .stream()
            .allMatch(discoveryNode -> discoveryNode.isRemoteStoreNode() == false);
        boolean allNodesRemoteStoreEnabled = discoveryNodes.getNodes()
            .values()
            .stream()
            .allMatch(discoveryNode -> discoveryNode.isRemoteStoreNode());
        if (allNodesDocrepEnabled == false && allNodesRemoteStoreEnabled == false) {
            throw new SettingsException(
                "can not switch to STRICT compatibility mode when the cluster contains both remote and non-remote nodes"
            );
        }
    }

    private void validateClusterTotalPrimaryShardsPerNodeSetting(ClusterState currentState, ClusterUpdateSettingsRequest request) {
        if (request.transientSettings().hasValue(CLUSTER_TOTAL_PRIMARY_SHARDS_PER_NODE_SETTING.getKey())
            || request.persistentSettings().hasValue(CLUSTER_TOTAL_PRIMARY_SHARDS_PER_NODE_SETTING.getKey())) {

            Settings settings = Settings.builder().put(request.transientSettings()).put(request.persistentSettings()).build();

            int newValue = CLUSTER_TOTAL_PRIMARY_SHARDS_PER_NODE_SETTING.get(settings);

            // If default value (-1), no validation needed
            if (newValue == -1) {
                return;
            }

            // Check current state. Balancing primaries is a placement concern, so it only requires the segments to be
            // remote backed. Keying off isRemoteStoreNode() would additionally demand a cluster state repository, which
            // segments_only nodes never configure.
            boolean allNodesRemoteSegmentStoreEnabled = currentState.nodes()
                .getNodes()
                .values()
                .stream()
                .allMatch(discoveryNode -> discoveryNode.isRemoteSegmentStoreNode());

            if (!allNodesRemoteSegmentStoreEnabled) {
                throw new IllegalArgumentException(
                    "Setting ["
                        + CLUSTER_TOTAL_PRIMARY_SHARDS_PER_NODE_SETTING.getKey()
                        + "] can only be used with remote store enabled clusters"
                );
            }
        }
    }

    /**
     * Rejects a {@code script.max_size_in_bytes} update that would lower the limit below an already stored script.
     * <p>
     * This invariant depends on cluster state (the stored scripts), so it cannot be expressed by a
     * {@link org.opensearch.common.settings.Setting.Validator}. Validating the effective value in the post-update state
     * here rejects the update before it is published, instead of throwing while the state is applied (which was reachable
     * only at apply time and would destabilize the cluster-manager). Reading the effective value from the merged settings
     * also covers a reset-to-default that would lower the limit, not just an explicit smaller value.
     */
    private void validateScriptMaxSizeInBytes(ClusterUpdateSettingsRequest request, ClusterState updatedState) {
        // Only validate when the request actually touches the setting. keySet() (not hasValue()) is used so that an
        // explicit reset-to-default — stored as a null-valued key, for which hasValue() is false — is still validated,
        // since a reset can lower the effective limit below an already stored script.
        String key = SCRIPT_MAX_SIZE_IN_BYTES.getKey();
        if (request.transientSettings().keySet().contains(key) == false && request.persistentSettings().keySet().contains(key) == false) {
            return;
        }
        // Resolve the effective value the same way it is resolved at apply time: node settings (e.g. opensearch.yml)
        // overlaid with the post-update cluster settings. Reading metadata().settings() alone (cluster settings only)
        // would fall back to the default when the value is configured only in opensearch.yml.
        Settings effectiveSettings = Settings.builder().put(settings).put(updatedState.metadata().settings()).build();
        int effectiveMaxSize = SCRIPT_MAX_SIZE_IN_BYTES.get(effectiveSettings);
        ScriptService.validateMaxSizeInBytes(effectiveMaxSize, updatedState);
    }
}
