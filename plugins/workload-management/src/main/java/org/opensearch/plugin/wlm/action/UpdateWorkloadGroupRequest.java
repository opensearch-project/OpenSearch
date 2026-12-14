/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.wlm.action;

import org.opensearch.Version;
import org.opensearch.action.ActionRequestValidationException;
import org.opensearch.action.support.clustermanager.ClusterManagerNodeRequest;
import org.opensearch.cluster.metadata.WorkloadGroup;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.wlm.MutableWorkloadGroupFragment;
import org.opensearch.wlm.WorkloadGroupThrottleSettings;

import java.io.IOException;

import static org.opensearch.plugin.wlm.action.CreateWorkloadGroupRequest.rejectQueueConfig;
import static org.opensearch.plugin.wlm.action.CreateWorkloadGroupRequest.rejectQueueForOlderNode;

/**
 * A request for update WorkloadGroup
 *
 * @opensearch.experimental
 */
public class UpdateWorkloadGroupRequest extends ClusterManagerNodeRequest<UpdateWorkloadGroupRequest> {
    private final String name;
    private final MutableWorkloadGroupFragment mutableWorkloadGroupFragment;

    /**
     * Constructor for UpdateWorkloadGroupRequest
     * @param name - WorkloadGroup name for UpdateWorkloadGroupRequest
     * @param mutableWorkloadGroupFragment - MutableWorkloadGroupFragment for UpdateWorkloadGroupRequest
     */
    UpdateWorkloadGroupRequest(String name, MutableWorkloadGroupFragment mutableWorkloadGroupFragment) {
        this.name = name;
        this.mutableWorkloadGroupFragment = mutableWorkloadGroupFragment;
    }

    /**
     * Constructor for UpdateWorkloadGroupRequest
     * @param in - A {@link StreamInput} object
     */
    UpdateWorkloadGroupRequest(StreamInput in) throws IOException {
        // The superclass fields (parent task id, cluster_manager_timeout) are on the wire only from 3.11, since older peers
        // never wrote them. super(in) cannot be called conditionally, so this reads exactly what it would.
        if (in.getVersion().onOrAfter(Version.V_3_11_0)) {
            setParentTask(TaskId.readFromStream(in));
            clusterManagerNodeTimeout = in.readTimeValue();
        }
        this.name = in.readString();
        this.mutableWorkloadGroupFragment = new MutableWorkloadGroupFragment(in);
    }

    /**
     * Generate a UpdateWorkloadGroupRequest from XContent
     * @param parser - A {@link XContentParser} object
     * @param name - name of the WorkloadGroup to be updated
     */
    public static UpdateWorkloadGroupRequest fromXContent(XContentParser parser, String name) throws IOException {
        WorkloadGroup.Builder builder = WorkloadGroup.Builder.fromXContent(parser);
        rejectQueueConfig(builder.getMutableWorkloadGroupFragment().getQueue() != null);
        return new UpdateWorkloadGroupRequest(name, builder.getMutableWorkloadGroupFragment());
    }

    @Override
    public ActionRequestValidationException validate() {
        WorkloadGroup.validateName(name);
        // Also runs on the cluster manager for a request another node forwarded, which may be on a version that accepts a
        // queue. An absent queue stays null on the wire, while {} and null arrive as an empty bag, so any of them is seen.
        rejectQueueConfig(mutableWorkloadGroupFragment.getQueue() != null);
        return null;
    }

    /**
     * name getter
     */
    public String getName() {
        return name;
    }

    /**
     * mutableWorkloadGroupFragment getter
     */
    public MutableWorkloadGroupFragment getmMutableWorkloadGroupFragment() {
        return mutableWorkloadGroupFragment;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        // The fragment leaves each bag off the wire for a node older than its gate, so sending it would silently drop it.
        Settings throttling = mutableWorkloadGroupFragment.getThrottling();
        if (out.getVersion().before(WorkloadGroupThrottleSettings.MIN_SUPPORTED_VERSION)
            && throttling != null
            && throttling.isEmpty() == false) {
            throw new IllegalArgumentException(
                "cannot send workload group throttling to a node before version " + WorkloadGroupThrottleSettings.MIN_SUPPORTED_VERSION
            );
        }
        rejectQueueForOlderNode(out, mutableWorkloadGroupFragment.getQueue());
        // Mirrors the StreamInput constructor, so an older peer reads no superclass fields.
        if (out.getVersion().onOrAfter(Version.V_3_11_0)) {
            super.writeTo(out);
        }
        out.writeString(name);
        mutableWorkloadGroupFragment.writeTo(out);
    }
}
