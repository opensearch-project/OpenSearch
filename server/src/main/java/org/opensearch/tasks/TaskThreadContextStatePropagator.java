/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.tasks;

import org.opensearch.common.util.concurrent.ThreadContextStatePropagator;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.opensearch.tasks.TaskResourceTrackingService.TASK_ID;

/**
 * Propagates local task tracking and rewrite parent IDs across thread contexts
 */
public class TaskThreadContextStatePropagator implements ThreadContextStatePropagator {

    public static final String REWRITE_PARENT_TASK = "search_rewrite_parent_task";

    @Override
    @SuppressWarnings("removal")
    public Map<String, Object> transients(Map<String, Object> source) {
        final Map<String, Object> transients = new HashMap<>();

        if (source.containsKey(TASK_ID)) {
            transients.put(TASK_ID, source.get(TASK_ID));
        }

        if (source.containsKey(REWRITE_PARENT_TASK)) {
            transients.put(REWRITE_PARENT_TASK, source.get(REWRITE_PARENT_TASK));
        }
        return transients;
    }

    @Override
    public Map<String, Object> transients(Map<String, Object> source, boolean isSystemContext) {
        return transients(source);
    }

    @Override
    @SuppressWarnings("removal")
    public Map<String, String> headers(Map<String, Object> source) {
        return Collections.emptyMap();
    }

    @Override
    public Map<String, String> headers(Map<String, Object> source, boolean isSystemContext) {
        return headers(source);
    }
}
