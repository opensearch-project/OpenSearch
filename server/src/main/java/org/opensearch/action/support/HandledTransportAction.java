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

package org.opensearch.action.support;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionType;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.common.io.stream.Writeable;
import org.opensearch.ratelimitting.admissioncontrol.enums.AdmissionControlActionType;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportChannel;
import org.opensearch.transport.TransportRequestHandler;
import org.opensearch.transport.TransportService;

import java.util.Set;

/**
 * A TransportAction that self registers a handler into the transport service.
 * Subclasses that use an {@link ActionType} constructor register its legacy names for the top-level handler.
 * Derived node, shard, and proxy handler names are outside this registration. String constructors register only the supplied name.
 *
 * @opensearch.internal
 */
public abstract class HandledTransportAction<Request extends ActionRequest, Response extends ActionResponse> extends TransportAction<
    Request,
    Response> {

    /**
     * Registers the action and its legacy names using {@link ThreadPool.Names#SAME}, with circuit-breaker checks
     * enabled and no admission-control action type. All names execute through the canonical handler.
     *
     * @param action the canonical action and its registered legacy names
     * @param transportService the service in which to register the handler
     * @param actionFilters filters applied before executing the action
     * @param requestReader reader for incoming transport requests
     */
    protected HandledTransportAction(
        ActionType<Response> action,
        TransportService transportService,
        ActionFilters actionFilters,
        Writeable.Reader<Request> requestReader
    ) {
        this(action, true, null, transportService, actionFilters, requestReader, ThreadPool.Names.SAME);
    }

    /**
     * Registers one canonical handler and makes each legacy name resolve to that same handler.
     * Transport interception, receiving tasks and action filters use the canonical name, regardless of the name
     * used to look up the handler. Legacy names remain available in {@link ActionRequestMetadata} for permission matching.
     *
     * @param action the canonical action and its registered legacy names
     * @param canTripCircuitBreaker whether incoming requests are subject to the transport circuit-breaker check
     * @param admissionControlActionType admission-control category, or {@code null} when none is specified
     * @param transportService the service in which to register the handler
     * @param actionFilters filters applied before executing the action
     * @param requestReader reader for incoming transport requests
     * @param executor executor used for incoming requests
     */
    protected HandledTransportAction(
        ActionType<Response> action,
        boolean canTripCircuitBreaker,
        AdmissionControlActionType admissionControlActionType,
        TransportService transportService,
        ActionFilters actionFilters,
        Writeable.Reader<Request> requestReader,
        String executor
    ) {
        super(action, actionFilters, transportService.getTaskManager());
        registerRequestHandlers(
            transportService,
            action.name(),
            action.legacyActionNames(),
            executor,
            canTripCircuitBreaker,
            admissionControlActionType,
            requestReader
        );
    }

    protected HandledTransportAction(
        String actionName,
        TransportService transportService,
        ActionFilters actionFilters,
        Writeable.Reader<Request> requestReader
    ) {
        this(actionName, true, transportService, actionFilters, requestReader);
    }

    protected HandledTransportAction(
        String actionName,
        TransportService transportService,
        ActionFilters actionFilters,
        Writeable.Reader<Request> requestReader,
        String executor
    ) {
        this(actionName, true, null, transportService, actionFilters, requestReader, executor);
    }

    protected HandledTransportAction(
        String actionName,
        boolean canTripCircuitBreaker,
        TransportService transportService,
        ActionFilters actionFilters,
        Writeable.Reader<Request> requestReader
    ) {
        this(actionName, canTripCircuitBreaker, null, transportService, actionFilters, requestReader, ThreadPool.Names.SAME);
    }

    protected HandledTransportAction(
        String actionName,
        boolean canTripCircuitBreaker,
        AdmissionControlActionType admissionControlActionType,
        TransportService transportService,
        ActionFilters actionFilters,
        Writeable.Reader<Request> requestReader
    ) {
        this(
            actionName,
            canTripCircuitBreaker,
            admissionControlActionType,
            transportService,
            actionFilters,
            requestReader,
            ThreadPool.Names.SAME
        );
    }

    protected HandledTransportAction(
        String actionName,
        boolean canTripCircuitBreaker,
        AdmissionControlActionType admissionControlActionType,
        TransportService transportService,
        ActionFilters actionFilters,
        Writeable.Reader<Request> requestReader,
        String executor
    ) {
        super(actionName, actionFilters, transportService.getTaskManager());

        registerRequestHandlers(
            transportService,
            actionName,
            Set.of(),
            executor,
            canTripCircuitBreaker,
            admissionControlActionType,
            requestReader
        );
    }

    private void registerRequestHandlers(
        TransportService transportService,
        String actionName,
        Set<String> legacyActionNames,
        String executor,
        boolean canTripCircuitBreaker,
        AdmissionControlActionType admissionControlActionType,
        Writeable.Reader<Request> requestReader
    ) {
        transportService.registerRequestHandler(
            actionName,
            executor,
            false,
            canTripCircuitBreaker,
            admissionControlActionType,
            requestReader,
            new TransportHandler()
        );
        for (String legacyActionName : legacyActionNames) {
            transportService.registerRequestHandlerAlias(legacyActionName, actionName);
        }
    }

    /**
     * Inner transport handler
     *
     * @opensearch.internal
     */
    class TransportHandler implements TransportRequestHandler<Request> {
        @Override
        public final void messageReceived(final Request request, final TransportChannel channel, Task task) {
            // We already got the task created on the network layer - no need to create it again on the transport layer
            execute(task, request, new ChannelActionListener<>(channel, actionName, request));
        }
    }

}
