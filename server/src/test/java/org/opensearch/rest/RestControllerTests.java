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

package org.opensearch.rest;

import org.opensearch.common.SetOnce;
import org.opensearch.common.lifecycle.AbstractLifecycleComponent;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.common.util.io.IOUtils;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.common.xcontent.yaml.YamlXContent;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.common.transport.BoundTransportAddress;
import org.opensearch.core.common.transport.TransportAddress;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.MediaType;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.http.HttpChunk;
import org.opensearch.http.HttpInfo;
import org.opensearch.http.HttpRequest;
import org.opensearch.http.HttpResponse;
import org.opensearch.http.HttpServerTransport;
import org.opensearch.http.HttpStats;
import org.opensearch.indices.breaker.HierarchyCircuitBreakerService;
import org.opensearch.rest.action.admin.indices.RestCreateIndexAction;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.client.NoOpNodeClient;
import org.opensearch.test.rest.FakeRestRequest;
import org.opensearch.transport.client.node.NodeClient;
import org.opensearch.usage.UsageService;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import org.reactivestreams.Subscriber;
import reactor.core.publisher.Mono;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

public class RestControllerTests extends OpenSearchTestCase {

    private static final ByteSizeValue BREAKER_LIMIT = new ByteSizeValue(20);
    private CircuitBreaker inFlightRequestsBreaker;
    private RestController restController;
    private HierarchyCircuitBreakerService circuitBreakerService;
    private UsageService usageService;
    private NodeClient client;

    @Before
    public void setup() {
        circuitBreakerService = new HierarchyCircuitBreakerService(
            Settings.builder()
                .put(HierarchyCircuitBreakerService.IN_FLIGHT_REQUESTS_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), BREAKER_LIMIT)
                // We want to have reproducible results in this test, hence we disable real memory usage accounting
                .put(HierarchyCircuitBreakerService.USE_REAL_MEMORY_USAGE_SETTING.getKey(), false)
                .build(),
            Collections.emptyList(),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        usageService = new UsageService();
        // we can do this here only because we know that we don't adjust breaker settings dynamically in the test
        inFlightRequestsBreaker = circuitBreakerService.getBreaker(CircuitBreaker.IN_FLIGHT_REQUESTS);

        HttpServerTransport httpServerTransport = new TestHttpServerTransport();
        client = new NoOpNodeClient(this.getTestName());
        restController = new RestController(Collections.emptySet(), null, client, circuitBreakerService, usageService);
        restController.registerHandler(
            RestRequest.Method.GET,
            "/",
            (request, channel, client) -> channel.sendResponse(
                new BytesRestResponse(RestStatus.OK, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY)
            )
        );
        restController.registerHandler(RestRequest.Method.GET, "/error", (request, channel, client) -> {
            throw new IllegalArgumentException("test error");
        });

        httpServerTransport.start();
    }

    @After
    public void teardown() throws IOException {
        IOUtils.close(client);
    }

    public void testDefaultRestControllerGetAllHandlersContainsFavicon() {
        final RestController restController = new RestController(null, null, null, circuitBreakerService, usageService);
        Iterator<MethodHandlers> handlers = restController.getAllHandlers();
        assertTrue(handlers.hasNext());
        MethodHandlers faviconHandler = handlers.next();
        assertEquals("/favicon.ico", faviconHandler.getPath());
        assertEquals(Set.of(RestRequest.Method.GET), faviconHandler.getValidMethods());
        assertFalse(handlers.hasNext());
    }

    public void testRestControllerGetAllHandlers() {
        final RestController restController = new RestController(null, null, null, circuitBreakerService, usageService);

        restController.registerHandler(RestRequest.Method.PATCH, "/foo", mock(RestHandler.class));
        restController.registerHandler(RestRequest.Method.GET, "/foo", mock(RestHandler.class));

        Iterator<MethodHandlers> handlers = restController.getAllHandlers();

        assertTrue(handlers.hasNext());
        MethodHandlers rootHandler = handlers.next();
        assertEquals("/foo", rootHandler.getPath());
        assertEquals(Set.of(RestRequest.Method.GET, RestRequest.Method.PATCH), rootHandler.getValidMethods());

        assertTrue(handlers.hasNext());
        MethodHandlers faviconHandler = handlers.next();
        assertEquals("/favicon.ico", faviconHandler.getPath());
        assertEquals(Set.of(RestRequest.Method.GET), faviconHandler.getValidMethods());

        assertFalse(handlers.hasNext());
    }

    public void testApplyRelevantHeaders() throws Exception {
        final ThreadContext threadContext = client.threadPool().getThreadContext();
        Set<RestHeaderDefinition> headers = new HashSet<>(
            Arrays.asList(new RestHeaderDefinition("header.1", true), new RestHeaderDefinition("header.2", true))
        );
        final RestController restController = new RestController(headers, null, null, circuitBreakerService, usageService);
        Map<String, List<String>> restHeaders = new HashMap<>();
        restHeaders.put("header.1", Collections.singletonList("true"));
        restHeaders.put("header.2", Collections.singletonList("true"));
        restHeaders.put("header.3", Collections.singletonList("false"));
        RestRequest fakeRequest = new FakeRestRequest.Builder(xContentRegistry()).withHeaders(restHeaders).build();
        AssertingChannel channel = new AssertingChannel(fakeRequest, false, RestStatus.BAD_REQUEST);
        restController.dispatchRequest(fakeRequest, channel, threadContext);
        // the rest controller relies on the caller to stash the context, so we should expect these values here as we didn't stash the
        // context in this test
        assertEquals("true", threadContext.getHeader("header.1"));
        assertEquals("true", threadContext.getHeader("header.2"));
        assertNull(threadContext.getHeader("header.3"));
    }

    public void testRequestWithDisallowedMultiValuedHeader() {
        final ThreadContext threadContext = client.threadPool().getThreadContext();
        Set<RestHeaderDefinition> headers = new HashSet<>(
            Arrays.asList(new RestHeaderDefinition("header.1", true), new RestHeaderDefinition("header.2", false))
        );
        final RestController restController = new RestController(headers, null, null, circuitBreakerService, usageService);
        Map<String, List<String>> restHeaders = new HashMap<>();
        restHeaders.put("header.1", Collections.singletonList("boo"));
        restHeaders.put("header.2", Arrays.asList("foo", "bar"));
        RestRequest fakeRequest = new FakeRestRequest.Builder(xContentRegistry()).withHeaders(restHeaders).build();
        AssertingChannel channel = new AssertingChannel(fakeRequest, false, RestStatus.BAD_REQUEST);
        restController.dispatchRequest(fakeRequest, channel, threadContext);
        assertTrue(channel.getSendResponseCalled());
    }

    public void testRequestWithDisallowedMultiValuedHeaderButSameValues() {
        final ThreadContext threadContext = client.threadPool().getThreadContext();
        Set<RestHeaderDefinition> headers = new HashSet<>(
            Arrays.asList(new RestHeaderDefinition("header.1", true), new RestHeaderDefinition("header.2", false))
        );
        final RestController restController = new RestController(headers, null, client, circuitBreakerService, usageService);
        Map<String, List<String>> restHeaders = new HashMap<>();
        restHeaders.put("header.1", Collections.singletonList("boo"));
        restHeaders.put("header.2", Arrays.asList("foo", "foo"));
        RestRequest fakeRequest = new FakeRestRequest.Builder(xContentRegistry()).withHeaders(restHeaders).withPath("/bar").build();
        restController.registerHandler(RestRequest.Method.GET, "/bar", new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
                channel.sendResponse(new BytesRestResponse(RestStatus.OK, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }
        });
        AssertingChannel channel = new AssertingChannel(fakeRequest, false, RestStatus.OK);
        restController.dispatchRequest(fakeRequest, channel, threadContext);
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDeclaredPathParameterWithGlobalAndIndexedRoutes() {
        RestParameter<String> index = RestParameter.simpleString("index", RestParameter.Property.Path, RestParameter.Property.Required);
        List<String> requestedIndices = new ArrayList<>();
        restController.registerHandler(new BaseRestHandler() {
            @Override
            public List<Route> routes() {
                return List.of(
                    new Route(RestRequest.Method.GET, "/_search"),
                    new Route(RestRequest.Method.GET, "/{index}/_search", List.of(index))
                );
            }

            @Override
            protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) {
                requestedIndices.add(request.param(index));
                return channel -> channel.sendResponse(new BytesRestResponse(RestStatus.OK, ""));
            }

            @Override
            public String getName() {
                return "test_optional_index_route";
            }
        });

        RestRequest globalRequest = new FakeRestRequest.Builder(xContentRegistry()).withPath("/_search").build();
        AssertingChannel globalChannel = new AssertingChannel(globalRequest, false, RestStatus.OK);
        ThreadContext threadContext = client.threadPool().getThreadContext();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            restController.dispatchRequest(globalRequest, globalChannel, threadContext);
        }
        assertTrue(globalChannel.getSendResponseCalled());
        assertEquals(Collections.singletonList(null), requestedIndices);

        RestRequest indexedRequest = new FakeRestRequest.Builder(xContentRegistry()).withPath("/logs/_search").build();
        AssertingChannel indexedChannel = new AssertingChannel(indexedRequest, false, RestStatus.OK);
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            restController.dispatchRequest(indexedRequest, indexedChannel, threadContext);
        }
        assertTrue(indexedChannel.getSendResponseCalled());
        assertEquals(Arrays.asList(null, "logs"), requestedIndices);
    }

    public void testRouteSpecificParameters() {
        var id = RestParameter.simpleString("id", RestParameter.Property.Required, RestParameter.Property.Path);
        var revision = RestParameter.intParam("revision", RestParameter.Property.Required);
        var consumed = new ArrayList<String>();
        BaseRestHandler handler = new BaseRestHandler() {
            @Override
            public List<Route> routes() {
                return List.of(
                    new Route(RestRequest.Method.POST, "/detectors"),
                    new Route(RestRequest.Method.PUT, "/detectors/{id}", List.of(id, revision)),
                    new Route(RestRequest.Method.POST, "/detectors/{id}/_update", List.of(id, revision)),
                    new Route(RestRequest.Method.PUT, "/detectors", List.of(revision))
                );
            }

            @Override
            protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) {
                consumed.add(request.param(id));
                request.param(revision);
                return channel -> channel.sendResponse(new BytesRestResponse(RestStatus.OK, ""));
            }

            @Override
            public String getName() {
                return "route_specific_parameters";
            }
        };
        // The metadata is also available without a live request, for API specification checks.
        assertEquals(List.of(), handler.routes().get(0).parameters());
        assertEquals(List.of(id, revision), handler.routes().get(1).parameters());
        restController.registerHandler(new RestHandler.Wrapper(new BaseRestHandler.Wrapper(handler)));
        ThreadContext context = client.threadPool().getThreadContext();
        for (var route : handler.routes()) {
            boolean required = route.getMethod() == RestRequest.Method.PUT || route.getPath().contains("{id}");
            for (boolean supplyRevision : List.of(false, true)) {
                RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(route.getMethod())
                    .withPath(route.getPath().replace("{id}", "detector-1"))
                    .withParams(new HashMap<>(supplyRevision ? Map.of("revision", "1") : Map.of()))
                    .build();
                RestStatus status = required && supplyRevision == false ? RestStatus.BAD_REQUEST : RestStatus.OK;
                AssertingChannel channel = new AssertingChannel(request, true, status);
                int before = consumed.size();
                try (ThreadContext.StoredContext ignored = context.stashContext()) {
                    restController.dispatchRequest(request, channel, context);
                }
                assertTrue(channel.getSendResponseCalled());
                assertEquals(route, request.matchedRoute());
                assertEquals(route.parameters(), request.matchedRoute().parameters());
                assertEquals(before + (status == RestStatus.OK ? 1 : 0), consumed.size());
                if (status == RestStatus.BAD_REQUEST) {
                    assertThat(
                        channel.getRestResponse().content().utf8ToString(),
                        containsString("missing required parameters: [revision]")
                    );
                }
            }
        }
    }

    public void testDeprecatedRouteUsesItsOwnParameterDeclarations() {
        var revision = RestParameter.intParam("revision", RestParameter.Property.Required);
        BaseRestHandler handler = new BaseRestHandler() {
            @Override
            public List<DeprecatedRoute> deprecatedRoutes() {
                return List.of(new DeprecatedRoute(RestRequest.Method.PUT, "/legacy/{id}", "Use the new route", List.of(revision)));
            }

            @Override
            protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) {
                fail("missing required parameter should be rejected before prepareRequest");
                return channel -> {};
            }

            @Override
            public String getName() {
                return "deprecated_route_parameters";
            }
        };
        restController.registerHandler(handler);
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.PUT)
            .withPath("/legacy/1")
            .build();
        AssertingChannel channel = new AssertingChannel(request, true, RestStatus.BAD_REQUEST);
        ThreadContext context = client.threadPool().getThreadContext();
        try (ThreadContext.StoredContext ignored = context.stashContext()) {
            restController.dispatchRequest(request, channel, context);
        }
        assertTrue(channel.getSendResponseCalled());
        assertThat(channel.getRestResponse().content().utf8ToString(), containsString("missing required parameters: [revision]"));
        assertWarnings("Use the new route");
    }

    public void testReplacedRoutesPreserveParameterDeclarations() {
        var revision = RestParameter.intParam("revision", RestParameter.Property.Required);
        BaseRestHandler handler = new BaseRestHandler() {
            @Override
            public List<ReplacedRoute> replacedRoutes() {
                return RestHandler.replaceRoutes(
                    List.of(new Route(RestRequest.Method.GET, "/item", List.of(revision), Route.Property.ADMINISTRATIVE)),
                    "/new",
                    "/old"
                );
            }

            @Override
            protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) {
                assertEquals(List.of(revision), request.matchedRoute().parameters());
                assertEquals(Integer.valueOf(1), request.param(revision));
                return channel -> channel.sendResponse(new BytesRestResponse(RestStatus.OK, ""));
            }

            @Override
            public String getName() {
                return "replaced_route_parameters";
            }
        };
        assertTrue(handler.replacedRoutes().get(0).hasProperty(RestHandler.Route.Property.ADMINISTRATIVE));
        restController.registerHandler(new RestHandler.Wrapper(new BaseRestHandler.Wrapper(handler)));
        ThreadContext context = client.threadPool().getThreadContext();
        for (String path : List.of("/new/item", "/old/item")) {
            for (boolean supplied : List.of(false, true)) {
                RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withPath(path)
                    .withParams(new HashMap<>(supplied ? Map.of("revision", "1") : Map.of()))
                    .build();
                AssertingChannel channel = new AssertingChannel(request, true, supplied ? RestStatus.OK : RestStatus.BAD_REQUEST);
                try (ThreadContext.StoredContext ignored = context.stashContext()) {
                    restController.dispatchRequest(request, channel, context);
                }
                assertTrue(channel.getSendResponseCalled());
                if (supplied == false) {
                    assertThat(
                        channel.getRestResponse().content().utf8ToString(),
                        containsString("missing required parameters: [revision]")
                    );
                }
            }
        }
        assertWarnings("[GET /old/item] is deprecated! Use [GET /new/item] instead.");
    }

    public void testRegisterAsDeprecatedHandler() {
        RestController controller = mock(RestController.class);

        RestRequest.Method method = randomFrom(RestRequest.Method.values());
        String path = "/_" + randomAlphaOfLengthBetween(1, 6);
        RestHandler handler = mock(RestHandler.class);
        String deprecationMessage = randomAlphaOfLengthBetween(1, 10);

        // don't want to test everything -- just that it actually wraps the handler
        doCallRealMethod().when(controller).registerAsDeprecatedHandler(method, path, handler, deprecationMessage);

        controller.registerAsDeprecatedHandler(method, path, handler, deprecationMessage);

        verify(controller).registerHandler(
            eq(new RestHandler.DeprecatedRoute(method, path, deprecationMessage)),
            any(DeprecationRestHandler.class)
        );
    }

    public void testRegisterWithDeprecatedHandler() {
        final RestController controller = mock(RestController.class);

        final RestRequest.Method method = randomFrom(RestRequest.Method.values());
        final String path = "/_" + randomAlphaOfLengthBetween(1, 6);
        final RestHandler handler = mock(RestHandler.class);
        final RestRequest.Method deprecatedMethod = randomFrom(RestRequest.Method.values());
        final String deprecatedPath = "/_" + randomAlphaOfLengthBetween(1, 6);

        final String deprecationMessage = "["
            + deprecatedMethod.name()
            + " "
            + deprecatedPath
            + "] is deprecated! Use ["
            + method.name()
            + " "
            + path
            + "] instead.";

        // don't want to test everything -- just that it actually wraps the handlers
        doCallRealMethod().when(controller).registerWithDeprecatedHandler(method, path, handler, deprecatedMethod, deprecatedPath);

        controller.registerWithDeprecatedHandler(method, path, handler, deprecatedMethod, deprecatedPath);

        verify(controller).registerHandler(eq(new RestHandler.ReplacedRoute(method, path, deprecatedMethod, deprecatedPath)), eq(handler));
        verify(controller).registerHandler(
            eq(new RestHandler.DeprecatedRoute(deprecatedMethod, deprecatedPath, deprecationMessage)),
            any(DeprecationRestHandler.class)
        );
    }

    public void testRegisterSecondMethodWithDifferentNamedWildcard() {
        final RestController restController = new RestController(null, null, null, circuitBreakerService, usageService);

        RestRequest.Method firstMethod = randomFrom(RestRequest.Method.values());
        RestRequest.Method secondMethod = randomFrom(
            Arrays.stream(RestRequest.Method.values()).filter(m -> m != firstMethod).collect(Collectors.toList())
        );

        final String path = "/_" + randomAlphaOfLengthBetween(1, 6);

        RestHandler handler = mock(RestHandler.class);
        restController.registerHandler(firstMethod, path + "/{wildcard1}", handler);

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> restController.registerHandler(secondMethod, path + "/{wildcard2}", handler)
        );

        assertThat(exception.getMessage(), equalTo("Trying to use conflicting wildcard names for same path: wildcard1 and wildcard2"));
    }

    public void testRestHandlerWrapper() throws Exception {
        AtomicBoolean handlerCalled = new AtomicBoolean(false);
        AtomicBoolean wrapperCalled = new AtomicBoolean(false);
        final RestHandler handler = (RestRequest request, RestChannel channel, NodeClient client) -> handlerCalled.set(true);
        final HttpServerTransport httpServerTransport = new TestHttpServerTransport();
        final RestController restController = new RestController(Collections.emptySet(), h -> {
            assertSame(handler, h);
            return (RestRequest request, RestChannel channel, NodeClient client) -> wrapperCalled.set(true);
        }, client, circuitBreakerService, usageService);
        restController.registerHandler(RestRequest.Method.GET, "/wrapped", handler);
        RestRequest request = testRestRequest("/wrapped", "{}", MediaTypeRegistry.JSON);
        AssertingChannel channel = new AssertingChannel(request, true, RestStatus.BAD_REQUEST);
        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());
        httpServerTransport.start();
        assertTrue(wrapperCalled.get());
        assertFalse(handlerCalled.get());
    }

    public void testWrapperReceivesSelectedRouteWithEncodedParameters() {
        var selected = new AtomicReference<RestHandler.Route>();
        var controller = new RestController(Collections.emptySet(), handler -> (request, channel, client) -> {
            assertSame(channel.request(), request);
            selected.set(request.matchedRoute());
            handler.handleRequest(request, channel, client);
        }, client, circuitBreakerService, usageService);
        var item = new NamedRoute.Builder().method(RestRequest.Method.GET).path("/items/{id}").uniqueName("cluster:items/get").build();
        var summary = new RestHandler.Route(RestRequest.Method.GET, "/items/summary");
        controller.registerHandler(new RestHandler() {
            @Override
            public List<Route> routes() {
                return List.of(item, summary);
            }

            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws IOException {
                assertSame(channel.request(), request);
                assertSame(selected.get(), request.matchedRoute());
                assertEquals("a/b", request.param("view"));
                if (request.matchedRoute() == item) {
                    assertEquals("red/blue", request.param("id"));
                }
                channel.sendResponse(new BytesRestResponse(RestStatus.OK, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }
        });
        for (String path : List.of("red%2Fblue", "summary")) {
            String uri = "/items/" + path + "?view=a%2Fb&id=query";
            var http = new FakeRestRequest.Builder(xContentRegistry()).withPath(uri).build();
            RestRequest request = RestRequest.request(xContentRegistry(), http.getHttpRequest(), http.getHttpChannel());
            assertNull(request.matchedRoute());
            ThreadContext context = client.threadPool().getThreadContext();
            try (ThreadContext.StoredContext ignored = context.stashContext()) {
                controller.dispatchRequest(request, new AssertingChannel(request, true, RestStatus.OK), context);
            }
            assertSame(path.equals("summary") ? summary : item, selected.get());
            assertSame(selected.get(), request.matchedRoute());
            assertTrue(request.consumedParams().contains("view"));
        }
    }

    public void testMatchedRouteDependsOnMethod() {
        var get = new NamedRoute.Builder().method(RestRequest.Method.GET).path("/items").uniqueName("cluster:items/get").build();
        var post = new RestHandler.Route(RestRequest.Method.POST, "/items", RestHandler.Route.Property.ADMINISTRATIVE);
        RestHandler handler = new RestHandler() {
            @Override
            public List<Route> routes() {
                return List.of(get, post);
            }

            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
                channel.sendResponse(new BytesRestResponse(RestStatus.OK, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }
        };
        restController.registerHandler(get.getMethod(), get.getPath(), handler);
        restController.registerHandler(post.getMethod(), post.getPath(), handler);
        assertSame(get, dispatchRoute(RestRequest.Method.GET, "/items", RestStatus.OK));
        assertSame(post, dispatchRoute(RestRequest.Method.POST, "/items", RestStatus.OK));
        assertNull(dispatchRoute(RestRequest.Method.DELETE, "/items", RestStatus.METHOD_NOT_ALLOWED));
    }

    public void testMatchedDeprecatedRoute() {
        var deprecated = new RestHandler.DeprecatedRoute(RestRequest.Method.GET, "/old", "Old endpoint");
        restController.registerHandler(new RestHandler() {
            @Override
            public List<DeprecatedRoute> deprecatedRoutes() {
                return List.of(deprecated);
            }

            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
                channel.sendResponse(new BytesRestResponse(RestStatus.OK, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }
        });
        assertSame(deprecated, dispatchRoute(RestRequest.Method.GET, "/old", RestStatus.OK));
        assertWarnings(deprecated.getDeprecationMessage());
    }

    public void testMatchedReplacedRoute() {
        var replacement = new RestHandler.ReplacedRoute(RestRequest.Method.GET, "/current", "/previous");
        restController.registerHandler(new RestHandler() {
            @Override
            public List<ReplacedRoute> replacedRoutes() {
                return List.of(replacement);
            }

            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
                channel.sendResponse(new BytesRestResponse(RestStatus.OK, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }
        });
        assertSame(replacement, dispatchRoute(RestRequest.Method.GET, "/current", RestStatus.OK));
        var previous = dispatchRoute(RestRequest.Method.GET, "/previous", RestStatus.OK);
        assertTrue(previous instanceof RestHandler.DeprecatedRoute);
        assertEquals("/previous", previous.getPath());
        assertWarnings("[GET /previous] is deprecated! Use [GET /current] instead.");
    }

    private RestHandler.Route dispatchRoute(RestRequest.Method method, String path, RestStatus status) {
        var request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(method).withPath(path).build();
        ThreadContext context = client.threadPool().getThreadContext();
        try (ThreadContext.StoredContext ignored = context.stashContext()) {
            var channel = new AssertingChannel(request, true, status);
            restController.dispatchRequest(request, channel, context);
            assertTrue(channel.getSendResponseCalled());
            return request.matchedRoute();
        }
    }

    public void testMatchedRouteSurvivesCopyAndCannotBeReplaced() {
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withPath("/items").build();
        var route = new RestHandler.Route(RestRequest.Method.GET, "/items");
        RestRequest beforeDispatch = new RestRequest(request);
        request.setMatchedRoute(route);
        expectThrows(SetOnce.AlreadySetException.class, () -> request.setMatchedRoute(route));
        request.param("view");
        RestRequest copy = new RestRequest(request);
        assertSame(route, copy.matchedRoute());
        assertEquals(request.consumedParams(), copy.consumedParams());
        var other = new RestHandler.Route(RestRequest.Method.GET, "/items");
        expectThrows(SetOnce.AlreadySetException.class, () -> request.setMatchedRoute(other));
        expectThrows(SetOnce.AlreadySetException.class, () -> copy.setMatchedRoute(other));
        assertNull(beforeDispatch.matchedRoute());
        beforeDispatch.setMatchedRoute(other);
        assertSame(other, beforeDispatch.matchedRoute());
        assertSame(route, request.matchedRoute());
    }

    public void testDispatchRequestAddsAndFreesBytesOnSuccess() {
        int contentLength = BREAKER_LIMIT.bytesAsInt();
        String content = randomAlphaOfLength((int) Math.round(contentLength / inFlightRequestsBreaker.getOverhead()));
        RestRequest request = testRestRequest("/", content, MediaTypeRegistry.JSON);
        AssertingChannel channel = new AssertingChannel(request, true, RestStatus.OK);

        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());

        assertEquals(0, inFlightRequestsBreaker.getTrippedCount());
        assertEquals(0, inFlightRequestsBreaker.getUsed());
    }

    public void testDispatchRequestAddsAndFreesBytesOnError() {
        int contentLength = BREAKER_LIMIT.bytesAsInt();
        String content = randomAlphaOfLength((int) Math.round(contentLength / inFlightRequestsBreaker.getOverhead()));
        RestRequest request = testRestRequest("/error", content, MediaTypeRegistry.JSON);
        AssertingChannel channel = new AssertingChannel(request, true, RestStatus.BAD_REQUEST);

        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());

        assertEquals(0, inFlightRequestsBreaker.getTrippedCount());
        assertEquals(0, inFlightRequestsBreaker.getUsed());
    }

    public void testDispatchRequestAddsAndFreesBytesOnlyOnceOnError() {
        int contentLength = BREAKER_LIMIT.bytesAsInt();
        String content = randomAlphaOfLength((int) Math.round(contentLength / inFlightRequestsBreaker.getOverhead()));
        // we will produce an error in the rest handler and one more when sending the error response
        RestRequest request = testRestRequest("/error", content, MediaTypeRegistry.JSON);
        ExceptionThrowingChannel channel = new ExceptionThrowingChannel(request, true);

        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());

        assertEquals(0, inFlightRequestsBreaker.getTrippedCount());
        assertEquals(0, inFlightRequestsBreaker.getUsed());
    }

    /**
     * When the first send fails inside the downstream channel, nothing has reached the client yet. The failure response
     * must therefore still be delivered over the same channel even though the breaker reservation was already released.
     */
    public void testFailureResponseIsSentWhenFirstSendResponseFails() {
        restController.registerHandler(RestRequest.Method.GET, "/failing-send", (request, channel, client) -> {
            // The channel rejects the first response, standing in for a body that cannot be serialized.
            expectThrows(
                IllegalStateException.class,
                () -> channel.sendResponse(new BytesRestResponse(RestStatus.OK, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY))
            );
            try {
                channel.sendResponse(
                    new BytesRestResponse(RestStatus.INTERNAL_SERVER_ERROR, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY)
                );
            } catch (IllegalStateException e) {
                // Reported as an Error on purpose. RestController catches Exception and would otherwise resend over the
                // raw channel, hiding the fact that this channel rejected the failure response.
                throw new AssertionError("failure response was rejected after the first send failed", e);
            }
        });
        RestRequest request = testRestRequest("/failing-send", breakerFillingContent(), MediaTypeRegistry.JSON);
        AssertingChannel channel = new AssertingChannel(request, true, RestStatus.INTERNAL_SERVER_ERROR, true);

        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());

        assertEquals(2, channel.getAttemptCount());
        assertEquals(1, channel.getAcceptedCount());
        assertEquals(RestStatus.INTERNAL_SERVER_ERROR, channel.getLastStatus());
        assertEquals(0, inFlightRequestsBreaker.getUsed());
    }

    /**
     * A second {@link RestChannel#sendResponse} after one the delegate accepted is a handler bug, so it must still fail
     * loudly instead of writing two responses onto the same connection.
     */
    public void testSendResponseAfterSuccessfulSendIsRejected() {
        AtomicReference<IllegalStateException> rejection = new AtomicReference<>();
        restController.registerHandler(RestRequest.Method.GET, "/double-send", (request, channel, client) -> {
            channel.sendResponse(new BytesRestResponse(RestStatus.OK, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            rejection.set(
                expectThrows(
                    IllegalStateException.class,
                    () -> channel.sendResponse(
                        new BytesRestResponse(RestStatus.ACCEPTED, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY)
                    )
                )
            );
        });
        RestRequest request = testRestRequest("/double-send", breakerFillingContent(), MediaTypeRegistry.JSON);
        AssertingChannel channel = new AssertingChannel(request, true, RestStatus.OK);

        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());

        assertNotNull(rejection.get());
        assertThat(rejection.get().getMessage(), containsString("already sent"));
        assertEquals(1, channel.getAttemptCount());
        assertEquals(1, channel.getAcceptedCount());
        assertEquals(RestStatus.OK, channel.getLastStatus());
        assertEquals(0, inFlightRequestsBreaker.getUsed());
    }

    public void testConcurrentSendResponseIsRejected() {
        RestRequest request = testRestRequest("/concurrent-send", breakerFillingContent(), MediaTypeRegistry.JSON);
        CountDownLatch firstSendEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstSend = new CountDownLatch(1);
        AtomicBoolean blockFirstSend = new AtomicBoolean(true);
        AssertingChannel delegate = spy(new AssertingChannel(request, true, RestStatus.OK));
        doAnswer(invocation -> {
            if (blockFirstSend.compareAndSet(true, false)) {
                firstSendEntered.countDown();
                if (releaseFirstSend.await(10, TimeUnit.SECONDS) == false) {
                    throw new AssertionError("timed out waiting to release the first send");
                }
            }
            return invocation.callRealMethod();
        }).when(delegate).sendResponse(any(RestResponse.class));

        AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        AtomicReference<Throwable> secondFailure = new AtomicReference<>();
        restController.registerHandler(RestRequest.Method.GET, "/concurrent-send", (restRequest, channel, client) -> {
            RestResponse response = new BytesRestResponse(RestStatus.OK, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY);
            Thread firstSend = sendResponseOnNewThread(channel, response, firstFailure);
            Thread secondSend = sendResponseOnNewThread(channel, response, secondFailure);

            firstSend.start();
            try {
                assertTrue("first send did not reach the delegate", firstSendEntered.await(10, TimeUnit.SECONDS));
                secondSend.start();
                secondSend.join(10_000L);
                assertFalse("concurrent send did not finish", secondSend.isAlive());
            } finally {
                releaseFirstSend.countDown();
            }
            firstSend.join(10_000L);
            assertFalse("first send did not finish", firstSend.isAlive());
        });

        restController.dispatchRequest(request, delegate, client.threadPool().getThreadContext());

        assertNull(firstFailure.get());
        assertTrue(secondFailure.get() instanceof IllegalStateException);
        assertThat(secondFailure.get().getMessage(), containsString("already sent"));
        assertEquals(1, delegate.getAttemptCount());
        assertEquals(1, delegate.getAcceptedCount());
        assertEquals(RestStatus.OK, delegate.getLastStatus());
        assertEquals(0, inFlightRequestsBreaker.getUsed());
    }

    public void testStreamingFailureResponseIsSentAndSubsequentSendIsRejected() {
        AtomicReference<IllegalStateException> rejection = new AtomicReference<>();
        restController.registerHandler(RestRequest.Method.GET, "/streaming-failing-send", new RestHandler() {
            @Override
            public boolean supportsStreaming() {
                return true;
            }

            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) {
                expectThrows(
                    IllegalStateException.class,
                    () -> channel.sendResponse(new BytesRestResponse(RestStatus.OK, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY))
                );
                channel.sendResponse(
                    new BytesRestResponse(RestStatus.INTERNAL_SERVER_ERROR, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY)
                );
                rejection.set(
                    expectThrows(
                        IllegalStateException.class,
                        () -> channel.sendResponse(
                            new BytesRestResponse(RestStatus.ACCEPTED, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY)
                        )
                    )
                );
            }
        });
        RestRequest request = testRestRequest("/streaming-failing-send", breakerFillingContent(), MediaTypeRegistry.JSON);
        AssertingStreamingChannel channel = new AssertingStreamingChannel(request, true, RestStatus.INTERNAL_SERVER_ERROR, true);

        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());

        assertNotNull(rejection.get());
        assertThat(rejection.get().getMessage(), containsString("already sent"));
        assertEquals(1, channel.getAttemptCount());
        assertEquals(1, channel.getAcceptedCount());
        assertEquals(RestStatus.INTERNAL_SERVER_ERROR, channel.getLastStatus());
        assertEquals(0, inFlightRequestsBreaker.getUsed());
    }

    private static Thread sendResponseOnNewThread(RestChannel channel, RestResponse response, AtomicReference<Throwable> failure) {
        return new Thread(() -> {
            try {
                channel.sendResponse(response);
            } catch (Throwable t) {
                failure.set(t);
            }
        });
    }

    /**
     * Content sized to reserve the whole breaker limit, so that a missed release would be visible.
     */
    private String breakerFillingContent() {
        int contentLength = BREAKER_LIMIT.bytesAsInt();
        return randomAlphaOfLength((int) Math.round(contentLength / inFlightRequestsBreaker.getOverhead()));
    }

    public void testDispatchRequestLimitsBytes() {
        int contentLength = BREAKER_LIMIT.bytesAsInt() + 1;
        String content = randomAlphaOfLength((int) Math.round(contentLength / inFlightRequestsBreaker.getOverhead()));
        RestRequest request = testRestRequest("/", content, MediaTypeRegistry.JSON);
        AssertingChannel channel = new AssertingChannel(request, true, RestStatus.TOO_MANY_REQUESTS);

        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());

        assertEquals(1, inFlightRequestsBreaker.getTrippedCount());
        assertEquals(0, inFlightRequestsBreaker.getUsed());
    }

    public void testDispatchRequiresContentTypeForRequestsWithContent() {
        String content = randomAlphaOfLength((int) Math.round(BREAKER_LIMIT.getBytes() / inFlightRequestsBreaker.getOverhead()));
        RestRequest request = testRestRequest("/", content, null);
        AssertingChannel channel = new AssertingChannel(request, true, RestStatus.NOT_ACCEPTABLE);
        restController = new RestController(Collections.emptySet(), null, null, circuitBreakerService, usageService);
        restController.registerHandler(
            RestRequest.Method.GET,
            "/",
            (r, c, client) -> c.sendResponse(new BytesRestResponse(RestStatus.OK, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY))
        );

        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchDoesNotRequireContentTypeForRequestsWithoutContent() {
        FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).build();
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, true, RestStatus.OK);

        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchFailsWithPlainText() {
        String content = randomAlphaOfLength((int) Math.round(BREAKER_LIMIT.getBytes() / inFlightRequestsBreaker.getOverhead()));
        FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withContent(
            new BytesArray(content),
            null
        ).withPath("/foo").withHeaders(Collections.singletonMap("Content-Type", Collections.singletonList("text/plain"))).build();
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, true, RestStatus.NOT_ACCEPTABLE);
        restController.registerHandler(RestRequest.Method.GET, "/foo", new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
                channel.sendResponse(new BytesRestResponse(RestStatus.OK, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }
        });

        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchUnsupportedContentType() {
        FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withContent(new BytesArray("{}"), null)
            .withPath("/")
            .withHeaders(Collections.singletonMap("Content-Type", Collections.singletonList("application/x-www-form-urlencoded")))
            .build();
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, true, RestStatus.NOT_ACCEPTABLE);

        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchWorksWithNewlineDelimitedJson() {
        final String mimeType = "application/x-ndjson";
        String content = randomAlphaOfLength((int) Math.round(BREAKER_LIMIT.getBytes() / inFlightRequestsBreaker.getOverhead()));
        FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withContent(
            new BytesArray(content),
            null
        ).withPath("/foo").withHeaders(Collections.singletonMap("Content-Type", Collections.singletonList(mimeType))).build();
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, true, RestStatus.OK);
        restController.registerHandler(RestRequest.Method.GET, "/foo", new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
                channel.sendResponse(new BytesRestResponse(RestStatus.OK, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }

            @Override
            public boolean supportsContentStream() {
                return true;
            }
        });

        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchWithContentStream() {
        final String mimeType = randomFrom("application/json", "application/smile");
        String content = randomAlphaOfLength((int) Math.round(BREAKER_LIMIT.getBytes() / inFlightRequestsBreaker.getOverhead()));
        final List<String> contentTypeHeader = Collections.singletonList(mimeType);
        FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withContent(
            new BytesArray(content),
            RestRequest.parseContentType(contentTypeHeader)
        ).withPath("/foo").withHeaders(Collections.singletonMap("Content-Type", contentTypeHeader)).build();
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, true, RestStatus.OK);
        restController.registerHandler(RestRequest.Method.GET, "/foo", new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
                channel.sendResponse(new BytesRestResponse(RestStatus.OK, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }

            @Override
            public boolean supportsContentStream() {
                return true;
            }
        });

        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchWithContentStreamNoContentType() {
        FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withContent(new BytesArray("{}"), null)
            .withPath("/foo")
            .build();
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, true, RestStatus.NOT_ACCEPTABLE);
        restController.registerHandler(RestRequest.Method.GET, "/foo", new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
                channel.sendResponse(new BytesRestResponse(RestStatus.OK, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }

            @Override
            public boolean supportsContentStream() {
                return true;
            }
        });

        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testNonStreamingXContentCausesErrorResponse() throws IOException {
        FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withContent(
            BytesReference.bytes(YamlXContent.contentBuilder().startObject().endObject()),
            XContentType.YAML
        ).withPath("/foo").build();
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, true, RestStatus.NOT_ACCEPTABLE);
        restController.registerHandler(RestRequest.Method.GET, "/foo", new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
                channel.sendResponse(new BytesRestResponse(RestStatus.OK, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }

            @Override
            public boolean supportsContentStream() {
                return true;
            }
        });
        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testUnknownContentWithContentStream() {
        FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withContent(
            new BytesArray("aaaabbbbb"),
            null
        ).withPath("/foo").withHeaders(Collections.singletonMap("Content-Type", Collections.singletonList("foo/bar"))).build();
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, true, RestStatus.NOT_ACCEPTABLE);
        restController.registerHandler(RestRequest.Method.GET, "/foo", new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
                channel.sendResponse(new BytesRestResponse(RestStatus.OK, BytesRestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }

            @Override
            public boolean supportsContentStream() {
                return true;
            }
        });
        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchBadRequest() {
        final FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).build();
        final AssertingChannel channel = new AssertingChannel(fakeRestRequest, true, RestStatus.BAD_REQUEST);
        restController.dispatchBadRequest(
            channel,
            client.threadPool().getThreadContext(),
            randomBoolean() ? new IllegalStateException("bad request") : new Throwable("bad request")
        );
        assertTrue(channel.getSendResponseCalled());
        assertThat(channel.getRestResponse().content().utf8ToString(), containsString("bad request"));
    }

    public void testDispatchBadRequestUnknownCause() {
        final FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).build();
        final AssertingChannel channel = new AssertingChannel(fakeRestRequest, true, RestStatus.BAD_REQUEST);
        restController.dispatchBadRequest(channel, client.threadPool().getThreadContext(), null);
        assertTrue(channel.getSendResponseCalled());
        assertThat(channel.getRestResponse().content().utf8ToString(), containsString("unknown cause"));
    }

    public void testFavicon() {
        final FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withMethod(RestRequest.Method.GET)
            .withPath("/favicon.ico")
            .build();
        final AssertingChannel channel = new AssertingChannel(fakeRestRequest, false, RestStatus.OK);
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
        assertThat(channel.getRestResponse().contentType(), containsString("image/x-icon"));
    }

    public void testFaviconWithWrongHttpMethod() {
        final FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withMethod(
            randomValueOtherThanMany(
                m -> m == RestRequest.Method.GET || m == RestRequest.Method.OPTIONS,
                () -> randomFrom(RestRequest.Method.values())
            )
        ).withPath("/favicon.ico").build();
        final AssertingChannel channel = new AssertingChannel(fakeRestRequest, true, RestStatus.METHOD_NOT_ALLOWED);
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
        assertThat(channel.getRestResponse().getHeaders().containsKey("Allow"), equalTo(true));
        assertThat(channel.getRestResponse().getHeaders().get("Allow"), hasItem(equalTo(RestRequest.Method.GET.toString())));
    }

    public void testHandleBadRequestWithHtmlSpecialCharsInUri() {
        final FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withPath(
            "/<script>alert('xss');alert(\"&#x6A&#x61&#x76&#x61\");</script>"
        ).build();
        final AssertingChannel channel = new AssertingChannel(fakeRestRequest, true, RestStatus.BAD_REQUEST);
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertThat(channel.getRestResponse().content().utf8ToString(), containsString("invalid uri has been requested"));
    }

    public void testHandleBadRequestWithInvalidCombinationForDetailedErrors() {
        final FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withPath("/foo")
            .withMethod(RestRequest.Method.GET)
            .withParams(Map.of("error_trace", "true"))
            .build();
        final AssertingChannel channel = new AssertingChannel(fakeRestRequest, false, RestStatus.BAD_REQUEST);
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertThat(channel.detailedErrorsEnabled(), equalTo(false));
        assertThat(channel.detailedErrorStackTraceEnabled(), equalTo(true));
        assertThat(channel.getRestResponse().content().utf8ToString(), containsString("error traces in responses are disabled."));
    }

    public void testHandleBadInputWithCreateIndex() {
        final FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withPath("/foo")
            .withMethod(RestRequest.Method.PUT)
            .withContent(new BytesArray("ddd"), MediaTypeRegistry.JSON)
            .build();
        final AssertingChannel channel = new AssertingChannel(fakeRestRequest, true, RestStatus.BAD_REQUEST);
        restController.registerHandler(RestRequest.Method.PUT, "/foo", new RestCreateIndexAction());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertEquals(
            "{\"error\":{\"root_cause\":[{\"type\":\"not_x_content_exception\",\"reason\":\"Compressor detection can only be called on some xcontent bytes or"
                + " compressed xcontent bytes\"}],\"type\":\"not_x_content_exception\",\"reason\":\"Compressor detection can only be called on some xcontent "
                + "bytes or compressed xcontent bytes\"},\"status\":400}",
            channel.getRestResponse().content().utf8ToString()
        );
    }

    public void testHandleBadInputWithCreateIndexReturnsDetailedErrorStackTraceWhenRequested() {
        final FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withPath("/foo")
            .withMethod(RestRequest.Method.PUT)
            .withParams(new HashMap<>(Map.of("error_trace", "true")))
            .withContent(new BytesArray("ddd"), MediaTypeRegistry.JSON)
            .build();
        final AssertingChannel channel = new AssertingChannel(fakeRestRequest, true, RestStatus.BAD_REQUEST);
        restController.registerHandler(RestRequest.Method.PUT, "/foo", new RestCreateIndexAction());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        String responseBodyString = channel.getRestResponse().content().utf8ToString();
        assertThat(channel.detailedErrorStackTraceEnabled(), equalTo(true));
        assertThat(
            responseBodyString,
            containsString(
                "{\"error\":{\"root_cause\":[{\"type\":\"not_x_content_exception\",\"reason\":\"Compressor detection can only be called on some xcontent "
                    + "bytes or compressed xcontent bytes\""
            )
        );
        assertThat(
            responseBodyString,
            containsString(
                "\"stack_trace\":\"OpenSearchException[Compressor detection can only be called on some xcontent bytes or compressed xcontent bytes];"
            )
        );
        assertThat(responseBodyString, containsString("\"status\":400"));
    }

    public void testHandleBadInputWithCreateIndexReturnsOnlyErrorSummaryWithDisabledErrorTrace() {
        final FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withPath("/foo")
            .withMethod(RestRequest.Method.PUT)
            .withParams(new HashMap<>(Map.of("error_trace", "false")))
            .withContent(new BytesArray("ddd"), MediaTypeRegistry.JSON)
            .build();
        final AssertingChannel channel = new AssertingChannel(fakeRestRequest, true, RestStatus.BAD_REQUEST);
        restController.registerHandler(RestRequest.Method.PUT, "/foo", new RestCreateIndexAction());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        String responseBodyString = channel.getRestResponse().content().utf8ToString();
        assertThat(channel.detailedErrorStackTraceEnabled(), equalTo(false));
        assertThat(responseBodyString, containsString("\"type\":\"not_x_content_exception\""));
        assertThat(
            responseBodyString,
            containsString(
                "\"reason\":\"Compressor detection can only be called on some xcontent bytes " + "or compressed xcontent bytes\""
            )
        );
        assertThat(responseBodyString, not(containsString("stack_trace")));
        assertThat(responseBodyString, containsString("\"status\":400"));
    }

    public void testDispatchUnsupportedHttpMethod() {
        final boolean hasContent = randomBoolean();
        final RestRequest request = RestRequest.request(xContentRegistry(), new HttpRequest() {
            @Override
            public RestRequest.Method method() {
                throw new IllegalArgumentException("test");
            }

            @Override
            public String uri() {
                return "/";
            }

            @Override
            public BytesReference content() {
                if (hasContent) {
                    return new BytesArray("test");
                }
                return BytesArray.EMPTY;
            }

            @Override
            public Map<String, List<String>> getHeaders() {
                Map<String, List<String>> headers = new HashMap<>();
                if (hasContent) {
                    headers.put("Content-Type", Collections.singletonList("text/plain"));
                }
                return headers;
            }

            @Override
            public List<String> strictCookies() {
                return null;
            }

            @Override
            public HttpVersion protocolVersion() {
                return randomFrom(HttpVersion.values());
            }

            @Override
            public HttpRequest removeHeader(String header) {
                return this;
            }

            @Override
            public HttpResponse createResponse(RestStatus status, BytesReference content) {
                return null;
            }

            @Override
            public void release() {}

            @Override
            public HttpRequest releaseAndCopy() {
                return this;
            }

            @Override
            public Exception getInboundException() {
                return null;
            }
        }, null);

        final AssertingChannel channel = new AssertingChannel(request, true, RestStatus.METHOD_NOT_ALLOWED);
        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
        assertThat(channel.getRestResponse().getHeaders().containsKey("Allow"), equalTo(true));
        assertThat(channel.getRestResponse().getHeaders().get("Allow"), hasItem(equalTo(RestRequest.Method.GET.toString())));
        assertThat(
            channel.getRestResponse().content().utf8ToString(),
            equalTo("{\"error\":\"Unexpected HTTP method, allowed: [GET]\",\"status\":405}")
        );
    }

    private static final class TestHttpServerTransport extends AbstractLifecycleComponent implements HttpServerTransport {

        TestHttpServerTransport() {}

        @Override
        protected void doStart() {}

        @Override
        protected void doStop() {}

        @Override
        protected void doClose() {}

        @Override
        public BoundTransportAddress boundAddress() {
            TransportAddress transportAddress = buildNewFakeTransportAddress();
            return new BoundTransportAddress(new TransportAddress[] { transportAddress }, transportAddress);
        }

        @Override
        public HttpInfo info() {
            return null;
        }

        @Override
        public HttpStats stats() {
            return null;
        }
    }

    public static class AssertingChannel extends AbstractRestChannel {

        private final RestStatus expectedStatus;
        private final AtomicReference<RestResponse> responseReference = new AtomicReference<>();
        private final boolean failFirstSend;
        private final AtomicInteger attemptCount = new AtomicInteger();
        private final AtomicInteger acceptedCount = new AtomicInteger();

        public AssertingChannel(RestRequest request, boolean detailedErrorsEnabled, RestStatus expectedStatus) {
            this(request, detailedErrorsEnabled, expectedStatus, false);
        }

        public AssertingChannel(RestRequest request, boolean detailedErrorsEnabled, RestStatus expectedStatus, boolean failFirstSend) {
            super(request, detailedErrorsEnabled);
            this.expectedStatus = expectedStatus;
            this.failFirstSend = failFirstSend;
        }

        @Override
        public void sendResponse(RestResponse response) {
            int attempt = attemptCount.incrementAndGet();
            if (failFirstSend && attempt == 1) {
                throw new IllegalStateException("response body could not be serialized");
            }
            assertEquals(expectedStatus, response.status());
            acceptedCount.incrementAndGet();
            responseReference.set(response);
        }

        RestResponse getRestResponse() {
            return responseReference.get();
        }

        boolean getSendResponseCalled() {
            return getRestResponse() != null;
        }

        int getAttemptCount() {
            return attemptCount.get();
        }

        int getAcceptedCount() {
            return acceptedCount.get();
        }

        RestStatus getLastStatus() {
            RestResponse response = getRestResponse();
            return response == null ? null : response.status();
        }
    }

    private static final class AssertingStreamingChannel extends AssertingChannel implements StreamingRestChannel {
        private final AtomicBoolean failFirstPrepare;

        private AssertingStreamingChannel(
            RestRequest request,
            boolean detailedErrorsEnabled,
            RestStatus expectedStatus,
            boolean failFirstPrepare
        ) {
            super(request, detailedErrorsEnabled, expectedStatus);
            this.failFirstPrepare = new AtomicBoolean(failFirstPrepare);
        }

        @Override
        public void sendChunk(HttpChunk chunk) {
            throw new AssertionError("sendChunk is not expected in this test");
        }

        @Override
        public void prepareResponse(RestStatus status, Map<String, List<String>> headers) {
            if (failFirstPrepare.compareAndSet(true, false)) {
                throw new IllegalStateException("response headers could not be prepared");
            }
        }

        @Override
        public boolean isReadable() {
            return true;
        }

        @Override
        public boolean isWritable() {
            return true;
        }

        @Override
        public void subscribe(Subscriber<? super HttpChunk> subscriber) {
            Mono.<HttpChunk>empty().subscribe(subscriber);
        }
    }

    private static final class ExceptionThrowingChannel extends AbstractRestChannel {

        protected ExceptionThrowingChannel(RestRequest request, boolean detailedErrorsEnabled) {
            super(request, detailedErrorsEnabled);
        }

        @Override
        public void sendResponse(RestResponse response) {
            throw new IllegalStateException("always throwing an exception for testing");
        }
    }

    private static RestRequest testRestRequest(String path, String content, MediaType mediaType) {
        FakeRestRequest.Builder builder = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY);
        builder.withPath(path);
        builder.withContent(new BytesArray(content), mediaType);
        return builder.build();
    }
}
