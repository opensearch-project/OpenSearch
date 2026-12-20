/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.rest;

import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.rest.RestParameter.Property;
import org.opensearch.rest.action.admin.cluster.RestDeleteRepositoryAction;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.rest.FakeRestRequest;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class RestParameterTests extends OpenSearchTestCase {

    public void testDeclaredDefaults() {
        var original = RestParameter.intParam("size");
        var size = original.withMin(1).withMax(1000).withDefault(100);
        var request = new FakeRestRequest();
        assertNull(request.param(original));
        assertEquals(new RestParameter.IntRange(1, 1000), size.constraint().orElseThrow());
        assertEquals(100, size.defaultValue().orElseThrow().intValue());
        assertEquals(100, request.param(size).intValue());
        assertEquals(50, request.param(size, 50).intValue());
        request.params().put("size", "20");
        assertEquals(20, request.param(size, 50).intValue());
        expectThrows(IllegalArgumentException.class, () -> size.withDefault(0));
        expectThrows(IllegalArgumentException.class, () -> original.withDefault(10).withMax(9));
        expectThrows(IllegalArgumentException.class, () -> original.withMax(5).withMin(6));
        expectThrows(IllegalArgumentException.class, () -> RestParameter.intParam("id", Property.Path).withDefault(1));
        var sort = RestParameter.stringParam("sort", Set.of("asc", "desc"));
        assertEquals("asc", request.param(sort.withDefault("asc")));
        expectThrows(IllegalArgumentException.class, () -> sort.withDefault("other"));
    }

    public void testArrayDefaultsAreIsolated() {
        String[] values = { "original" };
        var fields = RestParameter.stringArray("fields").withDefault(values);
        values[0] = "changed";
        fields.defaultValue().orElseThrow()[0] = "changed";
        new FakeRestRequest().param(fields)[0] = "changed";
        assertArrayEquals(new String[] { "original" }, new FakeRestRequest().param(fields));
    }

    public void testBoundedInteger() {
        var size = RestParameter.intParam("size", 1, 1000);
        var request = new FakeRestRequest();
        assertEquals(new RestParameter.IntRange(1, 1000), size.constraint().orElseThrow());
        assertTrue(RestParameter.intParam("size").constraint().isEmpty());
        assertNull(request.param(size));
        assertEquals(100, request.param(size, 100).intValue());
        expectThrows(IllegalArgumentException.class, () -> request.param(size, 0));
        for (int value : List.of(1, 1000)) {
            request.params().put("size", Integer.toString(value));
            assertEquals(value, request.param(size).intValue());
        }
        for (String raw : List.of("0", "-1", "1001", "2147483648", "", "abc")) {
            request.params().put("size", raw);
            var error = expectThrows(IllegalArgumentException.class, () -> request.param(size, 100));
            assertThat(error.getMessage(), containsString("[size]"));
        }
        expectThrows(IllegalArgumentException.class, () -> RestParameter.intParam("size", 2, 1));
    }

    public void testAllowedStrings() {
        var choices = new HashSet<>(Set.of("desc", "asc"));
        var sort = RestParameter.stringParam("sort", choices);
        choices.clear();
        var request = new FakeRestRequest();
        var allowed = (RestParameter.AllowedValues) sort.constraint().orElseThrow();
        expectThrows(UnsupportedOperationException.class, () -> allowed.values().clear());
        assertEquals("asc", request.param(sort, "asc"));
        expectThrows(IllegalArgumentException.class, () -> request.param(sort, "ASC"));
        for (String value : List.of("asc", "desc")) {
            request.params().put("sort", value);
            assertEquals(value, request.param(sort));
        }
        for (String raw : List.of("ASC", "random", "", " asc")) {
            request.params().put("sort", raw);
            var error = expectThrows(IllegalArgumentException.class, () -> request.param(sort));
            assertThat(error.getMessage(), containsString("parameter [sort] must be one of [asc, desc]"));
        }
        expectThrows(IllegalArgumentException.class, () -> RestParameter.stringParam("sort", Set.of()));
    }

    public void testRouteDeclarationsAreImmutable() {
        var parameter = RestParameter.simpleString("name");
        List<RestParameter<?>> parameters = new ArrayList<>(List.of(parameter));
        var route = new RestHandler.Route(RestRequest.Method.GET, "/test", parameters);
        parameters.clear();
        assertEquals(List.of(parameter), route.parameters());
        expectThrows(UnsupportedOperationException.class, () -> route.parameters().clear());
    }

    public void testRequiredStringIsMetadataAndMissingValueIsNull() {
        RestParameter<String> index = RestParameter.simpleString("index", Property.Required, Property.Path);
        FakeRestRequest request = new FakeRestRequest();

        assertThat(request.param(index), nullValue());
        assertTrue(index.isRequired());
        assertTrue(index.isPath());
    }

    public void testOptionalStringReturnsNullAndConsumesValue() {
        RestParameter<String> metric = RestParameter.simpleString("metric");
        FakeRestRequest request = new FakeRestRequest();

        assertThat(request.param(metric), nullValue());
        assertFalse(metric.isRequired());
        assertFalse(metric.isPath());

        request.params().put("metric", "docs");
        assertThat(request.param(metric), equalTo("docs"));
        assertTrue(request.consumedParams().contains("metric"));
    }

    public void testBooleanMatchesLegacyAccessor() {
        RestParameter<Boolean> local = RestParameter.boolParam("local");
        FakeRestRequest request = new FakeRestRequest();
        for (boolean fallback : List.of(true, false)) {
            request.params().clear();
            assertEquals(fallback, request.param(local, fallback).booleanValue());
            for (String raw : List.of("", "  ", "true", "false")) {
                request.params().put("local", raw);
                assertEquals(request.paramAsBoolean("local", fallback), request.param(local, fallback).booleanValue());
            }
        }
        request.params().put("local", " ");
        assertNull(request.param(local));
        assertTrue(request.param(local, true));
        assertFalse(request.param(local, false));
        request.params().put("local", "");
        assertTrue(request.param(local, false));
        request.params().put("local", "invalid");
        expectThrows(IllegalArgumentException.class, () -> request.param(local, true));
    }

    public void testRouteRejectsDuplicateKeys() {
        var parameters = List.<RestParameter<?>>of(RestParameter.simpleString("size"), RestParameter.intParam("size"));
        expectThrows(IllegalArgumentException.class, () -> new RestHandler.Route(RestRequest.Method.GET, "/_search", parameters));
    }

    public void testPathDeclarationMustMatchTemplate() {
        var index = RestParameter.simpleString("index", Property.Path);
        assertTrue(index.isRequired());
        expectThrows(IllegalArgumentException.class, () -> new RestHandler.Route(RestRequest.Method.GET, "/_search", List.of(index)));
        expectThrows(
            IllegalArgumentException.class,
            () -> new RestHandler.Route(RestRequest.Method.GET, "/{index}/_search", List.of(RestParameter.simpleString("index")))
        );
    }

    public void testTypedRestRequestAccessorUsesActionDefaultWhenAbsent() {
        RestParameter<TimeValue> timeout = RestParameter.timeValue("timeout");
        TimeValue fallback = TimeValue.timeValueSeconds(30);
        FakeRestRequest request = new FakeRestRequest();

        assertThat(request.param(timeout, fallback), equalTo(fallback));

        request.params().put("timeout", "5s");
        assertThat(request.param(timeout, fallback), equalTo(new TimeValue(5, TimeUnit.SECONDS)));
    }

    public void testIntParseFailure() {
        RestParameter<Integer> size = RestParameter.intParam("size");
        FakeRestRequest request = new FakeRestRequest();
        request.params().put("size", "nope");

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> request.param(size));
        assertThat(e.getMessage(), containsString("Failed to parse int parameter [size]"));
    }

    public void testStringArraySplitsAndReturnsNullWhenAbsent() {
        RestParameter<String[]> indices = RestParameter.stringArray("index", Property.Path);
        assertThat(new FakeRestRequest().param(indices), nullValue());

        FakeRestRequest request = new FakeRestRequest();
        request.params().put("index", "a,b");
        assertThat(request.param(indices), equalTo(new String[] { "a", "b" }));
    }

    public void testByteSizeAndEnum() {
        RestParameter<ByteSizeValue> size = RestParameter.byteSize("max_size");
        RestParameter<TimeUnit> unit = RestParameter.enumParam("unit", TimeUnit.class, Property.Required);
        FakeRestRequest request = new FakeRestRequest();
        request.params().put("max_size", "1b");
        request.params().put("unit", "SECONDS");

        assertThat(request.param(size), equalTo(new ByteSizeValue(1)));
        assertThat(request.param(unit), equalTo(TimeUnit.SECONDS));

        request.params().put("unit", "not-a-unit");
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> request.param(unit));
        assertThat(e.getMessage(), containsString("as [TimeUnit]"));
    }

    public void testDeprecatedPropertyIsMetadataOnly() {
        RestParameter<TimeValue> masterTimeout = RestParameter.timeValue("master_timeout", Property.Deprecated);
        assertTrue(masterTimeout.isDeprecated());
        assertFalse(masterTimeout.isRequired());
    }

    public void testDeleteRepositoryDeclaresRequiredAndOptionalParams() {
        Map<String, RestParameter<?>> declared = new RestDeleteRepositoryAction().routes()
            .get(0)
            .parameters()
            .stream()
            .collect(Collectors.toMap(RestParameter::getKey, parameter -> parameter));

        assertTrue(declared.get("repository").isRequired());
        assertTrue(declared.get("repository").isPath());
        assertFalse(declared.get("timeout").isRequired());
        assertFalse(declared.get("timeout").isPath());
        assertTrue(declared.get("master_timeout").isDeprecated());
        assertThat(
            declared.keySet(),
            equalTo(new HashSet<>(Arrays.asList("repository", "timeout", "cluster_manager_timeout", "master_timeout")))
        );
    }
}
