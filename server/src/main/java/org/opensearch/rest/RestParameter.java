/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.rest;

import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.Strings;
import org.opensearch.core.common.unit.ByteSizeValue;

import java.util.Collections;
import java.util.EnumSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;

import static org.opensearch.common.unit.TimeValue.parseTimeValue;
import static org.opensearch.core.common.unit.ByteSizeValue.parseBytesSizeValue;

/**
 * A declared REST parameter. Mirrors {@link org.opensearch.common.settings.Setting}: the handler
 * declares a parameter once, and {@link RestRequest#param(RestParameter)} consumes and parses it.
 * <p>
 * An optional path segment is expressed by registering another route. A path parameter absent from
 * some of the handler's routes is declared only on the routes containing it, via {@link RestHandler.Route#parameters()}.
 * Optional parameters return their declared default or {@code null} when absent. A handler can
 * pass an action request's default to {@link RestRequest#param(RestParameter, Object)}.
 * <pre>{@code
 * static final RestParameter<String> INDEX = RestParameter.simpleString("index", Property.Path);
 * static final RestParameter<Integer> SIZE = RestParameter.intParam("size").withMin(1).withMax(1000).withDefault(100);
 * static final RestParameter<Boolean> LOCAL = RestParameter.boolParam("local");
 * static final RestParameter<TimeValue> TIMEOUT = RestParameter.timeValue("timeout");
 *
 * String index = request.param(INDEX);
 * boolean local = request.param(LOCAL, actionRequest.local());
 * TimeValue timeout = request.param(TIMEOUT, actionRequest.timeout());
 * }</pre>
 * {@link BaseRestHandler} validates all required declarations before it invokes
 * {@link BaseRestHandler#prepareRequest(RestRequest, org.opensearch.transport.client.node.NodeClient)}.
 * Routes expose their declarations from {@link RestHandler.Route#parameters()} so a coverage check can
 * diff them against the API specification without executing a request.
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public sealed class RestParameter<T> permits RestParameter.IntParameter {

    /**
     * How a parameter participates in the REST contract.
     *
     * @opensearch.experimental
     */
    @ExperimentalApi
    public enum Property {
        /**
         * The parameter must be present on each route whose declarations include it.
         */
        Required,

        /**
         * Path parameters are always required. Absence means the parameter is a query parameter.
         * Optionality of a path segment is expressed by registering more than one route.
         */
        Path,

        /**
         * The parameter is deprecated. The handler still owns consumption and the deprecation log.
         */
        Deprecated
    }

    /** A value constraint that can also be inspected without parsing a request. */
    @ExperimentalApi
    public sealed interface Constraint<T> permits IntRange, AllowedValues {
        /** Reject a supplied value that does not satisfy this constraint. */
        void validate(String key, T value);
    }

    /** Inclusive bounds for an integer parameter. */
    @ExperimentalApi
    public record IntRange(int minimum, int maximum) implements Constraint<Integer> {
        public IntRange {
            if (minimum > maximum) {
                throw new IllegalArgumentException("minimum must not exceed maximum");
            }
        }

        @Override
        public void validate(String key, Integer value) {
            if (value < minimum || value > maximum) {
                throw new IllegalArgumentException(
                    "parameter [" + key + "] must be between [" + minimum + "] and [" + maximum + "], got [" + value + "]"
                );
            }
        }
    }

    /** An immutable set of case-sensitive string choices. */
    @ExperimentalApi
    public record AllowedValues(Set<String> values) implements Constraint<String> {
        public AllowedValues {
            if (values.isEmpty()) {
                throw new IllegalArgumentException("allowed values must not be empty");
            }
            values = Collections.unmodifiableSet(new TreeSet<>(values));
        }

        @Override
        public void validate(String key, String value) {
            if (values.contains(value) == false) {
                throw new IllegalArgumentException("parameter [" + key + "] must be one of " + values + ", got [" + value + "]");
            }
        }
    }

    private final T defaultValue;
    private final String key;
    private final Constraint<T> constraint;
    private final Function<String, T> parser;
    private final Set<Property> properties;

    private RestParameter(String key, Function<String, T> parser, Property... properties) {
        this(key, parser, null, properties);
    }

    private RestParameter(String key, Function<String, T> parser, Constraint<T> constraint, Property... properties) {
        this.defaultValue = null;
        this.constraint = constraint;
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException("parameter key must not be empty");
        }
        this.key = key;
        this.parser = Objects.requireNonNull(parser, "parameter parser must not be null");
        EnumSet<Property> parsed = EnumSet.noneOf(Property.class);
        for (Property property : Objects.requireNonNull(properties, "parameter properties must not be null")) {
            parsed.add(Objects.requireNonNull(property, "parameter property must not be null"));
        }
        if (parsed.contains(Property.Path)) {
            parsed.add(Property.Required);
        }
        this.properties = Collections.unmodifiableSet(parsed);
    }

    private RestParameter(RestParameter<T> source, Constraint<T> constraint, T defaultValue) {
        this.key = source.key;
        this.parser = source.parser;
        this.properties = source.properties;
        this.constraint = constraint;
        if (defaultValue != null) {
            if (isRequired()) {
                throw new IllegalArgumentException("required parameter [" + key + "] cannot have a default");
            }
            if (constraint != null) {
                constraint.validate(key, defaultValue);
            }
        }
        this.defaultValue = copyDefault(defaultValue);
    }

    // The built-in string array parser is the only built-in parser returning a mutable value.
    @SuppressWarnings("unchecked")
    private static <T> T copyDefault(T value) {
        return value instanceof String[] array ? (T) array.clone() : value;
    }

    /** Returns a new optional declaration with a validated default. Custom parser defaults must be immutable. */
    public RestParameter<T> withDefault(T value) {
        return new RestParameter<>(this, constraint, Objects.requireNonNull(value));
    }

    /** Returns the declared default, if any. */
    public Optional<T> defaultValue() {
        return Optional.ofNullable(copyDefault(defaultValue));
    }

    /**
     * An integer declaration with independently configurable inclusive bounds.
     *
     * @opensearch.experimental
     */
    @ExperimentalApi
    public static final class IntParameter extends RestParameter<Integer> {
        private IntParameter(String key) {
            super(key, raw -> RestRequest.parseIntParam(key, raw));
        }

        private IntParameter(IntParameter source, IntRange range, Integer defaultValue) {
            super(source, range, defaultValue);
        }

        private IntRange range() {
            return (IntRange) super.constraint;
        }

        /** Returns a declaration with the given inclusive lower bound. */
        public IntParameter withMin(int minimum) {
            return new IntParameter(
                this,
                new IntRange(minimum, range() == null ? Integer.MAX_VALUE : range().maximum()),
                super.defaultValue
            );
        }

        /** Returns a declaration with the given inclusive upper bound. */
        public IntParameter withMax(int maximum) {
            return new IntParameter(
                this,
                new IntRange(range() == null ? Integer.MIN_VALUE : range().minimum(), maximum),
                super.defaultValue
            );
        }

        @Override
        public IntParameter withDefault(Integer value) {
            return new IntParameter(this, range(), Objects.requireNonNull(value));
        }
    }

    /**
     * A string parameter.
     */
    public static RestParameter<String> simpleString(String key, Property... properties) {
        return new RestParameter<>(key, Function.identity(), properties);
    }

    /** A string parameter accepting only the given case-sensitive values. */
    public static RestParameter<String> stringParam(String key, Set<String> allowedValues, Property... properties) {
        return new RestParameter<>(key, Function.identity(), new AllowedValues(allowedValues), properties);
    }

    /**
     * A boolean parameter. An empty value means {@code true}, matching
     * {@link RestRequest#paramAsBoolean(String, boolean)}.
     */
    public static RestParameter<Boolean> boolParam(String key, Property... properties) {
        return new RestParameter<>(key, RestRequest::parseBooleanParam, properties);
    }

    /** An optional integer parameter with fluent bounds. */
    public static IntParameter intParam(String key) {
        return new IntParameter(key);
    }

    /**
     * An integer parameter.
     */
    public static RestParameter<Integer> intParam(String key, Property... properties) {
        return new RestParameter<>(key, raw -> RestRequest.parseIntParam(key, raw), properties);
    }

    /** An integer parameter with inclusive bounds. */
    public static RestParameter<Integer> intParam(String key, int minimum, int maximum, Property... properties) {
        return new RestParameter<>(key, raw -> RestRequest.parseIntParam(key, raw), new IntRange(minimum, maximum), properties);
    }

    /**
     * A long parameter.
     */
    public static RestParameter<Long> longParam(String key, Property... properties) {
        return new RestParameter<>(key, raw -> RestRequest.parseLongParam(key, raw), properties);
    }

    /**
     * A float parameter.
     */
    public static RestParameter<Float> floatParam(String key, Property... properties) {
        return new RestParameter<>(key, raw -> RestRequest.parseFloatParam(key, raw), properties);
    }

    /**
     * A time parameter.
     */
    public static RestParameter<TimeValue> timeValue(String key, Property... properties) {
        return new RestParameter<>(key, raw -> parseTimeValue(raw, key), properties);
    }

    /**
     * A byte-size parameter.
     */
    public static RestParameter<ByteSizeValue> byteSize(String key, Property... properties) {
        return new RestParameter<>(key, raw -> parseBytesSizeValue(raw, key), properties);
    }

    /**
     * A comma-separated string array. Without {@link Property#Required}, a missing value returns
     * {@code null}.
     */
    public static RestParameter<String[]> stringArray(String key, Property... properties) {
        return new RestParameter<>(key, Strings::splitStringByCommaToArray, properties);
    }

    /**
     * An enum parameter parsed with {@link Enum#valueOf(Class, String)}.
     */
    public static <E extends Enum<E>> RestParameter<E> enumParam(String key, Class<E> clazz, Property... properties) {
        Objects.requireNonNull(clazz, "enum class must not be null");
        return new RestParameter<>(key, raw -> parseEnum(key, clazz, raw), properties);
    }

    /**
     * A parameter with a caller-supplied parser.
     */
    public static <T> RestParameter<T> param(String key, Function<String, T> parser, Property... properties) {
        return new RestParameter<>(key, parser, properties);
    }

    /**
     * Consumes and parses this parameter. Constraints apply to the effective value, including a non-null default.
     * Requiredness is validated in bulk by {@link BaseRestHandler}.
     *
     * @throws IllegalArgumentException if the value cannot be parsed
     */
    T get(RestRequest request, T defaultValue) {
        String raw = request.param(key);
        T value = raw == null ? null : parser.apply(raw);
        if (value == null) {
            value = defaultValue == null ? copyDefault(this.defaultValue) : defaultValue;
        }
        if (constraint != null && value != null) {
            constraint.validate(key, value);
        }
        return value;
    }

    /** Returns the declared value constraint, if any. */
    public Optional<Constraint<T>> constraint() {
        return Optional.ofNullable(constraint);
    }

    public String getKey() {
        return key;
    }

    public boolean isRequired() {
        return hasProperty(Property.Required);
    }

    public boolean isPath() {
        return hasProperty(Property.Path);
    }

    public boolean isDeprecated() {
        return hasProperty(Property.Deprecated);
    }

    public boolean hasProperty(Property property) {
        return properties.contains(property);
    }

    public Set<Property> properties() {
        return properties;
    }

    private static <E extends Enum<E>> E parseEnum(String key, Class<E> clazz, String raw) {
        try {
            return Enum.valueOf(clazz, raw);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                "failed to parse parameter [" + key + "] with value [" + raw + "] as [" + clazz.getSimpleName() + "]",
                e
            );
        }
    }

    @Override
    public String toString() {
        return "RestParameter{key=" + key + ", properties=" + properties + "}";
    }
}
