/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.engine.exec;

import org.opensearch.common.Nullable;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.xcontent.DeprecationHandler;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.index.security.IndexReadAccessPolicy;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Removes the fields that a {@link IndexReadAccessPolicy.FieldLevel.Rule} hides from a document source. The source is
 * copied token by token from a streaming parser to a builder of the same content type, without building a map.
 *
 * <ul>
 *   <li>Each value is checked with its fully qualified field name. Keys may be dotted, as in sources reconstructed from
 *       columns of object leaves, or nested.</li>
 *   <li>The elements of an array have the field name of the array.</li>
 *   <li>An object or array is only written once it contains an allowed value. Objects and arrays without allowed values,
 *       including empty ones, are removed.</li>
 * </ul>
 *
 * @opensearch.internal
 */
final class FieldLevelSourceFilter {

    private final XContentParser parser;
    private final XContentBuilder builder;
    private final IndexReadAccessPolicy.FieldLevel.Rule rule;
    /** The open objects and arrays that are not written yet, outermost first. */
    private final Deque<Container> unwritten = new ArrayDeque<>();

    private FieldLevelSourceFilter(XContentParser parser, XContentBuilder builder, IndexReadAccessPolicy.FieldLevel.Rule rule) {
        this.parser = parser;
        this.builder = builder;
        this.rule = rule;
    }

    /** Returns {@code source} without the fields that {@code rule} hides. */
    static BytesReference filter(BytesReference source, IndexReadAccessPolicy.FieldLevel.Rule rule) throws IOException {
        try (
            XContentParser parser = XContentHelper.createParser(
                NamedXContentRegistry.EMPTY,
                DeprecationHandler.THROW_UNSUPPORTED_OPERATION,
                source
            );
            XContentBuilder builder = MediaTypeRegistry.contentBuilder(parser.contentType())
        ) {
            if (parser.nextToken() != XContentParser.Token.START_OBJECT) {
                throw new IllegalArgumentException("The source must be an object, but starts with [" + parser.currentToken() + "]");
            }
            builder.startObject();
            new FieldLevelSourceFilter(parser, builder, rule).copyObjectFields(null);
            builder.endObject();
            return BytesReference.bytes(builder);
        }
    }

    /**
     * Copies the allowed fields of the current object, up to and including its end.
     *
     * @param path the fully qualified field name of the object, or {@code null} for the root
     */
    private void copyObjectFields(@Nullable String path) throws IOException {
        while (parser.nextToken() == XContentParser.Token.FIELD_NAME) {
            String name = parser.currentName();
            parser.nextToken();
            copyValue(path == null ? name : path + "." + name, name);
        }
    }

    /**
     * Copies the current value of {@code field} if it is allowed, or its allowed parts if it is an object or array.
     *
     * @param name the key of the value, or {@code null} for an array element
     */
    private void copyValue(String field, @Nullable String name) throws IOException {
        switch (parser.currentToken()) {
            case START_OBJECT -> {
                Container container = new Container(name, true);
                unwritten.addLast(container);
                copyObjectFields(field);
                close(container);
            }
            case START_ARRAY -> {
                Container container = new Container(name, false);
                unwritten.addLast(container);
                while (parser.nextToken() != XContentParser.Token.END_ARRAY) {
                    copyValue(field, null);
                }
                close(container);
            }
            default -> {
                if (rule.isFieldAllowed(field)) {
                    writeUnwrittenContainers();
                    if (name != null) {
                        builder.field(name);
                    }
                    builder.copyCurrentStructure(parser);
                }
            }
        }
    }

    private void writeUnwrittenContainers() throws IOException {
        for (Container container : unwritten) {
            if (container.name() != null) {
                builder.field(container.name());
            }
            if (container.object()) {
                builder.startObject();
            } else {
                builder.startArray();
            }
        }
        unwritten.clear();
    }

    /** Ends {@code container}, which is not written at all if it contains no allowed value. */
    private void close(Container container) throws IOException {
        if (unwritten.peekLast() == container) {
            unwritten.removeLast();
        } else if (container.object()) {
            builder.endObject();
        } else {
            builder.endArray();
        }
    }

    /**
     * An open object or array.
     *
     * @param name the key of the container, or {@code null} for an array element
     */
    private record Container(@Nullable String name, boolean object) {
    }
}
