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

package org.opensearch.ingest.common;

import org.opensearch.ingest.AbstractProcessor;
import org.opensearch.ingest.ConfigurationUtils;
import org.opensearch.ingest.IngestDocument;
import org.opensearch.ingest.Processor;

import java.util.List;
import java.util.Map;

public final class DotExpanderProcessor extends AbstractProcessor {

    static final String TYPE = "dot_expander";
    private static final String ALL_FIELDS = "*";

    private final String path;
    private final String field;

    DotExpanderProcessor(String tag, String description, String path, String field) {
        super(tag, description);
        this.path = path;
        this.field = field;
    }

    @Override
    @SuppressWarnings("unchecked")
    public IngestDocument execute(IngestDocument ingestDocument) throws Exception {
        Map<String, Object> map = path == null ? ingestDocument.getSourceAndMetadata() : ingestDocument.getFieldValue(path, Map.class);
        if (ALL_FIELDS.equals(field)) {
            // Snapshot keys before modifying the map and expand parents before their children.
            List<String> fields = map.keySet().stream().filter(key -> fieldValidationError(key) == null).sorted().toList();
            for (String key : fields) {
                expandField(ingestDocument, map, key);
            }
        } else {
            expandField(ingestDocument, map, field);
        }
        return ingestDocument;
    }

    private void expandField(IngestDocument ingestDocument, Map<String, Object> map, String field) {
        String path = this.path == null ? field : this.path + "." + field;
        if (map.containsKey(field)) {
            if (ingestDocument.hasField(path)) {
                Object value = map.remove(field);
                ingestDocument.appendFieldValue(path, value);
            } else {
                // check whether we actually can expand the field in question into an object field.
                // part of the path may already exist and if part of it would be a value field (string, integer etc.)
                // then we can't override it with an object field and we should fail with a good reason.
                // IngestDocument#setFieldValue(...) would fail too, but the error isn't very understandable
                for (int index = path.indexOf('.'); index != -1; index = path.indexOf('.', index + 1)) {
                    String partialPath = path.substring(0, index);
                    if (ingestDocument.hasField(partialPath)) {
                        Object val = ingestDocument.getFieldValue(partialPath, Object.class);
                        if ((val instanceof Map) == false) {
                            throw new IllegalArgumentException(
                                "cannot expend [" + path + "], because [" + partialPath + "] is not an object field, but a value field"
                            );
                        }
                    } else {
                        break;
                    }
                }
                Object value = map.remove(field);
                ingestDocument.setFieldValue(path, value);
            }
        }
    }

    private static String fieldValidationError(String field) {
        if (field.contains(".") == false) {
            return "field does not contain a dot";
        }
        if (field.startsWith(".") || field.endsWith(".")) {
            return "Field can't start or end with a dot";
        }
        if (field.contains("..")) {
            return "No space between dots";
        }
        return null;
    }

    @Override
    public String getType() {
        return TYPE;
    }

    String getPath() {
        return path;
    }

    String getField() {
        return field;
    }

    public static final class Factory implements Processor.Factory {

        @Override
        public Processor create(
            Map<String, Processor.Factory> processorFactories,
            String tag,
            String description,
            Map<String, Object> config
        ) throws Exception {
            String field = ConfigurationUtils.readStringProperty(TYPE, tag, config, "field");
            String error = ALL_FIELDS.equals(field) ? null : fieldValidationError(field);
            if (error != null) {
                throw ConfigurationUtils.newConfigurationException(TYPE, tag, "field", error);
            }

            String path = ConfigurationUtils.readOptionalStringProperty(TYPE, tag, config, "path");
            return new DotExpanderProcessor(tag, null, path, field);
        }
    }
}
