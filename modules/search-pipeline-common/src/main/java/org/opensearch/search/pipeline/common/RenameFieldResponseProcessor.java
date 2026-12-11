/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.pipeline.common;

import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.common.collect.Tuple;
import org.opensearch.common.document.DocumentField;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.xcontent.MediaType;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.ingest.ConfigurationUtils;
import org.opensearch.search.SearchHit;
import org.opensearch.search.pipeline.AbstractProcessor;
import org.opensearch.search.pipeline.Processor;
import org.opensearch.search.pipeline.SearchRequestProcessor;
import org.opensearch.search.pipeline.SearchResponseProcessor;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * This is a {@link SearchRequestProcessor} that renames a field before returning the search response
 */
public class RenameFieldResponseProcessor extends AbstractProcessor implements SearchResponseProcessor {

    private static final Object NOT_FOUND = new Object();

    private final String oldField;
    private final String newField;
    private final boolean ignoreMissing;

    /**
     * Key to reference this processor type from a search pipeline.
     */
    public static final String TYPE = "rename_field";

    /**
     * Constructor that takes a target field to rename and the new name
     *
     * @param tag            processor tag
     * @param description    processor description
     * @param ignoreFailure  option to ignore failure
     * @param oldField       name of field to be renamed
     * @param newField       name of field that will replace the old field
     * @param ignoreMissing if true, do not throw error if oldField does not exist within search response
     */
    public RenameFieldResponseProcessor(
        String tag,
        String description,
        boolean ignoreFailure,
        String oldField,
        String newField,
        boolean ignoreMissing
    ) {
        super(tag, description, ignoreFailure);
        this.oldField = oldField;
        this.newField = newField;
        this.ignoreMissing = ignoreMissing;
    }

    @Override
    public String getType() {
        return TYPE;
    }

    /**
     * Getter function for oldField
     * @return oldField
     */
    public String getOldField() {
        return oldField;
    }

    /**
     * Getter function for newField
     * @return newField
     */
    public String getNewField() {
        return newField;
    }

    /**
     * Getter function for ignoreMissing
     * @return ignoreMissing
     */
    public boolean isIgnoreMissing() {
        return ignoreMissing;
    }

    @Override
    public SearchResponse processResponse(SearchRequest request, SearchResponse response) throws Exception {
        boolean foundField = false;

        SearchHit[] hits = response.getHits().getHits();
        for (SearchHit hit : hits) {
            Map<String, DocumentField> fields = hit.getFields();
            if (fields.containsKey(oldField)) {
                foundField = true;
                DocumentField old = hit.removeDocumentField(oldField);
                DocumentField newDocField = new DocumentField(newField, old.getValues());
                hit.setDocumentField(newField, newDocField);
            }

            if (hit.hasSource()) {
                BytesReference sourceRef = hit.getSourceRef();
                Tuple<? extends MediaType, Map<String, Object>> typeAndSourceMap = XContentHelper.convertToMap(
                    sourceRef,
                    false,
                    (MediaType) null
                );

                Map<String, Object> sourceAsMap = typeAndSourceMap.v2();
                if (renameFieldInMap(sourceAsMap, oldField, newField)) {
                    foundField = true;

                    XContentBuilder builder = XContentBuilder.builder(typeAndSourceMap.v1().xContent());
                    builder.map(sourceAsMap);
                    hit.sourceRef(BytesReference.bytes(builder));
                }
            }

            if (!foundField && !ignoreMissing) {
                throw new IllegalArgumentException("Document with id " + hit.getId() + " is missing field " + oldField);
            }
        }

        return response;
    }

    @SuppressWarnings("unchecked")
    private boolean renameFieldInMap(Map<String, Object> map, String sourcePath, String targetPath) {
        if (map.containsKey(sourcePath)) {
            if (sourcePath.equals(targetPath)) {
                return true;
            }
            Object val = map.remove(sourcePath);
            setFieldValue(map, targetPath, val);
            return true;
        }

        int sourceDot = sourcePath.indexOf('.');
        if (sourceDot < 0) {
            return false;
        }

        int targetDot = targetPath.indexOf('.');
        if (targetDot > 0) {
            String sourceHead = sourcePath.substring(0, sourceDot);
            String targetHead = targetPath.substring(0, targetDot);
            if (sourceHead.equals(targetHead)) {
                Object child = map.get(sourceHead);
                String sourceTail = sourcePath.substring(sourceDot + 1);
                String targetTail = targetPath.substring(targetDot + 1);
                if (child instanceof Map<?, ?>) {
                    return renameFieldInMap((Map<String, Object>) child, sourceTail, targetTail);
                }
                if (child instanceof List<?>) {
                    return renameFieldInList((List<Object>) child, sourceTail, targetTail);
                }
                return false;
            }
        }

        Object extracted = extractAndRemove(map, sourcePath);
        if (extracted == NOT_FOUND) {
            return false;
        }
        setFieldValue(map, targetPath, extracted);
        return true;
    }

    @SuppressWarnings("unchecked")
    private boolean renameFieldInList(List<Object> list, String sourcePath, String targetPath) {
        int sourceDot = sourcePath.indexOf('.');
        int targetDot = targetPath.indexOf('.');
        if (sourceDot > 0 && targetDot > 0) {
            String sourceHead = sourcePath.substring(0, sourceDot);
            String targetHead = targetPath.substring(0, targetDot);
            int sourceIndex = parseIndex(sourceHead, list.size());
            int targetIndex = parseIndex(targetHead, list.size());
            if (sourceIndex >= 0 || targetIndex >= 0) {
                if (sourceIndex < 0 || targetIndex < 0) {
                    return false;
                }
                String sourceTail = sourcePath.substring(sourceDot + 1);
                String targetTail = targetPath.substring(targetDot + 1);
                if (sourceIndex == targetIndex) {
                    Object elem = list.get(sourceIndex);
                    if (elem instanceof Map<?, ?>) {
                        return renameFieldInMap((Map<String, Object>) elem, sourceTail, targetTail);
                    }
                    if (elem instanceof List<?>) {
                        return renameFieldInList((List<Object>) elem, sourceTail, targetTail);
                    }
                    return false;
                }
                Object targetElem = list.get(targetIndex);
                if (targetElem instanceof Map<?, ?> == false) {
                    throw new IllegalArgumentException(
                        "Cannot set target field [" + newField + "]: element at index [" + targetIndex + "] is not an object"
                    );
                }
                Object extracted = extractAndRemove(list.get(sourceIndex), sourceTail);
                if (extracted == NOT_FOUND) {
                    return false;
                }
                setFieldValue((Map<String, Object>) targetElem, targetTail, extracted);
                return true;
            }
        }

        boolean renamedAny = false;
        for (Object elem : list) {
            if (elem instanceof Map<?, ?>) {
                if (renameFieldInMap((Map<String, Object>) elem, sourcePath, targetPath)) {
                    renamedAny = true;
                }
            } else if (elem instanceof List<?>) {
                if (renameFieldInList((List<Object>) elem, sourcePath, targetPath)) {
                    renamedAny = true;
                }
            }
        }
        return renamedAny;
    }

    @SuppressWarnings("unchecked")
    private Object extractAndRemove(Object current, String path) {
        if (current instanceof Map<?, ?>) {
            Map<String, Object> map = (Map<String, Object>) current;
            if (map.containsKey(path)) {
                return map.remove(path);
            }
            int dot = path.indexOf('.');
            if (dot < 0) {
                return NOT_FOUND;
            }
            String head = path.substring(0, dot);
            if (map.containsKey(head) == false) {
                return NOT_FOUND;
            }
            return extractAndRemove(map.get(head), path.substring(dot + 1));
        }

        if (current instanceof List<?>) {
            List<Object> list = (List<Object>) current;
            int dot = path.indexOf('.');
            String head = dot < 0 ? path : path.substring(0, dot);
            int index = parseIndex(head, list.size());
            if (index >= 0) {
                if (dot < 0) {
                    return list.remove(index);
                }
                return extractAndRemove(list.get(index), path.substring(dot + 1));
            }

            List<Object> collected = new ArrayList<>();
            boolean found = false;
            for (Object elem : list) {
                Object val = extractAndRemove(elem, path);
                if (val != NOT_FOUND) {
                    found = true;
                    collected.add(val);
                }
            }
            return found ? collected : NOT_FOUND;
        }

        return NOT_FOUND;
    }

    @SuppressWarnings("unchecked")
    private void setFieldValue(Map<String, Object> map, String targetPath, Object value) {
        int dot = targetPath.indexOf('.');
        if (dot < 0) {
            map.put(targetPath, value);
            return;
        }
        String head = targetPath.substring(0, dot);
        String tail = targetPath.substring(dot + 1);
        Object existing = map.get(head);
        Map<String, Object> child;
        if (existing == null) {
            child = new LinkedHashMap<>();
            map.put(head, child);
        } else if (existing instanceof Map<?, ?>) {
            child = (Map<String, Object>) existing;
        } else {
            throw new IllegalArgumentException(
                "Cannot set target field [" + newField + "]: intermediate field [" + head + "] is not an object"
            );
        }
        setFieldValue(child, tail, value);
    }

    private static int parseIndex(String segment, int size) {
        if (segment.isEmpty()) {
            return -1;
        }
        for (int i = 0; i < segment.length(); i++) {
            char c = segment.charAt(i);
            if (c < '0' || c > '9') {
                return -1;
            }
        }
        try {
            int index = Integer.parseInt(segment);
            return index >= 0 && index < size ? index : -1;
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    /**
     * This is a factor that creates the RenameResponseProcessor
     */
    public static final class Factory implements Processor.Factory<SearchResponseProcessor> {

        /**
         * Constructor for factory
         */
        Factory() {}

        @Override
        public RenameFieldResponseProcessor create(
            Map<String, Processor.Factory<SearchResponseProcessor>> processorFactories,
            String tag,
            String description,
            boolean ignoreFailure,
            Map<String, Object> config,
            PipelineContext pipelineContext
        ) throws Exception {
            String oldField = ConfigurationUtils.readStringProperty(TYPE, tag, config, "field");
            String newField = ConfigurationUtils.readStringProperty(TYPE, tag, config, "target_field");
            boolean ignoreMissing = ConfigurationUtils.readBooleanProperty(TYPE, tag, config, "ignore_missing", false);
            return new RenameFieldResponseProcessor(tag, description, ignoreFailure, oldField, newField, ignoreMissing);
        }
    }
}
