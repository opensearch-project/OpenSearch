/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.action.ingestion;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionRequestValidationException;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.IndicesRequest;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.opensearch.action.ValidateActions.addValidationError;

/**
 * Operations to write to the stream of one write-enabled pull-based index. Items are the same requests {@code _bulk}
 * uses, so ids, routing, versions and pipelines work the same way; only index and delete operations are written, and
 * other items fail individually.
 */
@ExperimentalApi
public class IngestionBulkRequest extends ActionRequest implements IndicesRequest {

    /** Same default as {@code _bulk}. */
    public static final TimeValue DEFAULT_TIMEOUT = TimeValue.timeValueMinutes(1);

    private final String index;
    private final List<DocWriteRequest<?>> requests = new ArrayList<>();
    private TimeValue timeout = DEFAULT_TIMEOUT;

    /**
     * @param index the index to write to, or an alias with a write index
     */
    public IngestionBulkRequest(String index) {
        this.index = index;
    }

    public IngestionBulkRequest(StreamInput in) throws IOException {
        super(in);
        index = in.readOptionalString();
        int size = in.readVInt();
        for (int i = 0; i < size; i++) {
            requests.add(DocWriteRequest.readDocumentRequest(null, in));
        }
        timeout = in.readTimeValue();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeOptionalString(index);
        out.writeVInt(requests.size());
        for (DocWriteRequest<?> request : requests) {
            DocWriteRequest.writeDocumentRequest(out, request);
        }
        out.writeTimeValue(timeout);
    }

    /**
     * Adds an operation. Operations other than index and delete are accepted here and fail individually when the
     * request runs.
     */
    public IngestionBulkRequest add(DocWriteRequest<?> request) {
        requests.add(request);
        return this;
    }

    public String index() {
        return index;
    }

    public List<DocWriteRequest<?>> requests() {
        return Collections.unmodifiableList(requests);
    }

    public int numberOfActions() {
        return requests.size();
    }

    /** How long to wait for the stream to acknowledge the writes. */
    public IngestionBulkRequest timeout(TimeValue timeout) {
        this.timeout = timeout;
        return this;
    }

    public TimeValue timeout() {
        return timeout;
    }

    @Override
    public String[] indices() {
        return new String[] { index };
    }

    @Override
    public IndicesOptions indicesOptions() {
        return IndicesOptions.strictSingleIndexNoExpandForbidClosed();
    }

    @Override
    public ActionRequestValidationException validate() {
        ActionRequestValidationException validationException = null;
        if (index == null || index.isEmpty()) {
            validationException = addValidationError("index is missing", validationException);
        }
        if (requests.isEmpty()) {
            validationException = addValidationError("no requests added", validationException);
        }
        if (timeout.nanos() <= 0) {
            validationException = addValidationError("timeout must be positive, got [" + timeout + "]", validationException);
        }
        // the same per-item checks as _bulk
        for (DocWriteRequest<?> request : requests) {
            ActionRequestValidationException itemException = ((ActionRequest) request).validate();
            if (itemException != null) {
                validationException = addValidationError(itemException.getMessage(), validationException);
            }
        }
        return validationException;
    }

    @Override
    public String getDescription() {
        return "requests[" + requests.size() + "], index[" + index + "]";
    }
}
