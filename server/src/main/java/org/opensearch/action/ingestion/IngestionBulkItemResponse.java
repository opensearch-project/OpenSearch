/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.action.ingestion;

import org.opensearch.ExceptionsHelper;
import org.opensearch.OpenSearchException;
import org.opensearch.action.DocWriteRequest.OpType;
import org.opensearch.common.Nullable;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.common.io.stream.Writeable;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.ToXContentObject;
import org.opensearch.core.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.Locale;

/**
 * The outcome of one operation of an {@link IngestionBulkRequest}: accepted by the stream at a partition and offset,
 * dropped by a pipeline, or failed.
 */
@ExperimentalApi
public class IngestionBulkItemResponse implements Writeable, ToXContentObject {

    /** What happened to an operation that did not fail. */
    @ExperimentalApi
    public enum Result {
        /** Written to the stream; the shard reading the partition indexes it. */
        ACCEPTED,
        /** Dropped by a pipeline; nothing was written. */
        NOOP;

        public String getLowercase() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    private final OpType opType;
    private final String index;
    private final String id;
    private final Long version;
    private final Result result;
    private final Integer partition;
    private final String offset;
    private final Exception failure;

    private IngestionBulkItemResponse(
        OpType opType,
        String index,
        @Nullable String id,
        @Nullable Long version,
        @Nullable Result result,
        @Nullable Integer partition,
        @Nullable String offset,
        @Nullable Exception failure
    ) {
        this.opType = opType;
        this.index = index;
        this.id = id;
        this.version = version;
        this.result = result;
        this.partition = partition;
        this.offset = offset;
        this.failure = failure;
    }

    /** An operation the stream acknowledged at a partition and offset. */
    public static IngestionBulkItemResponse accepted(
        OpType opType,
        String index,
        String id,
        @Nullable Long version,
        int partition,
        String offset
    ) {
        return new IngestionBulkItemResponse(opType, index, id, version, Result.ACCEPTED, partition, offset, null);
    }

    /** An operation a pipeline dropped. */
    public static IngestionBulkItemResponse noop(OpType opType, String index, @Nullable String id) {
        return new IngestionBulkItemResponse(opType, index, id, null, Result.NOOP, null, null, null);
    }

    /** An operation that failed. */
    public static IngestionBulkItemResponse failed(OpType opType, String index, @Nullable String id, Exception failure) {
        return new IngestionBulkItemResponse(opType, index, id, null, null, null, null, failure);
    }

    public IngestionBulkItemResponse(StreamInput in) throws IOException {
        opType = OpType.fromId(in.readByte());
        index = in.readString();
        id = in.readOptionalString();
        version = in.readOptionalLong();
        result = in.readBoolean() ? in.readEnum(Result.class) : null;
        partition = in.readOptionalVInt();
        offset = in.readOptionalString();
        failure = in.readException();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeByte(opType.getId());
        out.writeString(index);
        out.writeOptionalString(id);
        out.writeOptionalLong(version);
        out.writeBoolean(result != null);
        if (result != null) {
            out.writeEnum(result);
        }
        out.writeOptionalVInt(partition);
        out.writeOptionalString(offset);
        out.writeException(failure);
    }

    public OpType getOpType() {
        return opType;
    }

    public String getIndex() {
        return index;
    }

    /** The document id, including ids generated for index operations without one. */
    public String getId() {
        return id;
    }

    /** The version the client sent, if any. */
    public Long getVersion() {
        return version;
    }

    /** {@code null} if the operation failed. */
    public Result getResult() {
        return result;
    }

    /** The partition the operation was written to, which the shard with the same number reads. */
    public Integer getPartition() {
        return partition;
    }

    /** The operation's position in its partition, as the stream reports it. */
    public String getOffset() {
        return offset;
    }

    public Exception getFailure() {
        return failure;
    }

    public boolean isFailed() {
        return failure != null;
    }

    public RestStatus status() {
        if (failure != null) {
            return ExceptionsHelper.status(failure);
        }
        return result == Result.ACCEPTED ? RestStatus.ACCEPTED : RestStatus.OK;
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.startObject(opType.getLowercase());
        innerToXContent(builder, params);
        builder.field("status", status().getStatus());
        builder.endObject();
        builder.endObject();
        return builder;
    }

    /** The item's fields without the operation name and status, as the single-document API returns them. */
    public XContentBuilder innerToXContent(XContentBuilder builder, Params params) throws IOException {
        builder.field("_index", index);
        if (id != null) {
            builder.field("_id", id);
        }
        if (version != null) {
            builder.field("_version", version);
        }
        if (failure != null) {
            builder.startObject("error");
            OpenSearchException.generateThrowableXContent(builder, params, failure);
            builder.endObject();
        } else {
            builder.field("result", result.getLowercase());
            if (partition != null) {
                // where the operation is in the stream, grouped so that more stream details can be added later
                builder.startObject("_ingestion");
                builder.field("partition", partition);
                builder.field("offset", offset);
                builder.endObject();
            }
        }
        return builder;
    }
}
