/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.repositories.blobstore;

import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.core.xcontent.ToXContentFragment;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.core.xcontent.XContentParser;

import java.io.IOException;
import java.util.Objects;

import static org.opensearch.core.xcontent.XContentParserUtils.ensureExpectedToken;

/**
 * Durable record of a deleted remote-store index whose remote segment and translog data still has to be reclaimed.
 * <p>
 * The marker is written to {@code <segment-repository-base-path>/pending-remote-cleanup/<cluster-name>/<index-uuid>} before the index
 * is removed from the cluster state, and is deleted once the remote data is gone. It keeps the full index metadata so the remote paths,
 * shard count and primary terms of an index that no longer exists in the cluster can still be resolved.
 * <p>
 * Markers are grouped by cluster name, so clusters that share a segment repository keep their markers apart.
 *
 * @opensearch.internal
 */
public final class DeletedIndexMarker implements ToXContentFragment {

    /** Directory, under the segment repository base path, that holds the markers. */
    public static final String MARKER_DIRECTORY = "pending-remote-cleanup";

    // The blob name is the index UUID, so a marker is unique per index and re-writing it on a retried delete is idempotent.
    static final ChecksumBlobStoreFormat<DeletedIndexMarker> FORMAT = new ChecksumBlobStoreFormat<>(
        "deleted-index-marker",
        "%s",
        DeletedIndexMarker::fromXContent
    );

    private static final String CLUSTER_NAME = "cluster_name";
    private static final String DELETE_TIME = "delete_time";
    private static final String DELETE_TIMEOUT = "delete_timeout_millis";
    private static final String DELETE_TIME_ESTIMATED = "delete_time_estimated";
    private static final String INDEX_METADATA = "index_metadata";

    private final String clusterName;
    private final long deleteTime;
    private final long deleteTimeoutMillis;
    private final boolean deleteTimeEstimated;
    private final IndexMetadata indexMetadata;

    /**
     * @param clusterName name of the cluster the index was deleted from
     * @param deleteTime time the delete was requested, in epoch milliseconds
     * @param deleteTimeoutMillis longest time after {@code deleteTime} at which the delete can still be applied
     * @param deleteTimeEstimated whether {@code deleteTime} is an estimate rather than the time the delete was requested
     * @param indexMetadata metadata of the deleted index
     */
    public DeletedIndexMarker(
        String clusterName,
        long deleteTime,
        long deleteTimeoutMillis,
        boolean deleteTimeEstimated,
        IndexMetadata indexMetadata
    ) {
        this.clusterName = Objects.requireNonNull(clusterName);
        this.deleteTime = deleteTime;
        this.deleteTimeoutMillis = Math.max(0, deleteTimeoutMillis);
        this.deleteTimeEstimated = deleteTimeEstimated;
        this.indexMetadata = Objects.requireNonNull(indexMetadata);
    }

    public String clusterName() {
        return clusterName;
    }

    public long deleteTime() {
        return deleteTime;
    }

    /**
     * Latest time at which the delete can have been applied to the cluster state. The marker is written before the delete is submitted,
     * and the cluster state update may still be applied up to the delete timeout later. Time-based checks (grace period, pin windows)
     * must use this bound rather than {@link #deleteTime()} so that they never treat the index as deleted too early.
     */
    public long latestDeleteTime() {
        return deleteTime + deleteTimeoutMillis;
    }

    /**
     * Always {@code false} for markers written on delete. Reserved for markers written after the fact for indexes deleted before this
     * feature was enabled, whose delete time can only be estimated.
     */
    public boolean deleteTimeEstimated() {
        return deleteTimeEstimated;
    }

    public IndexMetadata indexMetadata() {
        return indexMetadata;
    }

    public String indexName() {
        return indexMetadata.getIndex().getName();
    }

    public String indexUUID() {
        return indexMetadata.getIndexUUID();
    }

    public long indexCreationTime() {
        return indexMetadata.getCreationDate();
    }

    public int shardCount() {
        return indexMetadata.getNumberOfShards();
    }

    /**
     * Highest primary term of any shard of the deleted index. Remote data written with a higher term cannot belong to the deleted index
     * and means the UUID was reused (for example by a restore), so it must not be deleted.
     */
    public long lastPrimaryTerm() {
        long term = 0;
        for (int shardId = 0; shardId < indexMetadata.getNumberOfShards(); shardId++) {
            term = Math.max(term, indexMetadata.primaryTerm(shardId));
        }
        return term;
    }

    public String segmentRepository() {
        return IndexMetadata.INDEX_REMOTE_SEGMENT_STORE_REPOSITORY_SETTING.get(indexMetadata.getSettings());
    }

    public String translogRepository() {
        return IndexMetadata.INDEX_REMOTE_TRANSLOG_REPOSITORY_SETTING.get(indexMetadata.getSettings());
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.field(CLUSTER_NAME, clusterName);
        builder.field(DELETE_TIME, deleteTime);
        builder.field(DELETE_TIMEOUT, deleteTimeoutMillis);
        builder.field(DELETE_TIME_ESTIMATED, deleteTimeEstimated);
        builder.startObject(INDEX_METADATA);
        IndexMetadata.Builder.toXContent(indexMetadata, builder, params);
        builder.endObject();
        return builder;
    }

    static DeletedIndexMarker fromXContent(XContentParser parser) throws IOException {
        if (parser.currentToken() == null) {
            parser.nextToken();
        }
        ensureExpectedToken(XContentParser.Token.START_OBJECT, parser.currentToken(), parser);
        String clusterName = null;
        Long deleteTime = null;
        long deleteTimeout = 0;
        boolean deleteTimeEstimated = false;
        IndexMetadata indexMetadata = null;
        XContentParser.Token token;
        while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
            ensureExpectedToken(XContentParser.Token.FIELD_NAME, token, parser);
            final String field = parser.currentName();
            token = parser.nextToken();
            switch (field) {
                case CLUSTER_NAME -> clusterName = parser.text();
                case DELETE_TIME -> deleteTime = parser.longValue();
                case DELETE_TIMEOUT -> deleteTimeout = parser.longValue();
                case DELETE_TIME_ESTIMATED -> deleteTimeEstimated = parser.booleanValue();
                case INDEX_METADATA -> {
                    ensureExpectedToken(XContentParser.Token.START_OBJECT, token, parser);
                    indexMetadata = IndexMetadata.fromXContent(parser);
                    ensureExpectedToken(XContentParser.Token.END_OBJECT, parser.nextToken(), parser);
                }
                // Unknown fields are skipped so that markers written by a newer version can still be read.
                default -> parser.skipChildren();
            }
        }
        if (clusterName == null || deleteTime == null || indexMetadata == null) {
            throw new IllegalArgumentException("deleted index marker is missing cluster name, delete time or index metadata");
        }
        return new DeletedIndexMarker(clusterName, deleteTime, deleteTimeout, deleteTimeEstimated, indexMetadata);
    }
}
