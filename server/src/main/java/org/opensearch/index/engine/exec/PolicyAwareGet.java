/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.engine.exec;

import org.apache.lucene.index.Term;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.index.VersionType;
import org.opensearch.index.engine.Engine;
import org.opensearch.index.security.IndexReadAccessPolicy;

import java.util.Objects;

/**
 * A get-by-id request that carries the effective {@link IndexReadAccessPolicy.Combined} of the read.
 *
 * <ul>
 *   <li>Pluggable document lookups must enforce the policy.</li>
 *   <li>Engines that read through the Lucene searcher rely on the searcher wrapper instead.</li>
 * </ul>
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public final class PolicyAwareGet extends Engine.Get {

    private final IndexReadAccessPolicy.Combined readAccessPolicy;

    public PolicyAwareGet(
        boolean realtime,
        boolean readFromTranslog,
        String id,
        Term uid,
        IndexReadAccessPolicy.Combined readAccessPolicy
    ) {
        super(realtime, readFromTranslog, id, uid);
        this.readAccessPolicy = Objects.requireNonNull(readAccessPolicy, "readAccessPolicy must not be null");
    }

    /**
     * Returns a get with the parameters of {@code get} and the read-access policy {@code readAccessPolicy}. A policy
     * already carried by {@code get} is not taken over.
     */
    public static PolicyAwareGet of(Engine.Get get, IndexReadAccessPolicy.Combined readAccessPolicy) {
        return new PolicyAwareGet(get.realtime(), get.isReadFromTranslog(), get.id(), get.uid(), readAccessPolicy).version(get.version())
            .versionType(get.versionType())
            .setIfSeqNo(get.getIfSeqNo())
            .setIfPrimaryTerm(get.getIfPrimaryTerm());
    }

    public IndexReadAccessPolicy.Combined readAccessPolicy() {
        return readAccessPolicy;
    }

    @Override
    public PolicyAwareGet version(long version) {
        super.version(version);
        return this;
    }

    @Override
    public PolicyAwareGet versionType(VersionType versionType) {
        super.versionType(versionType);
        return this;
    }

    @Override
    public PolicyAwareGet setIfSeqNo(long seqNo) {
        super.setIfSeqNo(seqNo);
        return this;
    }

    @Override
    public PolicyAwareGet setIfPrimaryTerm(long primaryTerm) {
        super.setIfPrimaryTerm(primaryTerm);
        return this;
    }
}
