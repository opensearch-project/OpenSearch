/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation;

/**
 * Selects the phases executed by a routing allocation pass.
 *
 * @opensearch.internal
 */
public enum RerouteMode {
    /** Allocate currently-unassigned shards without moving assigned shards. */
    ALLOCATE_UNASSIGNED(true, false, false),

    /** Allocate unassigned shards and move shards that cannot remain on their current node. */
    ALLOCATE_AND_MOVE(true, true, false),

    /** Move assigned shards and rebalance them without running existing-shard allocation. */
    MOVE_AND_BALANCE(false, true, true),

    /** Execute all allocation, movement, and rebalance phases. */
    FULL(true, true, true);

    private final boolean allocateUnassigned;
    private final boolean moveShards;
    private final boolean balance;

    RerouteMode(boolean allocateUnassigned, boolean moveShards, boolean balance) {
        this.allocateUnassigned = allocateUnassigned;
        this.moveShards = moveShards;
        this.balance = balance;
    }

    public boolean allocatesUnassigned() {
        return allocateUnassigned;
    }

    public boolean movesShards() {
        return moveShards;
    }

    public boolean balances() {
        return balance;
    }

    /**
     * Returns the least expensive mode that contains every phase requested by both inputs.
     */
    public static RerouteMode merge(RerouteMode first, RerouteMode second) {
        final boolean allocateUnassigned = first.allocatesUnassigned() || second.allocatesUnassigned();
        final boolean moveShards = first.movesShards() || second.movesShards();
        final boolean balance = first.balances() || second.balances();
        if (balance) {
            return allocateUnassigned ? FULL : MOVE_AND_BALANCE;
        }
        return moveShards ? ALLOCATE_AND_MOVE : ALLOCATE_UNASSIGNED;
    }
}
