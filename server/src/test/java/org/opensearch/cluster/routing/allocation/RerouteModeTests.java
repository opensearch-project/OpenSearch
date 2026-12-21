/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation;

import org.opensearch.test.OpenSearchTestCase;

import static org.opensearch.cluster.routing.allocation.RerouteMode.ALLOCATE_AND_MOVE;
import static org.opensearch.cluster.routing.allocation.RerouteMode.ALLOCATE_UNASSIGNED;
import static org.opensearch.cluster.routing.allocation.RerouteMode.FULL;
import static org.opensearch.cluster.routing.allocation.RerouteMode.MOVE_AND_BALANCE;

public class RerouteModeTests extends OpenSearchTestCase {

    public void testPhaseSelection() {
        assertPhases(ALLOCATE_UNASSIGNED, true, false, false);
        assertPhases(ALLOCATE_AND_MOVE, true, true, false);
        assertPhases(MOVE_AND_BALANCE, false, true, true);
        assertPhases(FULL, true, true, true);
    }

    public void testMergeReturnsLeastModeContainingBothInputs() {
        assertSame(ALLOCATE_UNASSIGNED, RerouteMode.merge(ALLOCATE_UNASSIGNED, ALLOCATE_UNASSIGNED));
        assertSame(ALLOCATE_AND_MOVE, RerouteMode.merge(ALLOCATE_UNASSIGNED, ALLOCATE_AND_MOVE));
        assertSame(FULL, RerouteMode.merge(ALLOCATE_UNASSIGNED, MOVE_AND_BALANCE));
        assertSame(FULL, RerouteMode.merge(ALLOCATE_UNASSIGNED, FULL));
        assertSame(ALLOCATE_AND_MOVE, RerouteMode.merge(ALLOCATE_AND_MOVE, ALLOCATE_UNASSIGNED));
        assertSame(ALLOCATE_AND_MOVE, RerouteMode.merge(ALLOCATE_AND_MOVE, ALLOCATE_AND_MOVE));
        assertSame(FULL, RerouteMode.merge(ALLOCATE_AND_MOVE, MOVE_AND_BALANCE));
        assertSame(FULL, RerouteMode.merge(ALLOCATE_AND_MOVE, FULL));
        assertSame(FULL, RerouteMode.merge(MOVE_AND_BALANCE, ALLOCATE_UNASSIGNED));
        assertSame(FULL, RerouteMode.merge(MOVE_AND_BALANCE, ALLOCATE_AND_MOVE));
        assertSame(MOVE_AND_BALANCE, RerouteMode.merge(MOVE_AND_BALANCE, MOVE_AND_BALANCE));
        assertSame(FULL, RerouteMode.merge(MOVE_AND_BALANCE, FULL));
        assertSame(FULL, RerouteMode.merge(FULL, ALLOCATE_UNASSIGNED));
        assertSame(FULL, RerouteMode.merge(FULL, ALLOCATE_AND_MOVE));
        assertSame(FULL, RerouteMode.merge(FULL, MOVE_AND_BALANCE));
        assertSame(FULL, RerouteMode.merge(FULL, FULL));
    }

    private void assertPhases(RerouteMode mode, boolean allocateUnassigned, boolean moveShards, boolean balance) {
        assertEquals(allocateUnassigned, mode.allocatesUnassigned());
        assertEquals(moveShards, mode.movesShards());
        assertEquals(balance, mode.balances());
    }
}
