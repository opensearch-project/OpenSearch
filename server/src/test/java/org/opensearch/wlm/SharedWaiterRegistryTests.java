/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.Version;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodeRole;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.wlm.SharedWaiterRegistry.PendingGrant;
import org.opensearch.wlm.SharedWaiterRegistry.PickedWaiter;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;

public class SharedWaiterRegistryTests extends OpenSearchTestCase {

    private DiscoveryNode localNode;
    private SharedWaiterRegistry registry;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        localNode = node("local");
        registry = new SharedWaiterRegistry(() -> localNode);
    }

    public void testAddWaiterReportsTheFirstWaiterAndKeepsItsPlace() {
        final DiscoveryNode head = node("head");
        final DiscoveryNode next = node("next");
        assertTrue("the bucket had no waiter", registry.addWaiter("b", head));
        assertFalse(registry.addWaiter("b", next));
        assertFalse("adding again is not a first registration", registry.addWaiter("b", head));
        assertEquals(2, registry.waiterCount("b"));
        assertEquals("adding again keeps the waiter's place in the rotation", head, registry.pickEligibleWaiter("b").coordinator());

        registry.removeWaiter("b", head);
        registry.removeWaiter("b", next);
        assertFalse("an entry exists only while the bucket has a waiter", registry.hasWaiters("b"));
        assertEquals(Set.of(), registry.bucketKeys());
    }

    public void testPickInstallsOneMarkerPerRemoteWaiterAndFollowsTheRotation() {
        final DiscoveryNode remote = node("remote");
        registry.addWaiter("b", remote);
        registry.addWaiter("b", localNode);

        final PickedWaiter first = registry.pickEligibleWaiter("b");
        assertEquals(remote, first.coordinator());
        assertNotNull("picking a remote waiter installs its pending grant", first.marker());
        assertTrue(registry.hasPendingGrant("b", remote.getEphemeralId()));
        final PickedWaiter second = registry.pickEligibleWaiter("b");
        assertEquals("a remote waiter with a pending grant is skipped", localNode, second.coordinator());
        assertNull("the local waiter needs no marker", second.marker());
        assertEquals("and stays eligible", localNode, registry.pickEligibleWaiter("b").coordinator());
        assertEquals(1, registry.pendingGrantCount("b"));

        assertTrue(registry.clearPendingGrant(first.marker()));
        assertFalse("a marker is removed once", registry.clearPendingGrant(first.marker()));
        assertFalse(registry.clearPendingGrant(null));
        registry.rotateToTail("b", remote);
        assertEquals("the rotated waiter goes after the others", localNode, registry.pickEligibleWaiter("b").coordinator());
        registry.rotateToTail("b", localNode);
        assertEquals(remote, registry.pickEligibleWaiter("b").coordinator());
    }

    public void testUnusedGrantDeregistersItsWaiterUnlessItRegisteredAgain() {
        final DiscoveryNode remote = node("remote");
        registry.addWaiter("b", remote);
        registry.resolveUnusedGrant(registry.pickEligibleWaiter("b").marker());
        assertEquals("a grant that admitted nothing deregisters its waiter", 0, registry.waiterCount("b"));
        assertEquals(0, registry.pendingGrantCount("b"));

        registry.addWaiter("b", remote);
        final PendingGrant inFlight = registry.pickEligibleWaiter("b").marker();
        registry.addWaiter("b", remote);
        registry.resolveUnusedGrant(inFlight);
        assertEquals("a waiter that registered again while its grant was in flight stays", 1, registry.waiterCount("b"));
        assertEquals(0, registry.pendingGrantCount("b"));

        registry.resolveUnusedGrant(inFlight);
        registry.resolveUnusedGrant(null);
        assertEquals("a resolved marker, or none, changes nothing", 1, registry.waiterCount("b"));
    }

    public void testAMarkerFromAnEarlierTenureResolvesNothing() {
        final DiscoveryNode remote = node("remote");
        registry.addWaiter("b", remote);
        final PendingGrant stale = registry.pickEligibleWaiter("b").marker();
        registry.addWaiter("kept", remote);
        registry.pickEligibleWaiter("kept");

        registry.removeLostBuckets("b"::equals);
        assertFalse(registry.hasWaiters("b"));
        assertEquals("a lost bucket's pending grants go with its waiters", 0, registry.pendingGrantCount("b"));
        assertEquals("other buckets keep both", 1, registry.waiterCount("kept"));
        assertEquals(1, registry.pendingGrantCount("kept"));

        // The bucket maps back here, and the coordinator registers and is offered a grant again.
        registry.addWaiter("b", remote);
        final PendingGrant current = registry.pickEligibleWaiter("b").marker();
        registry.resolveUnusedGrant(stale);
        assertFalse(registry.clearPendingGrant(stale));
        assertEquals("the earlier tenure's callback keeps the new registration", 1, registry.waiterCount("b"));
        assertTrue("and the new marker", registry.clearPendingGrant(current));
    }

    public void testWaiterOnlyCleanupsKeepPendingGrants() {
        final DiscoveryNode departed = node("departed");
        final DiscoveryNode staying = node("staying");
        final DiscoveryNode remote = node("remote");
        final List<String> buckets = List.of("purged", "dropped", "tier-lost");
        registry.addWaiter("purged", departed);
        registry.addWaiter("purged", staying);
        registry.addWaiter("dropped", remote);
        registry.addWaiter("tier-lost", remote);
        final List<PendingGrant> markers = new ArrayList<>();
        for (String bucket : buckets) {
            markers.add(registry.pickEligibleWaiter(bucket).marker());
        }

        registry.removeCoordinators(Set.of(departed.getEphemeralId()));
        assertEquals("only the departed coordinator is purged", 1, registry.waiterCount("purged"));
        registry.removeBucket("dropped");
        registry.removeBucketIf("tier-lost", bucket -> false);
        assertEquals("a condition that does not hold keeps the waiters", 1, registry.waiterCount("tier-lost"));
        registry.removeBucketIf("tier-lost", bucket -> true);
        assertEquals(Set.of("purged"), registry.bucketKeys());
        assertTrue(registry.hasPendingGrant("purged", departed.getEphemeralId()));
        assertTrue(registry.hasPendingGrant("dropped", remote.getEphemeralId()));
        assertTrue(registry.hasPendingGrant("tier-lost", remote.getEphemeralId()));

        // Each GRANT's callback then resolves its own marker, and recreates no entry.
        markers.forEach(registry::resolveUnusedGrant);
        assertEquals(Set.of("purged"), registry.bucketKeys());
        assertEquals(1, registry.waiterCount("purged"));
        for (String bucket : buckets) {
            assertEquals(bucket, 0, registry.pendingGrantCount(bucket));
        }
    }

    private static DiscoveryNode node(String id) {
        return new DiscoveryNode(
            id,
            id,
            buildNewFakeTransportAddress(),
            Collections.emptyMap(),
            Set.of(DiscoveryNodeRole.DATA_ROLE),
            Version.CURRENT
        );
    }
}
