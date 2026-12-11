/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.common.settings.Settings;
import org.opensearch.test.OpenSearchTestCase;

public class WorkloadGroupQueueSettingsTests extends OpenSearchTestCase {

    public void testDefaults() {
        assertEquals(0, WorkloadGroupQueueSettings.SIZE_PER_BUCKET.get(Settings.EMPTY).intValue());
    }

    public void testValidateAcceptsSizePerBucket() {
        Settings queue = Settings.builder().put("size_per_bucket", 200).build();
        WorkloadGroupQueueSettings.validate(queue); // no throw
        assertEquals(200, WorkloadGroupQueueSettings.SIZE_PER_BUCKET.get(queue).intValue());
        // MAX_SIZE_PER_BUCKET itself is legal.
        Settings atMax = Settings.builder().put("size_per_bucket", WorkloadGroupQueueSettings.MAX_SIZE_PER_BUCKET).build();
        WorkloadGroupQueueSettings.validate(atMax); // no throw
        // 0 disables queueing and is legal.
        WorkloadGroupQueueSettings.validate(Settings.builder().put("size_per_bucket", 0).build()); // no throw
    }

    public void testValidateIgnoresNull() {
        WorkloadGroupQueueSettings.validate(null);
    }

    public void testValidateRejectsUnknownKey() {
        Settings queue = Settings.builder().put("bogus", 1).build();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> WorkloadGroupQueueSettings.validate(queue));
        assertEquals("Unknown queue setting: bogus", e.getMessage());
    }

    public void testValidateRejectsNegativeSizePerBucket() {
        Settings queue = Settings.builder().put("size_per_bucket", -5).build();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> WorkloadGroupQueueSettings.validate(queue));
        assertEquals("Invalid value '-5' for queue.size_per_bucket: queue.size_per_bucket must be non-negative but was -5", e.getMessage());
    }

    public void testValidateRejectsNonIntegerSizePerBucket() {
        Settings queue = Settings.builder().put("size_per_bucket", "abc").build();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> WorkloadGroupQueueSettings.validate(queue));
        assertEquals(
            "Invalid value 'abc' for queue.size_per_bucket: Failed to parse value [abc] for setting [size_per_bucket]",
            e.getMessage()
        );
    }

    public void testValidateRejectsSizePerBucketAboveMax() {
        Settings queue = Settings.builder().put("size_per_bucket", WorkloadGroupQueueSettings.MAX_SIZE_PER_BUCKET + 1).build();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> WorkloadGroupQueueSettings.validate(queue));
        assertEquals(
            "Invalid value '1001' for queue.size_per_bucket: queue.size_per_bucket must not exceed 1000 but was 1001",
            e.getMessage()
        );
    }
}
