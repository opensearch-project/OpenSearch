/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.metadata;

import org.opensearch.common.UUIDs;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.Writeable;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.test.AbstractSerializingTestCase;
import org.opensearch.test.VersionUtils;
import org.opensearch.wlm.MutableWorkloadGroupFragment;
import org.opensearch.wlm.MutableWorkloadGroupFragment.ResiliencyMode;
import org.opensearch.wlm.ResourceType;
import org.opensearch.wlm.WorkloadGroupQueueSettings;
import org.opensearch.wlm.WorkloadGroupThrottleSettings;
import org.joda.time.Instant;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public class WorkloadGroupTests extends AbstractSerializingTestCase<WorkloadGroup> {

    private static final List<ResiliencyMode> allowedModes = List.of(ResiliencyMode.SOFT, ResiliencyMode.ENFORCED, ResiliencyMode.MONITOR);
    public static final Settings TEST_WLM_SEARCH_SETTINGS = Settings.builder().put("search.default_search_timeout", "30s").build();

    static WorkloadGroup createRandomWorkloadGroup(String _id) {
        String name = randomAlphaOfLength(10);
        Map<ResourceType, Double> resourceLimit = new HashMap<>();
        resourceLimit.put(ResourceType.MEMORY, randomDoubleBetween(0.0, 0.80, false));
        // Either disabled, or a positive node_limit with an optional by (absent = group scope).
        Settings.Builder throttling = Settings.builder();
        boolean throttlingConfigured = false;
        if (randomBoolean()) {
            throttlingConfigured = true;
            if (randomBoolean()) {
                throttling.put("by", randomFrom("username", "role"));
            }
            throttling.put("node_limit", randomIntBetween(1, 100));
        }
        // A queue rides the wire, diff and gateway round trips of every random group, paired with a throttle as a later
        // version would configure it. A dedicated test below covers a queue without a throttle limit.
        Settings.Builder queue = Settings.builder();
        if (throttlingConfigured && randomBoolean()) {
            queue.put("size_per_bucket", randomIntBetween(1, WorkloadGroupQueueSettings.MAX_SIZE_PER_BUCKET));
        }
        return new WorkloadGroup(
            name,
            _id,
            new MutableWorkloadGroupFragment(randomMode(), resourceLimit, Settings.EMPTY, throttling.build(), queue.build()),
            Instant.now().getMillis()
        );
    }

    private static ResiliencyMode randomMode() {
        return allowedModes.get(randomIntBetween(0, allowedModes.size() - 1));
    }

    /**
     * Parses to a new instance using the provided {@link XContentParser}
     *
     * @param parser the XContentParser
     */
    @Override
    protected WorkloadGroup doParseInstance(XContentParser parser) throws IOException {
        return WorkloadGroup.fromXContent(parser);
    }

    /**
     * Returns a {@link Writeable.Reader} that can be used to de-serialize the instance
     */
    @Override
    protected Writeable.Reader<WorkloadGroup> instanceReader() {
        return WorkloadGroup::new;
    }

    /**
     * Creates a random test instance to use in the tests. This method will be
     * called multiple times during test execution and should return a different
     * random instance each time it is called.
     */
    @Override
    protected WorkloadGroup createTestInstance() {
        return createRandomWorkloadGroup("1232sfraeradf_");
    }

    public void testNullName() {
        assertThrows(
            NullPointerException.class,
            () -> new WorkloadGroup(
                null,
                "_id",
                new MutableWorkloadGroupFragment(randomMode(), Collections.emptyMap()),
                Instant.now().getMillis()
            )
        );
    }

    public void testNullId() {
        assertThrows(
            NullPointerException.class,
            () -> new WorkloadGroup(
                "Dummy",
                null,
                new MutableWorkloadGroupFragment(randomMode(), Collections.emptyMap()),
                Instant.now().getMillis()
            )
        );
    }

    public void testNullResourceLimits() {
        assertThrows(
            NullPointerException.class,
            () -> new WorkloadGroup("analytics", "_id", new MutableWorkloadGroupFragment(randomMode(), null), Instant.now().getMillis())
        );
    }

    public void testEmptyResourceLimits() {
        assertThrows(
            IllegalArgumentException.class,
            () -> new WorkloadGroup(
                "analytics",
                "_id",
                new MutableWorkloadGroupFragment(randomMode(), Collections.emptyMap()),
                Instant.now().getMillis()
            )
        );
    }

    public void testIllegalWorkloadGroupMode() {
        assertThrows(
            NullPointerException.class,
            () -> new WorkloadGroup(
                "analytics",
                "_id",
                new MutableWorkloadGroupFragment(null, Map.of(ResourceType.MEMORY, 0.4)),
                Instant.now().getMillis()
            )
        );
    }

    public void testWorkloadGroupInitiation() {
        WorkloadGroup workloadGroup = new WorkloadGroup(
            "analytics",
            new MutableWorkloadGroupFragment(randomMode(), Map.of(ResourceType.MEMORY, 0.4), TEST_WLM_SEARCH_SETTINGS)
        );
        assertNotNull(workloadGroup.getName());
        assertNotNull(workloadGroup.get_id());
        assertNotNull(workloadGroup.getResourceLimits());
        assertFalse(workloadGroup.getResourceLimits().isEmpty());
        assertEquals(1, workloadGroup.getResourceLimits().size());
        assertTrue(allowedModes.contains(workloadGroup.getResiliencyMode()));
        assertTrue(workloadGroup.getUpdatedAtInMillis() != 0);
        assertNotNull(workloadGroup.getSettings());
        assertEquals(TEST_WLM_SEARCH_SETTINGS, workloadGroup.getSettings());
    }

    public void testIllegalWorkloadGroupName() {
        assertThrows(
            NullPointerException.class,
            () -> new WorkloadGroup("a".repeat(51), "_id", new MutableWorkloadGroupFragment(), Instant.now().getMillis())
        );
        assertThrows(
            NullPointerException.class,
            () -> new WorkloadGroup("", "_id", new MutableWorkloadGroupFragment(), Instant.now().getMillis())
        );

    }

    public void testInvalidResourceLimitWhenInvalidSystemResourceValueIsGiven() {
        assertThrows(
            IllegalArgumentException.class,
            () -> new WorkloadGroup(
                "analytics",
                "_id",
                new MutableWorkloadGroupFragment(randomMode(), Map.of(ResourceType.MEMORY, randomDoubleBetween(1.1, 1.8, false))),
                Instant.now().getMillis()
            )
        );
    }

    public void testValidWorkloadGroup() {
        WorkloadGroup workloadGroup = new WorkloadGroup(
            "analytics",
            "_id",
            new MutableWorkloadGroupFragment(randomMode(), Map.of(ResourceType.MEMORY, randomDoubleBetween(0.01, 0.8, false))),
            Instant.ofEpochMilli(1717187289).getMillis()
        );

        assertNotNull(workloadGroup.getName());
        assertEquals("analytics", workloadGroup.getName());
        assertNotNull(workloadGroup.getResourceLimits());
        assertFalse(workloadGroup.getResourceLimits().isEmpty());
        assertEquals(1, workloadGroup.getResourceLimits().size());
        assertTrue(allowedModes.contains(workloadGroup.getResiliencyMode()));
        assertEquals(1717187289, workloadGroup.getUpdatedAtInMillis());
    }

    public void testUpdatedAtAllowsCurrentTimestamp() {
        long currentTimestamp = Instant.now().getMillis();
        WorkloadGroup workloadGroup = new WorkloadGroup(
            "analytics",
            "_id",
            new MutableWorkloadGroupFragment(randomMode(), Map.of(ResourceType.MEMORY, randomDoubleBetween(0.01, 0.8, false))),
            currentTimestamp
        );

        assertEquals(currentTimestamp, workloadGroup.getUpdatedAtInMillis());
    }

    public void testUpdatedAtAllowsJitterAroundNow() {
        long now = Instant.now().getMillis();
        long[] timestamps = new long[] { Math.max(0L, now - 20L), now + 20L };

        for (long timestamp : timestamps) {
            WorkloadGroup workloadGroup = new WorkloadGroup(
                "analytics",
                "_id",
                new MutableWorkloadGroupFragment(randomMode(), Map.of(ResourceType.MEMORY, randomDoubleBetween(0.01, 0.8, false))),
                timestamp
            );
            assertEquals(timestamp, workloadGroup.getUpdatedAtInMillis());
        }
    }

    public void testUpdatedAtRejectsNegativeTimestamp() {
        assertThrows(
            IllegalArgumentException.class,
            () -> new WorkloadGroup(
                "analytics",
                "_id",
                new MutableWorkloadGroupFragment(randomMode(), Map.of(ResourceType.MEMORY, randomDoubleBetween(0.01, 0.8, false))),
                -1L
            )
        );
    }

    public void testToXContent() throws IOException {
        long currentTimeInMillis = Instant.now().getMillis();
        String workloadGroupId = UUIDs.randomBase64UUID();
        WorkloadGroup workloadGroup = new WorkloadGroup(
            "TestWorkloadGroup",
            workloadGroupId,
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.CPU, 0.30, ResourceType.MEMORY, 0.40),
                TEST_WLM_SEARCH_SETTINGS
            ),
            currentTimeInMillis
        );
        XContentBuilder builder = JsonXContent.contentBuilder();
        workloadGroup.toXContent(builder, ToXContent.EMPTY_PARAMS);
        String expected = String.format(
            Locale.ROOT,
            "{\"_id\":\"%s\",\"name\":\"TestWorkloadGroup\",\"resiliency_mode\":\"enforced\","
                + "\"resource_limits\":{\"cpu\":0.3,\"memory\":0.4},"
                + "\"settings\":{\"search.default_search_timeout\":\"30s\"},"
                + "\"updated_at\":%d}",
            workloadGroupId,
            currentTimeInMillis
        );
        assertEquals(expected, builder.toString());
    }

    public void testLegacySearchSettingsFieldSkippedOnGatewayRead() throws IOException {
        String json = "{\"_id\":\"test_id\",\"name\":\"test\",\"resiliency_mode\":\"enforced\","
            + "\"resource_limits\":{\"memory\":0.5},"
            + "\"search_settings\":{\"timeout\":\"30s\"},"
            + "\"updated_at\":1720047207}";
        XContentParser parser = createParser(JsonXContent.jsonXContent, json);
        WorkloadGroup group = WorkloadGroup.fromXContent(parser);
        assertEquals("test", group.getName());
        assertEquals(0.5, group.getResourceLimits().get(ResourceType.MEMORY), 0.0);
        assertTrue(group.getSettings().isEmpty());
        assertEquals(1720047207, group.getUpdatedAtInMillis());
    }

    public void testLegacySearchSettingsFieldRejectedOnApiParse() throws IOException {
        String json = "{\"name\":\"test\",\"resiliency_mode\":\"enforced\","
            + "\"resource_limits\":{\"memory\":0.5},"
            + "\"search_settings\":{\"timeout\":\"30s\"}}";
        XContentParser parser = createParser(JsonXContent.jsonXContent, json);
        IllegalArgumentException exception = expectThrows(IllegalArgumentException.class, () -> WorkloadGroup.Builder.fromXContent(parser));
        assertTrue(exception.getMessage().contains("search_settings"));
    }

    public void testUpdateWithEmptySettingsClearsExisting() {
        WorkloadGroup existing = new WorkloadGroup(
            "test",
            "test_id",
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.MEMORY, 0.5),
                Settings.builder().put("search.default_search_timeout", "30s").build()
            ),
            System.currentTimeMillis()
        );

        // Empty settings should clear all search settings
        MutableWorkloadGroupFragment updateFragment = new MutableWorkloadGroupFragment(null, Map.of(), Settings.EMPTY);

        WorkloadGroup updated = WorkloadGroup.updateExistingWorkloadGroup(existing, updateFragment);
        // All settings should be cleared
        assertTrue(updated.getSettings().isEmpty());
    }

    public void testUpdateMergesSettings() {
        WorkloadGroup existing = new WorkloadGroup(
            "test",
            "test_id",
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.MEMORY, 0.5),
                Settings.builder().put("search.default_search_timeout", "30s").put("search.max_concurrent_shard_requests", "5").build()
            ),
            System.currentTimeMillis()
        );

        // Update only timeout — max_concurrent_shard_requests should persist
        MutableWorkloadGroupFragment updateFragment = new MutableWorkloadGroupFragment(
            null,
            Map.of(),
            Settings.builder().put("search.default_search_timeout", "1m").build()
        );

        WorkloadGroup updated = WorkloadGroup.updateExistingWorkloadGroup(existing, updateFragment);
        assertEquals("1m", updated.getSettings().get("search.default_search_timeout"));
        assertEquals("5", updated.getSettings().get("search.max_concurrent_shard_requests"));
    }

    public void testUpdateWithNullValueRemovesSetting() {
        WorkloadGroup existing = new WorkloadGroup(
            "test",
            "test_id",
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.MEMORY, 0.5),
                Settings.builder().put("search.default_search_timeout", "30s").put("search.max_concurrent_shard_requests", "5").build()
            ),
            System.currentTimeMillis()
        );

        // Send null for timeout — should remove it, keep max_concurrent
        MutableWorkloadGroupFragment updateFragment = new MutableWorkloadGroupFragment(
            null,
            Map.of(),
            Settings.builder().putNull("search.default_search_timeout").build()
        );

        WorkloadGroup updated = WorkloadGroup.updateExistingWorkloadGroup(existing, updateFragment);
        assertNull(updated.getSettings().get("search.default_search_timeout"));
        assertEquals("5", updated.getSettings().get("search.max_concurrent_shard_requests"));
    }

    public void testUpdateWithNullFragmentSettingsKeepsExisting() throws IOException {
        WorkloadGroup existing = new WorkloadGroup(
            "test",
            "test_id",
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.MEMORY, 0.5),
                Settings.builder().put("search.default_search_timeout", "30s").build()
            ),
            System.currentTimeMillis()
        );

        // Parse an update request that doesn't include "settings" key
        String json = "{\"resiliency_mode\":\"soft\",\"resource_limits\":{\"memory\":0.6}}";
        XContentParser parser = createParser(JsonXContent.jsonXContent, json);
        WorkloadGroup.Builder builder = WorkloadGroup.Builder.fromXContent(parser);
        MutableWorkloadGroupFragment updateFragment = builder.getMutableWorkloadGroupFragment();

        WorkloadGroup updated = WorkloadGroup.updateExistingWorkloadGroup(existing, updateFragment);
        // Settings should be preserved
        assertEquals("30s", updated.getSettings().get("search.default_search_timeout"));
        assertEquals(ResiliencyMode.SOFT, updated.getResiliencyMode());
    }

    public void testUpdateOverrideRequestValuesPersistsThroughMerge() {
        WorkloadGroup existing = new WorkloadGroup(
            "test",
            "test_id",
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.MEMORY, 0.5),
                Settings.builder().put("search.default_search_timeout", "30s").put("override_request_values", "true").build()
            ),
            System.currentTimeMillis()
        );

        // Update only timeout — override_request_values should persist as "true"
        MutableWorkloadGroupFragment updateFragment = new MutableWorkloadGroupFragment(
            null,
            Map.of(),
            Settings.builder().put("search.default_search_timeout", "1m").build()
        );

        WorkloadGroup updated = WorkloadGroup.updateExistingWorkloadGroup(existing, updateFragment);
        assertEquals("1m", updated.getSettings().get("search.default_search_timeout"));
        assertEquals("true", updated.getSettings().get("override_request_values"));
    }

    public void testToXContentOmitsUnsetThrottling() throws IOException {
        WorkloadGroup workloadGroup = new WorkloadGroup(
            "test",
            "test_id",
            new MutableWorkloadGroupFragment(ResiliencyMode.ENFORCED, Map.of(ResourceType.MEMORY, 0.5), Settings.EMPTY),
            System.currentTimeMillis()
        );
        XContentBuilder builder = JsonXContent.contentBuilder();
        workloadGroup.toXContent(builder, ToXContent.EMPTY_PARAMS);
        assertFalse(builder.toString().contains("throttling"));
    }

    public void testToXContentEmitsThrottling() throws IOException {
        long currentTimeInMillis = Instant.now().getMillis();
        String workloadGroupId = UUIDs.randomBase64UUID();
        Settings throttling = Settings.builder().put("by", "username").put("node_limit", 10).build();
        WorkloadGroup workloadGroup = new WorkloadGroup(
            "TestWorkloadGroup",
            workloadGroupId,
            new MutableWorkloadGroupFragment(ResiliencyMode.ENFORCED, Map.of(ResourceType.CPU, 0.30), Settings.EMPTY, throttling),
            currentTimeInMillis
        );
        XContentBuilder builder = JsonXContent.contentBuilder();
        workloadGroup.toXContent(builder, ToXContent.EMPTY_PARAMS);
        String expected = String.format(
            Locale.ROOT,
            "{\"_id\":\"%s\",\"name\":\"TestWorkloadGroup\",\"resiliency_mode\":\"enforced\","
                + "\"resource_limits\":{\"cpu\":0.3},"
                + "\"settings\":{},"
                + "\"throttling\":{\"by\":\"username\",\"node_limit\":10},"
                + "\"updated_at\":%d}",
            workloadGroupId,
            currentTimeInMillis
        );
        assertEquals(expected, builder.toString());
    }

    public void testToXContentOmitsByForGroupScope() throws IOException {
        long currentTimeInMillis = Instant.now().getMillis();
        WorkloadGroup workloadGroup = new WorkloadGroup(
            "TestWorkloadGroup",
            "test_id",
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.CPU, 0.30),
                Settings.EMPTY,
                Settings.builder().put("node_limit", 10).build()
            ),
            currentTimeInMillis
        );
        XContentBuilder builder = JsonXContent.contentBuilder();
        workloadGroup.toXContent(builder, ToXContent.EMPTY_PARAMS);

        assertEquals(
            "{\"_id\":\"test_id\",\"name\":\"TestWorkloadGroup\",\"resiliency_mode\":\"enforced\","
                + "\"resource_limits\":{\"cpu\":0.3},\"settings\":{},\"throttling\":{\"node_limit\":10},"
                + "\"updated_at\":"
                + currentTimeInMillis
                + "}",
            builder.toString()
        );
    }

    public void testGatewayReadAcceptsInvalidThrottleConfigLeniently() throws IOException {
        // The gateway read must not throw on config this node considers invalid, including a key only a newer node knows,
        // or the node can't start.
        long now = Instant.now().getMillis();
        for (String badThrottling : new String[] {
            "{\"node_limit\":0}",
            "{\"shared_limit\":0}",
            "{\"node_limit\":5,\"future_limit\":3}" }) {
            String json = String.format(
                Locale.ROOT,
                "{\"_id\":\"test_id\",\"name\":\"test\",\"resiliency_mode\":\"enforced\","
                    + "\"resource_limits\":{\"cpu\":0.3},\"throttling\":%s,\"updated_at\":%d}",
                badThrottling,
                now
            );
            XContentParser parser = createParser(JsonXContent.jsonXContent, json);
            assertNotNull(WorkloadGroup.fromXContent(parser)); // lenient: must not throw
        }
    }

    public void testCreatePathStillRejectsInvalidThrottleConfig() throws IOException {
        // The create/update path stays strict.
        long now = Instant.now().getMillis();
        for (String badThrottling : new String[] {
            "{\"node_limit\":0}",
            "{\"shared_limit\":0}",
            "{\"node_limit\":5,\"future_limit\":3}" }) {
            String json = String.format(
                Locale.ROOT,
                "{\"_id\":\"test_id\",\"name\":\"test\",\"resiliency_mode\":\"enforced\","
                    + "\"resource_limits\":{\"cpu\":0.3},\"throttling\":%s,\"updated_at\":%d}",
                badThrottling,
                now
            );
            XContentParser parser = createParser(JsonXContent.jsonXContent, json);
            WorkloadGroup.Builder builder = WorkloadGroup.Builder.fromXContent(parser);
            expectThrows(IllegalArgumentException.class, builder::build);
        }
    }

    public void testNegativeThrottleLimitRejected() {
        // -1 is the internal "unset" sentinel and, like any negative value, is not user-settable.
        for (String key : new String[] { "node_limit", "shared_limit" }) {
            for (int badLimit : new int[] { -1, -2 }) {
                IllegalArgumentException exception = expectThrows(
                    IllegalArgumentException.class,
                    () -> new MutableWorkloadGroupFragment(
                        ResiliencyMode.ENFORCED,
                        Map.of(ResourceType.MEMORY, 0.5),
                        Settings.EMPTY,
                        Settings.builder().put(key, badLimit).build()
                    )
                );
                assertTrue(exception.getMessage().contains(key + " must be non-negative"));
            }
        }
    }

    public void testThrottleLimitExceedingMaxRejected() {
        // Integer.MAX_VALUE + 1 is outside the range accepted by the int-backed Setting parser.
        String tooLarge = Long.toString((long) Integer.MAX_VALUE + 1);
        for (String key : new String[] { "node_limit", "shared_limit" }) {
            IllegalArgumentException exception = expectThrows(
                IllegalArgumentException.class,
                () -> new MutableWorkloadGroupFragment(
                    ResiliencyMode.ENFORCED,
                    Map.of(ResourceType.MEMORY, 0.5),
                    Settings.EMPTY,
                    Settings.builder().put("by", "username").put(key, tooLarge).build()
                )
            );
            assertTrue(exception.getMessage(), exception.getMessage().contains("Invalid value '" + tooLarge + "' for throttling." + key));
            assertTrue(
                exception.getMessage(),
                exception.getMessage().contains("Failed to parse value [" + tooLarge + "] for setting [" + key + "]")
            );
        }
    }

    public void testAbsentThrottleLimitUsesInternalUnsetDefault() {
        assertEquals(
            Integer.valueOf(WorkloadGroupThrottleSettings.UNSET_LIMIT),
            WorkloadGroupThrottleSettings.NODE_LIMIT.get(Settings.EMPTY)
        );
        assertEquals(
            Integer.valueOf(WorkloadGroupThrottleSettings.UNSET_LIMIT),
            WorkloadGroupThrottleSettings.SHARED_LIMIT.get(Settings.EMPTY)
        );
    }

    public void testThrottleLimitAtMaxAccepted() {
        // Integer.MAX_VALUE is the largest limit the int-backed setting can hold and must be accepted.
        WorkloadGroup workloadGroup = new WorkloadGroup(
            "test",
            "test_id",
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.MEMORY, 0.5),
                Settings.EMPTY,
                Settings.builder().put("by", "username").put("node_limit", Integer.MAX_VALUE).put("shared_limit", Integer.MAX_VALUE).build()
            ),
            System.currentTimeMillis()
        );
        Settings throttling = workloadGroup.getMutableWorkloadGroupFragment().getThrottling();
        assertEquals(Integer.valueOf(Integer.MAX_VALUE), WorkloadGroupThrottleSettings.NODE_LIMIT.get(throttling));
        assertEquals(Integer.valueOf(Integer.MAX_VALUE), WorkloadGroupThrottleSettings.SHARED_LIMIT.get(throttling));
    }

    public void testNonNumericThrottleLimitRejected() {
        String invalidValue = "not_a_number";
        for (String key : new String[] { "node_limit", "shared_limit" }) {
            IllegalArgumentException exception = expectThrows(
                IllegalArgumentException.class,
                () -> new MutableWorkloadGroupFragment(
                    ResiliencyMode.ENFORCED,
                    Map.of(ResourceType.MEMORY, 0.5),
                    Settings.EMPTY,
                    Settings.builder().put("by", "username").put(key, invalidValue).build()
                )
            );
            assertTrue(
                exception.getMessage(),
                exception.getMessage().contains("Invalid value '" + invalidValue + "' for throttling." + key)
            );
            assertTrue(
                exception.getMessage(),
                exception.getMessage().contains("Failed to parse value [" + invalidValue + "] for setting [" + key + "]")
            );
        }
    }

    public void testInvalidThrottleByRejected() {
        for (String invalidBy : List.of("group", "index", "", "Username", " username ")) {
            IllegalArgumentException exception = expectThrows(
                IllegalArgumentException.class,
                () -> new MutableWorkloadGroupFragment(
                    ResiliencyMode.ENFORCED,
                    Map.of(ResourceType.MEMORY, 0.5),
                    Settings.EMPTY,
                    Settings.builder().put("by", invalidBy).put("node_limit", 5).build()
                )
            );
            assertTrue(exception.getMessage(), exception.getMessage().contains("throttling.by must be one of [username, role]"));
        }
    }

    public void testLegacyThrottleAttributeKeyRejected() {
        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.MEMORY, 0.5),
                Settings.EMPTY,
                Settings.builder().put("attribute", "username").put("node_limit", 5).build()
            )
        );
        assertTrue(exception.getMessage(), exception.getMessage().contains("Unknown throttle setting: attribute"));
    }

    public void testEffectiveByRejectsUnknownSchema() {
        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> WorkloadGroupThrottleSettings.getEffectiveBy(Settings.builder().put("attribute", "username").put("node_limit", 5).build())
        );
        assertTrue(exception.getMessage(), exception.getMessage().contains("Unknown throttle setting: attribute"));
    }

    public void testEffectiveByTreatsNullClearMarkerAsGroupScope() {
        Settings throttling = Settings.builder().putNull("by").put("node_limit", 5).build();

        assertEquals(WorkloadGroupThrottleSettings.GROUP_SCOPE, WorkloadGroupThrottleSettings.getEffectiveBy(throttling));
    }

    public void testUnknownThrottleKeyRejected() {
        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.MEMORY, 0.5),
                Settings.EMPTY,
                Settings.builder().put("bogus_limit", 5).build()
            )
        );
        assertTrue(exception.getMessage().contains("Unknown throttle setting"));
    }

    public void testZeroEffectiveCeilingRejected() {
        for (Settings throttling : List.of(
            Settings.builder().put("by", "username").put("node_limit", 0).build(),
            Settings.builder().put("by", "username").put("shared_limit", 0).build(),
            Settings.builder().put("by", "username").put("node_limit", 0).put("shared_limit", 0).build()
        )) {
            IllegalArgumentException exception = expectThrows(
                IllegalArgumentException.class,
                () -> new WorkloadGroup(
                    "test",
                    "test_id",
                    new MutableWorkloadGroupFragment(ResiliencyMode.ENFORCED, Map.of(ResourceType.MEMORY, 0.5), Settings.EMPTY, throttling),
                    System.currentTimeMillis()
                )
            );
            assertTrue(exception.getMessage().contains("Effective throttle ceiling is 0"));
        }
    }

    public void testByWithoutLimitRejected() {
        // by alone configures nothing: the error must say the limit is missing, not leak the -1 sentinel.
        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> new WorkloadGroup(
                "test",
                "test_id",
                new MutableWorkloadGroupFragment(
                    ResiliencyMode.ENFORCED,
                    Map.of(ResourceType.MEMORY, 0.5),
                    Settings.EMPTY,
                    Settings.builder().put("by", "username").build()
                ),
                System.currentTimeMillis()
            )
        );
        assertTrue(
            exception.getMessage().contains("throttling.node_limit or throttling.shared_limit is required when throttling.by is set")
        );
        assertFalse(exception.getMessage().contains("-1"));
        assertFalse(exception.getMessage().contains("ceiling"));
    }

    public void testLimitWithoutByUsesGroupScope() {
        WorkloadGroup workloadGroup = new WorkloadGroup(
            "test",
            "test_id",
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.MEMORY, 0.5),
                Settings.EMPTY,
                Settings.builder().put("node_limit", 5).build()
            ),
            System.currentTimeMillis()
        );
        Settings throttling = workloadGroup.getMutableWorkloadGroupFragment().getThrottling();
        assertFalse("group scope must have one canonical representation: no by key", throttling.keySet().contains("by"));
        assertEquals(WorkloadGroupThrottleSettings.GROUP_SCOPE, WorkloadGroupThrottleSettings.getEffectiveBy(throttling));
        assertEquals(Integer.valueOf(5), WorkloadGroupThrottleSettings.NODE_LIMIT.get(throttling));
    }

    public void testSharedOnlyLimitUsesGroupScope() throws IOException {
        WorkloadGroup workloadGroup = new WorkloadGroup(
            "test",
            "test_id",
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.MEMORY, 0.5),
                Settings.EMPTY,
                Settings.builder().put("shared_limit", 5).build()
            ),
            System.currentTimeMillis()
        );
        Settings throttling = workloadGroup.getMutableWorkloadGroupFragment().getThrottling();
        assertEquals(WorkloadGroupThrottleSettings.GROUP_SCOPE, WorkloadGroupThrottleSettings.getEffectiveBy(throttling));
        assertEquals(Integer.valueOf(5), WorkloadGroupThrottleSettings.SHARED_LIMIT.get(throttling));
        XContentBuilder builder = JsonXContent.contentBuilder();
        workloadGroup.toXContent(builder, ToXContent.EMPTY_PARAMS);
        assertTrue(builder.toString().contains("\"throttling\":{\"shared_limit\":5}"));
    }

    public void testUpdateMergesThrottling() {
        WorkloadGroup existing = new WorkloadGroup(
            "test",
            "test_id",
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.MEMORY, 0.5),
                Settings.EMPTY,
                Settings.builder().put("by", "username").put("node_limit", 10).build()
            ),
            System.currentTimeMillis()
        );

        // Update only node_limit — the absent by key should keep its existing value.
        MutableWorkloadGroupFragment updateFragment = new MutableWorkloadGroupFragment(
            null,
            Map.of(),
            Settings.EMPTY,
            Settings.builder().put("node_limit", 50).build()
        );

        WorkloadGroup updated = WorkloadGroup.updateExistingWorkloadGroup(existing, updateFragment);
        Settings throttling = updated.getMutableWorkloadGroupFragment().getThrottling();
        assertEquals("username", WorkloadGroupThrottleSettings.BY.get(throttling));
        assertEquals(Integer.valueOf(50), WorkloadGroupThrottleSettings.NODE_LIMIT.get(throttling));
    }

    public void testUpdateWithAbsentThrottlingPreservesExisting() throws IOException {
        String json = "{\"resiliency_mode\":\"soft\",\"resource_limits\":{\"memory\":0.6}}";
        XContentParser parser = createParser(JsonXContent.jsonXContent, json);
        MutableWorkloadGroupFragment update = WorkloadGroup.Builder.fromXContent(parser).getMutableWorkloadGroupFragment();

        assertNull("the parser must distinguish an omitted throttling field from an explicit empty object", update.getThrottling());
        WorkloadGroup updated = WorkloadGroup.updateExistingWorkloadGroup(throttledGroup(), update);
        Settings throttling = updated.getMutableWorkloadGroupFragment().getThrottling();
        assertEquals("username", WorkloadGroupThrottleSettings.BY.get(throttling));
        assertEquals(Integer.valueOf(10), WorkloadGroupThrottleSettings.NODE_LIMIT.get(throttling));
        assertEquals(ResiliencyMode.SOFT, updated.getResiliencyMode());
    }

    // No field is an array. One used to be skipped, so "queue": [] parsed as if the queue were absent.
    public void testFromXContentRejectsArrayFields() throws IOException {
        for (String field : List.of("queue", "throttling", "settings", "resource_limits")) {
            String json = "{\"name\":\"test\",\"" + field + "\":[]}";
            XContentParser parser = createParser(JsonXContent.jsonXContent, json);
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> WorkloadGroup.Builder.fromXContent(parser));
            assertEquals(field + " is not a valid array in WorkloadGroup", e.getMessage());
        }
    }

    public void testUpdateWithEmptyThrottlingDisables() throws IOException {
        String json = "{\"resource_limits\":{\"memory\":0.5},\"throttling\":{}}";
        XContentParser parser = createParser(JsonXContent.jsonXContent, json);
        MutableWorkloadGroupFragment update = WorkloadGroup.Builder.fromXContent(parser).getMutableWorkloadGroupFragment();

        assertNotNull(update.getThrottling());
        assertTrue(update.getThrottling().isEmpty());
        assertTrue(
            WorkloadGroup.updateExistingWorkloadGroup(throttledGroup(), update).getMutableWorkloadGroupFragment().getThrottling().isEmpty()
        );
    }

    public void testUpdateCanAddPrincipalSubdivisionToGroupScope() throws IOException {
        String json = "{\"resource_limits\":{\"memory\":0.5},\"throttling\":{\"by\":\"username\"}}";
        XContentParser parser = createParser(JsonXContent.jsonXContent, json);
        MutableWorkloadGroupFragment update = WorkloadGroup.Builder.fromXContent(parser).getMutableWorkloadGroupFragment();

        WorkloadGroup updated = WorkloadGroup.updateExistingWorkloadGroup(groupThrottledGroup(), update);
        Settings throttling = updated.getMutableWorkloadGroupFragment().getThrottling();
        assertEquals("username", WorkloadGroupThrottleSettings.BY.get(throttling));
        assertEquals(Integer.valueOf(10), WorkloadGroupThrottleSettings.NODE_LIMIT.get(throttling));
    }

    public void testUpdateWithNullClearsThrottleKeys() throws IOException {
        // Clearing every key disables throttling; clearing only node_limit leaves a bare by, which is rejected.
        String json = "{\"resource_limits\":{\"memory\":0.5},\"throttling\":{\"by\":null,\"node_limit\":null}}";
        XContentParser parser = createParser(JsonXContent.jsonXContent, json);
        MutableWorkloadGroupFragment clearAll = WorkloadGroup.Builder.fromXContent(parser).getMutableWorkloadGroupFragment();

        WorkloadGroup updated = WorkloadGroup.updateExistingWorkloadGroup(throttledGroup(), clearAll);
        assertTrue(updated.getMutableWorkloadGroupFragment().getThrottling().isEmpty());

        String clearLimitOnly = "{\"resource_limits\":{\"memory\":0.5},\"throttling\":{\"node_limit\":null}}";
        XContentParser limitParser = createParser(JsonXContent.jsonXContent, clearLimitOnly);
        MutableWorkloadGroupFragment clearLimit = WorkloadGroup.Builder.fromXContent(limitParser).getMutableWorkloadGroupFragment();

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> WorkloadGroup.updateExistingWorkloadGroup(throttledGroup(), clearLimit)
        );
        assertTrue(
            exception.getMessage().contains("throttling.node_limit or throttling.shared_limit is required when throttling.by is set")
        );
    }

    public void testUpdateWithNullByReturnsToGroupScope() throws IOException {
        String json = "{\"resource_limits\":{\"memory\":0.5},\"throttling\":{\"by\":null}}";
        XContentParser parser = createParser(JsonXContent.jsonXContent, json);
        MutableWorkloadGroupFragment clearBy = WorkloadGroup.Builder.fromXContent(parser).getMutableWorkloadGroupFragment();

        WorkloadGroup updated = WorkloadGroup.updateExistingWorkloadGroup(throttledGroup(), clearBy);
        Settings throttling = updated.getMutableWorkloadGroupFragment().getThrottling();
        assertFalse("the null clear marker must not be persisted", throttling.keySet().contains("by"));
        assertEquals(WorkloadGroupThrottleSettings.GROUP_SCOPE, WorkloadGroupThrottleSettings.getEffectiveBy(throttling));
        assertEquals(Integer.valueOf(10), WorkloadGroupThrottleSettings.NODE_LIMIT.get(throttling));
    }

    public void testClearingNodeLimitDisablesGroupScopedThrottling() throws IOException {
        String json = "{\"resource_limits\":{\"memory\":0.5},\"throttling\":{\"node_limit\":null}}";
        XContentParser parser = createParser(JsonXContent.jsonXContent, json);
        MutableWorkloadGroupFragment clearLimit = WorkloadGroup.Builder.fromXContent(parser).getMutableWorkloadGroupFragment();

        Settings throttling = WorkloadGroup.updateExistingWorkloadGroup(groupThrottledGroup(), clearLimit)
            .getMutableWorkloadGroupFragment()
            .getThrottling();
        assertTrue(throttling.isEmpty());
    }

    public void testUpdateFromPreThrottlingPeerPreservesThrottling() throws IOException {
        // A pre-throttling node writes no throttling; decoding that as empty would clear the group's throttling on update.
        MutableWorkloadGroupFragment update = new MutableWorkloadGroupFragment(
            ResiliencyMode.SOFT,
            Map.of(),
            Settings.EMPTY,
            Settings.EMPTY
        );
        MutableWorkloadGroupFragment asSeenByCurrentNode = copyWriteable(
            update,
            new NamedWriteableRegistry(Collections.emptyList()),
            MutableWorkloadGroupFragment::new,
            VersionUtils.getPreviousVersion(WorkloadGroupThrottleSettings.MIN_SUPPORTED_VERSION)
        );

        WorkloadGroup updated = WorkloadGroup.updateExistingWorkloadGroup(throttledGroup(), asSeenByCurrentNode);
        Settings throttling = updated.getMutableWorkloadGroupFragment().getThrottling();
        assertEquals("username", WorkloadGroupThrottleSettings.BY.get(throttling));
        assertEquals(Integer.valueOf(10), WorkloadGroupThrottleSettings.NODE_LIMIT.get(throttling));
        assertEquals(ResiliencyMode.SOFT, updated.getResiliencyMode());
    }

    public void testThrottlingIsDroppedWhenWrittenToPreThrottlingPeer() throws IOException {
        // Don't forward to pre-throttling peers, which would ack without persisting the limit.
        MutableWorkloadGroupFragment withThrottling = new MutableWorkloadGroupFragment(
            ResiliencyMode.ENFORCED,
            Map.of(ResourceType.MEMORY, 0.5),
            Settings.EMPTY,
            Settings.builder().put("node_limit", 7).build()
        );

        MutableWorkloadGroupFragment asSeenByOldPeer = copyWriteable(
            withThrottling,
            new NamedWriteableRegistry(Collections.emptyList()),
            MutableWorkloadGroupFragment::new,
            VersionUtils.getPreviousVersion(WorkloadGroupThrottleSettings.MIN_SUPPORTED_VERSION)
        );
        assertNull("a pre-throttling peer must not receive a throttling bag at all", asSeenByOldPeer.getThrottling());

        MutableWorkloadGroupFragment asSeenByCurrentPeer = copyWriteable(
            withThrottling,
            new NamedWriteableRegistry(Collections.emptyList()),
            MutableWorkloadGroupFragment::new,
            WorkloadGroupThrottleSettings.MIN_SUPPORTED_VERSION
        );
        assertEquals(Integer.valueOf(7), WorkloadGroupThrottleSettings.NODE_LIMIT.get(asSeenByCurrentPeer.getThrottling()));
    }

    public void testDeserializationAcceptsThrottlingThisNodeConsidersInvalid() throws IOException {
        // Cluster state from a newer node may use rules this node doesn't know; rejecting it would wedge the node.
        WorkloadGroup valid = throttledGroup();
        BytesStreamOutput out = new BytesStreamOutput();
        out.writeString(valid.getName());
        out.writeString(valid.get_id());
        new MutableWorkloadGroupFragment(
            ResiliencyMode.ENFORCED,
            Map.of(ResourceType.MEMORY, 0.5),
            Settings.EMPTY,
            // by with no limit: rejected on the API path, but must be tolerated on the wire
            Settings.builder().put("by", "username").build()
        ).writeTo(out);
        out.writeLong(System.currentTimeMillis());

        StreamInput in = out.bytes().streamInput();
        WorkloadGroup deserialized = new WorkloadGroup(in);
        assertEquals("username", WorkloadGroupThrottleSettings.BY.get(deserialized.getMutableWorkloadGroupFragment().getThrottling()));

        // The same config through the API path is still rejected.
        expectThrows(
            IllegalArgumentException.class,
            () -> new WorkloadGroup(
                "test",
                "test_id",
                new MutableWorkloadGroupFragment(
                    ResiliencyMode.ENFORCED,
                    Map.of(ResourceType.MEMORY, 0.5),
                    Settings.EMPTY,
                    Settings.builder().put("by", "username").build()
                ),
                System.currentTimeMillis()
            )
        );
    }

    private static WorkloadGroup throttledGroup() {
        return new WorkloadGroup(
            "test",
            "test_id",
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.MEMORY, 0.5),
                Settings.EMPTY,
                Settings.builder().put("by", "username").put("node_limit", 10).build()
            ),
            System.currentTimeMillis()
        );
    }

    private static WorkloadGroup groupThrottledGroup() {
        return new WorkloadGroup(
            "test",
            "test_id",
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.MEMORY, 0.5),
                Settings.EMPTY,
                Settings.builder().put("node_limit", 10).build()
            ),
            System.currentTimeMillis()
        );
    }

    public void testUpdateWithNullThrottlingObjectDisables() throws IOException {
        WorkloadGroup existing = new WorkloadGroup(
            "test",
            "test_id",
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.MEMORY, 0.5),
                Settings.EMPTY,
                Settings.builder().put("by", "username").put("node_limit", 10).build()
            ),
            System.currentTimeMillis()
        );

        // "throttling": null disables throttling entirely
        String json = "{\"resource_limits\":{\"memory\":0.5},\"throttling\":null}";
        XContentParser parser = createParser(JsonXContent.jsonXContent, json);
        MutableWorkloadGroupFragment updateFragment = WorkloadGroup.Builder.fromXContent(parser).getMutableWorkloadGroupFragment();

        WorkloadGroup updated = WorkloadGroup.updateExistingWorkloadGroup(existing, updateFragment);
        assertTrue(updated.getMutableWorkloadGroupFragment().getThrottling().isEmpty());
    }

    public void testCreateDropsNullThrottleValues() throws IOException {
        // On create, null keys are dropped, so an all-null object means disabled rather than a ceiling error.
        WorkloadGroup allNull = parseCreate(
            "{\"resiliency_mode\":\"enforced\",\"resource_limits\":{\"memory\":0.5}," + "\"throttling\":{\"by\":null,\"node_limit\":null}}"
        );
        Settings throttling = allNull.getMutableWorkloadGroupFragment().getThrottling();
        assertTrue(throttling.isEmpty());
        assertFalse(throttling.keySet().contains("by"));
        assertFalse(throttling.keySet().contains("node_limit")); // raw check: null-valued key was dropped, not persisted
    }

    public void testCreateWithNullByUsesGroupScope() throws IOException {
        WorkloadGroup workloadGroup = parseCreate(
            "{\"resiliency_mode\":\"enforced\",\"resource_limits\":{\"memory\":0.5}," + "\"throttling\":{\"by\":null,\"node_limit\":5}}"
        );
        Settings throttling = workloadGroup.getMutableWorkloadGroupFragment().getThrottling();
        assertFalse(throttling.keySet().contains("by"));
        assertEquals(WorkloadGroupThrottleSettings.GROUP_SCOPE, WorkloadGroupThrottleSettings.getEffectiveBy(throttling));
        assertEquals(Integer.valueOf(5), WorkloadGroupThrottleSettings.NODE_LIMIT.get(throttling));
    }

    private WorkloadGroup parseCreate(String json) throws IOException {
        XContentParser parser = createParser(JsonXContent.jsonXContent, json);
        return WorkloadGroup.Builder.fromXContent(parser).name("test")._id("test_id").updatedAt(System.currentTimeMillis()).build();
    }

    public void testSettingsNullFromXContentClearsSettings() throws IOException {
        // Simulate parsing {"settings": null} via XContent
        String json = "{\"_id\":\"test_id\",\"name\":\"test\",\"resiliency_mode\":\"enforced\","
            + "\"resource_limits\":{\"memory\":0.5},"
            + "\"settings\":null,"
            + "\"updated_at\":1720047207}";
        XContentParser parser = createParser(JsonXContent.jsonXContent, json);
        WorkloadGroup.Builder builder = WorkloadGroup.Builder.fromXContent(parser);
        MutableWorkloadGroupFragment fragment = builder.getMutableWorkloadGroupFragment();
        // Settings should be empty (cleared)
        assertTrue(fragment.getSettings().isEmpty());
    }

    public void testUpdateCanClearThrottlingWhileKeepingTheQueue() {
        // The queue merges independently of throttling: an update that clears throttling.* and does not mention the queue
        // keeps it.
        WorkloadGroup throttledWithQueue = new WorkloadGroup(
            "test",
            "test_id",
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.MEMORY, 0.5),
                Settings.EMPTY,
                Settings.builder().put("by", "username").put("node_limit", 5).build(),
                Settings.builder().put("size_per_bucket", 100).build()
            ),
            System.currentTimeMillis()
        );
        MutableWorkloadGroupFragment clearThrottling = new MutableWorkloadGroupFragment();
        clearThrottling.parseField(parserFor("{\"throttling\":{\"by\":null,\"node_limit\":null}}", "throttling"), "throttling");
        WorkloadGroup updated = WorkloadGroup.updateExistingWorkloadGroup(throttledWithQueue, clearThrottling);
        assertTrue("throttling must be cleared", updated.getMutableWorkloadGroupFragment().getThrottling().isEmpty());
        assertEquals(
            "an update that does not mention the queue keeps it",
            100,
            WorkloadGroupQueueSettings.SIZE_PER_BUCKET.get(updated.getMutableWorkloadGroupFragment().getQueue()).intValue()
        );
    }

    public void testUpdateMergesAndClearsQueue() {
        WorkloadGroup existing = new WorkloadGroup(
            "test",
            "test_id",
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.MEMORY, 0.5),
                Settings.EMPTY,
                Settings.builder().put("node_limit", 5).build(),
                Settings.builder().put("size_per_bucket", 100).build()
            ),
            System.currentTimeMillis()
        );
        MutableWorkloadGroupFragment resize = new MutableWorkloadGroupFragment();
        resize.parseField(parserFor("{\"queue\":{\"size_per_bucket\":7}}", "queue"), "queue");
        WorkloadGroup resized = WorkloadGroup.updateExistingWorkloadGroup(existing, resize);
        assertEquals(7, WorkloadGroupQueueSettings.SIZE_PER_BUCKET.get(resized.getMutableWorkloadGroupFragment().getQueue()).intValue());

        MutableWorkloadGroupFragment clear = new MutableWorkloadGroupFragment();
        clear.parseField(parserFor("{\"queue\":null}", "queue"), "queue");
        WorkloadGroup cleared = WorkloadGroup.updateExistingWorkloadGroup(resized, clear);
        assertTrue("queue: null clears the queue", cleared.getMutableWorkloadGroupFragment().getQueue().isEmpty());
    }

    public void testQueueWithoutThrottleLimitSurvivesWireRoundTrip() throws IOException {
        WorkloadGroup group = new WorkloadGroup(
            "test",
            "test_id",
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.MEMORY, 0.5),
                Settings.EMPTY,
                Settings.EMPTY,
                Settings.builder().put("size_per_bucket", 100).build()
            ),
            System.currentTimeMillis()
        );
        BytesStreamOutput out = new BytesStreamOutput();
        group.writeTo(out);
        assertEquals(group, new WorkloadGroup(out.bytes().streamInput()));
    }

    public void testUpdateFromPreQueueingPeerPreservesQueue() throws IOException {
        // A peer that predates queueing (3.10) writes no queue bag; decoding that as empty would clear the group's queue
        // on update.
        MutableWorkloadGroupFragment update = new MutableWorkloadGroupFragment(
            ResiliencyMode.SOFT,
            Map.of(),
            Settings.EMPTY,
            Settings.EMPTY
        );
        MutableWorkloadGroupFragment asSeenByCurrentNode = copyWriteable(
            update,
            new NamedWriteableRegistry(Collections.emptyList()),
            MutableWorkloadGroupFragment::new,
            VersionUtils.getPreviousVersion(WorkloadGroupQueueSettings.MIN_SUPPORTED_VERSION)
        );
        assertNull("absent on the wire decodes to null (keep existing), not EMPTY", asSeenByCurrentNode.getQueue());

        WorkloadGroup existing = new WorkloadGroup(
            "test",
            "test_id",
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.MEMORY, 0.5),
                Settings.EMPTY,
                Settings.builder().put("node_limit", 5).build(),
                Settings.builder().put("size_per_bucket", 100).build()
            ),
            System.currentTimeMillis()
        );
        WorkloadGroup updated = WorkloadGroup.updateExistingWorkloadGroup(existing, asSeenByCurrentNode);
        assertEquals(100, WorkloadGroupQueueSettings.SIZE_PER_BUCKET.get(updated.getMutableWorkloadGroupFragment().getQueue()).intValue());
    }

    public void testQueueIsCarriedToCurrentPeerOnly() throws IOException {
        MutableWorkloadGroupFragment withQueue = new MutableWorkloadGroupFragment(
            ResiliencyMode.ENFORCED,
            Map.of(ResourceType.MEMORY, 0.5),
            Settings.EMPTY,
            Settings.builder().put("node_limit", 7).build(),
            Settings.builder().put("size_per_bucket", 3).build()
        );
        MutableWorkloadGroupFragment asSeenByOldPeer = copyWriteable(
            withQueue,
            new NamedWriteableRegistry(Collections.emptyList()),
            MutableWorkloadGroupFragment::new,
            VersionUtils.getPreviousVersion(WorkloadGroupQueueSettings.MIN_SUPPORTED_VERSION)
        );
        assertNull("a pre-queueing peer must not receive a queue bag at all", asSeenByOldPeer.getQueue());
        assertEquals("a pre-queueing peer still receives throttling", withQueue.getThrottling(), asSeenByOldPeer.getThrottling());
        MutableWorkloadGroupFragment asSeenByCurrentPeer = copyWriteable(
            withQueue,
            new NamedWriteableRegistry(Collections.emptyList()),
            MutableWorkloadGroupFragment::new,
            WorkloadGroupQueueSettings.MIN_SUPPORTED_VERSION
        );
        assertEquals(withQueue, asSeenByCurrentPeer);
    }

    public void testGatewayReadKeepsEveryQueueKey() throws IOException {
        // The gateway read carries the queue as is: a key this version does not know survives, so it is persisted again.
        String json = "{\"_id\":\"test_id\",\"name\":\"test\",\"resiliency_mode\":\"enforced\","
            + "\"resource_limits\":{\"cpu\":0.3},\"throttling\":{\"node_limit\":5},"
            + "\"queue\":{\"size_per_bucket\":5,\"timeout\":\"30s\"},\"updated_at\":1720047207}";
        WorkloadGroup lenient = WorkloadGroup.fromXContent(createParser(JsonXContent.jsonXContent, json));
        assertEquals("5", lenient.getMutableWorkloadGroupFragment().getQueue().get("size_per_bucket"));
        assertEquals("30s", lenient.getMutableWorkloadGroupFragment().getQueue().get("timeout"));
    }

    public void testToXContentKeepsUnparseableThrottleLimitVerbatim() throws IOException {
        // A limit this node can't parse is accepted leniently on the gateway/wire read; toXContent (also the gateway write)
        // must not throw.
        String json = "{\"_id\":\"test_id\",\"name\":\"test\",\"resiliency_mode\":\"enforced\","
            + "\"resource_limits\":{\"cpu\":0.3},\"throttling\":{\"node_limit\":\"auto\",\"shared_limit\":2147483648},"
            + "\"updated_at\":1720047207}";
        WorkloadGroup lenient = WorkloadGroup.fromXContent(createParser(JsonXContent.jsonXContent, json));
        XContentBuilder builder = JsonXContent.contentBuilder();
        lenient.toXContent(builder, ToXContent.EMPTY_PARAMS);
        String out = builder.toString();
        assertTrue(out, out.contains("\"node_limit\":\"auto\""));
        assertTrue(out, out.contains("\"shared_limit\":\"2147483648\""));
        WorkloadGroup reread = WorkloadGroup.fromXContent(createParser(JsonXContent.jsonXContent, out));
        assertEquals(lenient.getMutableWorkloadGroupFragment().getThrottling(), reread.getMutableWorkloadGroupFragment().getThrottling());
    }

    public void testToXContentRoundTripsLenientlyAcceptedNonIntegerValues() throws IOException {
        // A value this node can't parse is accepted on the gateway read (throttling with a warning, the queue unvalidated);
        // writing the group back must not throw.
        String json = "{\"_id\":\"test_id\",\"name\":\"test\",\"resiliency_mode\":\"enforced\","
            + "\"resource_limits\":{\"cpu\":0.3},\"throttling\":{\"node_limit\":\"5%\"},"
            + "\"queue\":{\"size_per_bucket\":\"5%\"},\"updated_at\":1720047207}";
        WorkloadGroup lenient = WorkloadGroup.fromXContent(createParser(JsonXContent.jsonXContent, json));
        XContentBuilder builder = JsonXContent.contentBuilder();
        lenient.toXContent(builder, ToXContent.EMPTY_PARAMS);
        assertEquals(lenient, WorkloadGroup.fromXContent(createParser(JsonXContent.jsonXContent, builder.toString())));
    }

    public void testToXContentEmitsQueue() throws IOException {
        long currentTimeInMillis = Instant.now().getMillis();
        String workloadGroupId = UUIDs.randomBase64UUID();
        WorkloadGroup workloadGroup = new WorkloadGroup(
            "TestWorkloadGroup",
            workloadGroupId,
            new MutableWorkloadGroupFragment(
                ResiliencyMode.ENFORCED,
                Map.of(ResourceType.CPU, 0.30),
                Settings.EMPTY,
                Settings.builder().put("by", "username").put("node_limit", 10).build(),
                Settings.builder().put("size_per_bucket", 200).build()
            ),
            currentTimeInMillis
        );
        XContentBuilder builder = JsonXContent.contentBuilder();
        workloadGroup.toXContent(builder, ToXContent.EMPTY_PARAMS);
        String expected = String.format(
            Locale.ROOT,
            "{\"_id\":\"%s\",\"name\":\"TestWorkloadGroup\",\"resiliency_mode\":\"enforced\","
                + "\"resource_limits\":{\"cpu\":0.3},"
                + "\"settings\":{},"
                + "\"throttling\":{\"by\":\"username\",\"node_limit\":10},"
                + "\"queue\":{\"size_per_bucket\":200},"
                + "\"updated_at\":%d}",
            workloadGroupId,
            currentTimeInMillis
        );
        assertEquals(expected, builder.toString());
    }

    public void testToXContentOmitsUnsetQueue() throws IOException {
        XContentBuilder builder = JsonXContent.contentBuilder();
        throttledGroup().toXContent(builder, ToXContent.EMPTY_PARAMS);
        assertFalse(builder.toString().contains("queue"));
    }

    // This version has no request queueing, so the model carries the queue without validating it, also on the strict
    // create/update path: a create or update that sets it is rejected by the request instead.
    public void testStrictBuildAndUpdateCarryTheQueueUnvalidated() throws IOException {
        String json = "{\"_id\":\"test_id\",\"name\":\"test\",\"resiliency_mode\":\"enforced\","
            + "\"resource_limits\":{\"memory\":0.5},"
            + "\"queue\":{\"size_per_bucket\":-1,\"timeout\":\"30s\"},"
            + "\"updated_at\":1720047207}";
        WorkloadGroup strict = WorkloadGroup.Builder.fromXContent(createParser(JsonXContent.jsonXContent, json)).build();
        assertEquals("-1", strict.getMutableWorkloadGroupFragment().getQueue().get("size_per_bucket"));
        assertEquals("30s", strict.getMutableWorkloadGroupFragment().getQueue().get("timeout"));

        MutableWorkloadGroupFragment update = new MutableWorkloadGroupFragment();
        update.parseField(parserFor("{\"queue\":{\"size_per_bucket\":\"auto\"}}", "queue"), "queue");
        WorkloadGroup updated = WorkloadGroup.updateExistingWorkloadGroup(strict, update);
        assertEquals("auto", updated.getMutableWorkloadGroupFragment().getQueue().get("size_per_bucket"));
        assertEquals("30s", updated.getMutableWorkloadGroupFragment().getQueue().get("timeout"));
    }

    public void testQueueNullFromXContentClearsQueue() throws IOException {
        String json = "{\"_id\":\"test_id\",\"name\":\"test\",\"resiliency_mode\":\"enforced\","
            + "\"resource_limits\":{\"memory\":0.5},"
            + "\"queue\":null,"
            + "\"updated_at\":1720047207}";
        XContentParser parser = createParser(JsonXContent.jsonXContent, json);
        WorkloadGroup.Builder builder = WorkloadGroup.Builder.fromXContent(parser);
        MutableWorkloadGroupFragment fragment = builder.getMutableWorkloadGroupFragment();
        assertTrue(fragment.getQueue().isEmpty());
    }

    public void testStoredQueueDropsNullValues() throws IOException {
        // A null value only means "clear this key" during an update merge, so a stored queue never keeps one: on create,
        // the bag is left empty and is not emitted at all.
        WorkloadGroup created = parseCreate(
            "{\"resiliency_mode\":\"enforced\",\"resource_limits\":{\"memory\":0.5},\"throttling\":{\"node_limit\":5},"
                + "\"queue\":{\"size_per_bucket\":null}}"
        );
        assertTrue(created.getMutableWorkloadGroupFragment().getQueue().isEmpty());
        XContentBuilder createdXContent = JsonXContent.contentBuilder();
        created.toXContent(createdXContent, ToXContent.EMPTY_PARAMS);
        assertFalse(createdXContent.toString(), createdXContent.toString().contains("queue"));

        // The gateway read drops it too, and keeps every other key, including one this version does not know.
        String json = "{\"_id\":\"test_id\",\"name\":\"test\",\"resiliency_mode\":\"enforced\","
            + "\"resource_limits\":{\"memory\":0.5},\"throttling\":{\"node_limit\":5},"
            + "\"queue\":{\"size_per_bucket\":null,\"timeout\":\"30s\"},\"updated_at\":1720047207}";
        WorkloadGroup read = WorkloadGroup.fromXContent(createParser(JsonXContent.jsonXContent, json));
        Settings queue = read.getMutableWorkloadGroupFragment().getQueue();
        assertFalse(queue.keySet().contains("size_per_bucket"));
        assertEquals("30s", queue.get("timeout"));
        XContentBuilder readXContent = JsonXContent.contentBuilder();
        read.toXContent(readXContent, ToXContent.EMPTY_PARAMS);
        assertTrue(readXContent.toString(), readXContent.toString().contains("\"queue\":{\"timeout\":\"30s\"}"));
    }

    // A parser positioned on the value of the top-level field {@code field} in {@code json}.
    private XContentParser parserFor(String json, String field) {
        try {
            XContentParser parser = createParser(JsonXContent.jsonXContent, json);
            parser.nextToken(); // START_OBJECT
            parser.nextToken(); // FIELD_NAME
            assertEquals(field, parser.currentName());
            parser.nextToken(); // the value
            return parser;
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }
}
