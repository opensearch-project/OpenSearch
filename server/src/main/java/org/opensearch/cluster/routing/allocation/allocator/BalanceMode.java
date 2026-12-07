/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation.allocator;

import java.util.Locale;

/**
 * Selects the scale of the shard and per-index terms of {@link BalancedShardsAllocator.WeightFunction}. The
 * lower-cased names are the values of the {@link BalancedShardsAllocator#BALANCE_MODE_SETTING} cluster setting,
 * whose documentation describes both modes and their interaction with
 * {@link BalancedShardsAllocator#THRESHOLD_SETTING} in full.
 *
 * @opensearch.internal
 */
public enum BalanceMode {
    /**
     * The shard and per-index terms are shard-count deviations from the per-node average. This is the default and,
     * while {@link BalancedShardsAllocator#DISK_USAGE_BALANCE_FACTOR_SETTING} is zero, the historical behavior.
     */
    COUNT,

    /**
     * The shard and per-index terms are divided by their per-node average, which makes them relative deviations like
     * the disk-usage term, so that all three balance factors act on one scale.
     */
    RATIO;

    public static BalanceMode parse(String strValue) {
        if (strValue == null) {
            return null;
        }
        try {
            return BalanceMode.valueOf(strValue.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                "Illegal value ["
                    + strValue
                    + "] for ["
                    + BalancedShardsAllocator.BALANCE_MODE_SETTING.getKey()
                    + "]; accepted values are [count, ratio]"
            );
        }
    }

    @Override
    public String toString() {
        return name().toLowerCase(Locale.ROOT);
    }
}
