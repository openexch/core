// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.metrics;

import com.openexchange.core.application.engine.CoreEngine;
import org.junit.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** The capacity series: the names other programs read, and a heap figure from the last collection. */
public class CapacityMetricsTest {

    @Test
    public void theSeriesAndTheirNames() {
        final CapacityMetrics metrics = new CapacityMetrics(new CoreEngine(
                com.openexchange.cluster.time.ClusterTime.of(java.util.concurrent.TimeUnit.MICROSECONDS)));
        final List<String> levels = List.of("core_accounts", "core_accounts_limit", "core_accounts_locked", "core_open_orders", "core_open_orders_parked",
                "core_open_orders_limit", "core_remembered_requests", "core_remembered_requests_limit", "core_heap_live_bytes",
                "core_heap_max_bytes");
        assertEquals("the replica", levels, names(metrics.levels()));
        final List<String> all = new java.util.ArrayList<>(levels);
        all.addAll(List.of("core_limit_refusals_total{limit=\"users\"}", "core_limit_refusals_total{limit=\"open_orders\"}",
                "core_limit_refusals_total{limit=\"remembered_requests\"}"));
        assertEquals("a member", all, names(metrics.text()));
    }

    private static List<String> names(final String text) {
        return Arrays.stream(text.split("\n")).filter(l -> !l.startsWith("#")).map(l -> l.substring(0, l.lastIndexOf(' '))).toList();
    }

    @Test
    public void theLiveHeapFollowsWhatACollectionLeft() {
        System.gc();
        final long before = CapacityMetrics.heapLiveBytes();
        assertTrue("a collection has run", before > 0);
        final byte[][] kept = new byte[64][1 << 20];
        System.gc();
        final long with = CapacityMetrics.heapLiveBytes();
        assertTrue(before + " to " + with, with - before > 48L << 20 && with <= Runtime.getRuntime().maxMemory());
        assertEquals(64, kept.length);
    }
}
