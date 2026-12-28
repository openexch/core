// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.metrics;

import com.openexchange.core.application.engine.CoreEngine;
import com.sun.management.GarbageCollectorMXBean;
import com.sun.management.GcInfo;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryPoolMXBean;
import java.lang.management.MemoryType;
import java.lang.management.MemoryUsage;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * How full this process is: the three bounds of the limits record with what is in use, what they refused here, and the heap.
 * The replica serves the same series without the refusals: it reads no clock, so it cannot tell a refusal of now from one in an
 * old log entry, and the members count the same ones. Read per scrape on the caller's thread from plain counts; nothing runs
 * between scrapes.
 */
public final class CapacityMetrics {

    private static final List<GarbageCollectorMXBean> COLLECTORS =
            ManagementFactory.getPlatformMXBeans(GarbageCollectorMXBean.class).stream()
                    .filter(b -> !b.getName().endsWith("Pauses")) // ZGC: a pause ends in the middle of a collection
                    .toList();
    private static final Set<String> HEAP_POOLS = ManagementFactory.getMemoryPoolMXBeans().stream()
            .filter(p -> p.getType() == MemoryType.HEAP).map(MemoryPoolMXBean::getName).collect(Collectors.toUnmodifiableSet());

    private final CoreEngine engine;

    public CapacityMetrics(final CoreEngine engine) {
        this.engine = engine;
    }

    /** Every series: what a member serves. */
    public String text() {
        final StringBuilder sb = new StringBuilder(2048);
        levels(sb);
        refusals(sb);
        return sb.toString();
    }

    /** The series without the refusals: what the replica serves. */
    public String levels() {
        final StringBuilder sb = new StringBuilder(2048);
        levels(sb);
        return sb.toString();
    }

    private void levels(final StringBuilder sb) {
        gauge(sb, "core_accounts", "Users with an account (never shrinks; only a first deposit makes one)",
                engine.accountCount());
        gauge(sb, "core_accounts_limit", "maxUsers of the limits record (0 before one is recorded)", engine.limits().maxUsers());
        gauge(sb, "core_accounts_locked", "Accounts whose withdrawals or new orders an operator blocked", engine.lockedAccounts());
        gauge(sb, "core_open_orders", "Orders of all users that hold a place: the live ones, and the ended ones whose release the"
                + " matching engine has not confirmed", engine.orders().openOrderPlaces());
        gauge(sb, "core_open_orders_parked", "Ended orders whose place is held until an operator acts: the matching engine reported"
                + " a leg of them that still rests", engine.orders().backlogParked());
        gauge(sb, "core_open_orders_limit", "maxOpenOrders of the limits record (0 before one is recorded)",
                engine.limits().maxOpenOrders());
        gauge(sb, "core_remembered_requests", "Remembered requests of all users, order and money",
                engine.orders().requests().size());
        gauge(sb, "core_remembered_requests_limit", "maxRememberedRequests of the limits record, without the reserve on top (0"
                + " before one is recorded)", engine.limits().maxRememberedRequests());
        gauge(sb, "core_heap_live_bytes", "Heap in use when the last collection of any kind ended (-1 = none has run)",
                heapLiveBytes());
        gauge(sb, "core_heap_max_bytes", "The largest heap this process may use", Runtime.getRuntime().maxMemory());
    }

    private void refusals(final StringBuilder sb) {
        final String refusals = "core_limit_refusals_total";
        head(sb, refusals, "Requests this node refused at a bound of the limits record since its start; log entries from before"
                + " the start are not counted", "counter");
        sb.append(refusals).append("{limit=\"users\"} ").append(engine.limitRefusals().users()).append('\n');
        sb.append(refusals).append("{limit=\"open_orders\"} ").append(engine.limitRefusals().openOrders()).append('\n');
        sb.append(refusals).append("{limit=\"remembered_requests\"} ").append(engine.limitRefusals().rememberedRequests())
                .append('\n');
    }

    /** Bytes in use when the last collection of any kind ended; -1 while none has. */
    static long heapLiveBytes() {
        GcInfo last = null;
        for (final GarbageCollectorMXBean collector : COLLECTORS) {
            final GcInfo info = collector.getLastGcInfo();
            if (info != null && (last == null || info.getEndTime() > last.getEndTime())) {
                last = info;
            }
        }
        if (last == null) {
            return -1;
        }
        long used = 0;
        for (final Map.Entry<String, MemoryUsage> pool : last.getMemoryUsageAfterGc().entrySet()) {
            if (HEAP_POOLS.contains(pool.getKey())) {
                used += pool.getValue().getUsed();
            }
        }
        return used;
    }

    private static void gauge(final StringBuilder sb, final String name, final String help, final long value) {
        head(sb, name, help, "gauge");
        sb.append(name).append(' ').append(value).append('\n');
    }

    private static void head(final StringBuilder sb, final String name, final String help, final String type) {
        sb.append("# HELP ").append(name).append(' ').append(help).append('\n');
        sb.append("# TYPE ").append(name).append(' ').append(type).append('\n');
    }
}
