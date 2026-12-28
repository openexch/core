// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.config;

/**
 * How often each bound of the limits record refused a request on this node since it started. Node-local: not in the snapshot,
 * and no decision reads it. The service thread writes it, the scrape reads it.
 *
 * <p>A restarted node applies old log entries again. They are told apart by their cluster time: only a refusal at or after
 * {@link #countFrom} counts, and the host sets that to its own clock at the start. Before it is set nothing counts, so an
 * offline replay or a scratch engine counts nothing.</p>
 */
public final class LimitRefusals {

    private long from = Long.MAX_VALUE;
    private long users;
    private long openOrders;
    private long rememberedRequests;

    /** @param clusterTime the start of this node, in the cluster's time unit */
    public void countFrom(final long clusterTime) {
        from = clusterTime;
    }

    public void user(final long now) {
        if (now >= from) {
            users++;
        }
    }

    public void openOrder(final long now) {
        if (now >= from) {
            openOrders++;
        }
    }

    public void rememberedRequest(final long now) {
        if (now >= from) {
            rememberedRequests++;
        }
    }

    public long users() {
        return users;
    }

    public long openOrders() {
        return openOrders;
    }

    public long rememberedRequests() {
        return rememberedRequests;
    }
}
