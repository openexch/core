// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.infrastructure.Logger;

import java.util.function.BooleanSupplier;

/**
 * How far the match engine's cluster time is ahead of this core's, as the answers to creates show it. The time limit of
 * an immediate order is written in core time and judged in match time, so clocks that differ move the limit.
 *
 * <p>With c the core time of the create, m the match time in its answer and r the core time at which the answer is
 * applied, match is ahead by at least m - r and at most m - c. The tightest bounds of a window of ten seconds of core
 * time are published when the window ends.</p>
 *
 * <p>This is what one member saw while it was live: a member that replays its log after a start takes no notice, or old
 * faults would be told again. It is not in the snapshot and not in the state hash, and nothing in the engine reads it.</p>
 */
public final class MatchClock {

    /** The window, and the least time between two log lines. */
    static final long WINDOW_US = 10_000_000L;

    private static final Logger LOG = Logger.getLogger(MatchClock.class);

    /** Match is ahead by at least {@code minUs} and at most {@code maxUs}; negative when it is behind. */
    public record Bounds(long minUs, long maxUs) { }

    private BooleanSupplier live = () -> false;

    /** The unit of every time that comes from the core; what the match engine sends is in microseconds. */
    private ClusterTime time;
    private long windowEndUs;
    private long minUs = Long.MIN_VALUE;
    private long maxUs = Long.MAX_VALUE;
    private Bounds lastWindow;
    private long wronglyLate;
    private long loggedAtUs = -WINDOW_US;

    void bindClusterTime(final ClusterTime bound) {
        time = bound;
    }

    /** Set by the member that applies the log; every other user of the engine sees nothing here. */
    public void liveWhen(final BooleanSupplier live) {
        this.live = live;
    }

    /** Every movement of the log time, before the entry that moved it is applied. */
    public void logTime(final long now) {
        if (time == null) {
            return; // nothing is answered before the unit is known
        }
        final long nowUs = time.toMicros(now);
        if (nowUs < windowEndUs) {
            return;
        }
        final boolean endsNow = nowUs - windowEndUs < WINDOW_US; // else a whole window without an entry lies between
        lastWindow = endsNow && maxUs != Long.MAX_VALUE ? new Bounds(minUs, maxUs) : null;
        windowEndUs = (nowUs / WINDOW_US + 1) * WINDOW_US;
        minUs = Long.MIN_VALUE;
        maxUs = Long.MAX_VALUE;
    }

    /** The answer to the CREATE of {@code o}, which carries the match time {@code meTimeUs}. */
    void answered(final CoreOrder o, final long meTimeUs, final long now) {
        if (meTimeUs <= 0 || OrderEngine.isTriggered(o.orderType) || !live.getAsBoolean()) {
            return; // the create of a stop is sent when it fires, not when it was taken
        }
        minUs = Math.max(minUs, meTimeUs - time.toMicros(now));
        maxUs = Math.min(maxUs, meTimeUs - time.toMicros(o.createdAtUs));
    }

    /** Match refused {@code o} as too late. Before the limit has passed here, only a clock can be the cause. */
    void tooLate(final CoreOrder o, final long meTimeUs, final long now) {
        final long nowUs = time.toMicros(now);
        final long ageUs = nowUs - time.toMicros(o.createdAtUs);
        if (ageUs >= DispatchRule.Behaviour5.EXECUTE_WITHIN_US || OrderEngine.isTriggered(o.orderType)
                || !live.getAsBoolean()) {
            return;
        }
        wronglyLate++;
        if (nowUs - loggedAtUs >= WINDOW_US) {
            loggedAtUs = nowUs;
            LOG.error("the match engine refused order %d as too late %d us after this core took it, before its limit: the"
                    + " clocks of the two clusters differ, match is at least %d us ahead (%d orders since this member is live)",
                    o.orderId, ageUs, meTimeUs - nowUs, wronglyLate);
        }
    }

    /** The bounds of the last full window; null when no create was answered in it. */
    public Bounds lastWindow() {
        return lastWindow;
    }

    /** Orders refused as too late before their limit. */
    public long wronglyLate() {
        return wronglyLate;
    }
}
