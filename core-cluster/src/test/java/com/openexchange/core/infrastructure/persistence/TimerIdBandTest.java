// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import org.junit.Test;

import static com.openexchange.core.infrastructure.persistence.CoreLogApplier.EGRESS_DRAIN_TIMER_BASE;
import static com.openexchange.core.infrastructure.persistence.CoreLogApplier.LIVENESS_TIMER_BASE;
import static com.openexchange.core.infrastructure.persistence.CoreLogApplier.START_CHECK_TIMER_BASE;
import static com.openexchange.core.infrastructure.persistence.CoreLogApplier.SWEEP_TIMER_BASE;
import static com.openexchange.core.infrastructure.persistence.CoreLogApplier.TIMER_DRAIN;
import static com.openexchange.core.infrastructure.persistence.CoreLogApplier.TIMER_ID_TERM_STRIDE;
import static com.openexchange.core.infrastructure.persistence.CoreLogApplier.TIMER_LIVENESS;
import static com.openexchange.core.infrastructure.persistence.CoreLogApplier.TIMER_START_CHECK;
import static com.openexchange.core.infrastructure.persistence.CoreLogApplier.TIMER_SWEEP;
import static com.openexchange.core.infrastructure.persistence.CoreLogApplier.timerId;
import static com.openexchange.core.infrastructure.persistence.CoreLogApplier.timerKind;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Every per-term timer id stays in its own kind's band up to the band's last term, and {@link CoreLogApplier#timerId}
 * refuses the first term past it instead of handing out an id another kind owns (or an overflowed one).
 */
public class TimerIdBandTest {

    private static final long DRAIN_LAST_TERM = 998_999_999L;
    private static final long LIVENESS_LAST_TERM = 999_999_999L;
    private static final long SWEEP_LAST_TERM = 999_999_999L;

    @Test
    public void eachKindClassifiesAsItselfUpToItsLastTerm() {
        for (final long term : new long[] {0, 1, 5, 1_000_000L, DRAIN_LAST_TERM}) {
            assertEquals("drain term " + term, TIMER_DRAIN, timerKind(timerId(EGRESS_DRAIN_TIMER_BASE, term)));
        }
        for (final long term : new long[] {0, 1, 5, 1_000_000L, DRAIN_LAST_TERM, LIVENESS_LAST_TERM}) {
            assertEquals("liveness term " + term, TIMER_LIVENESS, timerKind(timerId(LIVENESS_TIMER_BASE, term)));
        }
        for (final long term : new long[] {0, 1, 5, 1_000_000L, LIVENESS_LAST_TERM, SWEEP_LAST_TERM}) {
            assertEquals("sweep term " + term, TIMER_SWEEP, timerKind(timerId(SWEEP_TIMER_BASE, term)));
            assertEquals("start check term " + term, TIMER_START_CHECK, timerKind(timerId(START_CHECK_TIMER_BASE, term)));
        }
    }

    @Test
    public void aLivenessIdNeverClassifiesAsSweepOrDrain() {
        assertEquals(TIMER_LIVENESS, timerKind(LIVENESS_TIMER_BASE));
        assertEquals(TIMER_LIVENESS, timerKind(SWEEP_TIMER_BASE - 1));
        assertEquals(TIMER_DRAIN, timerKind(LIVENESS_TIMER_BASE - 1));
        assertEquals(TIMER_SWEEP, timerKind(SWEEP_TIMER_BASE));
        final long last = timerId(LIVENESS_TIMER_BASE, LIVENESS_LAST_TERM);
        assertTrue("the last liveness id is below the sweep base", last < SWEEP_TIMER_BASE);
        assertTrue("one stride more would reach the sweep band", last + TIMER_ID_TERM_STRIDE >= SWEEP_TIMER_BASE);
    }

    @Test
    public void aTermPastItsBandIsRefused() {
        final IllegalStateException drain = assertThrows(IllegalStateException.class,
                () -> timerId(EGRESS_DRAIN_TIMER_BASE, DRAIN_LAST_TERM + 1));
        assertTrue(drain.getMessage(), drain.getMessage().contains("[TIMER-ID]"));
        assertThrows(IllegalStateException.class, () -> timerId(LIVENESS_TIMER_BASE, LIVENESS_LAST_TERM + 1));
        assertThrows(IllegalStateException.class, () -> timerId(SWEEP_TIMER_BASE, SWEEP_LAST_TERM + 1));
        assertThrows(IllegalStateException.class, () -> timerId(START_CHECK_TIMER_BASE, SWEEP_LAST_TERM + 1));
        assertThrows(IllegalStateException.class, () -> timerId(SWEEP_TIMER_BASE, Long.MAX_VALUE));
        assertThrows(IllegalArgumentException.class, () -> timerId(LIVENESS_TIMER_BASE, -1));
        assertThrows(IllegalArgumentException.class, () -> timerId(42, 0));
    }
}
