// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.ConfigKind;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.HaltedBy;
import com.openexchange.core.domain.ReferencePriceRefusal;
import com.openexchange.core.domain.commands.ReferencePriceConfigSetCommand;
import org.junit.Test;

import java.util.List;
import java.util.function.Consumer;

import static com.openexchange.core.application.engine.order.ReferenceRig.A;
import static com.openexchange.core.application.engine.order.ReferenceRig.B;
import static com.openexchange.core.application.engine.order.ReferenceRig.MKT;
import static com.openexchange.core.application.engine.order.ReferenceRig.ONE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** The reference price settings of a market, and who holds a market halted. */
public class ReferencePriceConfigTest {

    private final ReferenceRig f = new ReferenceRig();
    private long version;

    private void valid(final String what, final Consumer<ReferencePriceConfigSetCommand> change) {
        final ReferencePriceConfigSetCommand c = ReferenceRig.settings(MKT, ++version);
        change.accept(c);
        assertEquals(what, AdminResult.ACCEPTED, f.send(c).result());
    }

    private void invalid(final String what, final Consumer<ReferencePriceConfigSetCommand> change) {
        final ReferencePriceConfigSetCommand c = ReferenceRig.settings(MKT, version + 1);
        change.accept(c);
        final CoreEngineEvent.AdminAck ack = f.send(c);
        assertEquals(what, AdminResult.REJECTED, ack.result());
        assertEquals(what, CoreRejectReason.INVALID.code(), ack.reason());
        assertEquals(what + ": nothing but the answer", 1, f.r.events().size());
        assertEquals(what + ": nothing stored", version, f.stored().configVersion);
    }

    @Test
    public void everyMarketIsOffUntilItIsSwitchedOn() {
        for (int m = 1; m < f.r.engine.coreConfig().marketSlots(); m++) {
            assertTrue(f.stored(m).untouched());
            assertEquals(ReferencePrice.MODE_OFF, f.stored(m).mode);
        }
        f.accept(ReferenceRig.settings(MKT, 1));
        assertEquals("the answer, then everybody learns it",
                new CoreEngineEvent.ConfigApplied(ConfigKind.REFERENCE, MKT, 1), f.r.events().get(1));
        final ReferencePrice p = f.stored();
        assertEquals(ReferencePrice.MODE_RECORD, p.mode);
        assertEquals(ReferenceRig.SOURCE, p.sourceId);
        assertEquals(ReferenceRig.MAX_AGE, p.maxAge);
        assertEquals(ReferenceRig.MAX_SKEW, p.maxSkew);
        assertEquals(ReferenceRig.STEP_BPS, p.stepBps);
        assertEquals(ReferenceRig.STEP_CONFIRM, p.stepConfirm);
        assertTrue("only this market", f.stored(2).untouched());
    }

    @Test
    public void everyFieldIsBoundedAndAFieldWithoutARuleMustBeZero() {
        valid("lowest", c -> { c.sourceId = 1; c.maxAgeUs = 1_000_000; c.stepBps = 1; c.stepConfirm = 1; c.maxSkewUs = 0; });
        valid("highest", c -> {
            c.sourceId = Integer.MAX_VALUE; c.maxAgeUs = 300_000_000; c.stepBps = 10_000; c.stepConfirm = 100; c.maxSkewUs = 60_000_000;
        });
        for (final int bad : new int[] {2, 3, 255}) {
            invalid("mode " + bad, c -> c.mode = bad);
        }
        for (final int bad : new int[] {0, -1}) {
            invalid("sourceId " + bad, c -> c.sourceId = bad);
        }
        for (final long bad : new long[] {Long.MIN_VALUE, 0, 999_999, 300_000_001, Long.MAX_VALUE}) {
            invalid("maxAge " + bad, c -> c.maxAgeUs = bad);
        }
        for (final int bad : new int[] {-1, 0, 10_001}) {
            invalid("stepBps " + bad, c -> c.stepBps = bad);
        }
        for (final int bad : new int[] {-1, 0, 101}) {
            invalid("stepConfirm " + bad, c -> c.stepConfirm = bad);
        }
        for (final long bad : new long[] {-1, 60_000_001, Long.MAX_VALUE}) {
            invalid("maxSkew " + bad, c -> c.maxSkewUs = bad);
        }
        for (final int bad : new int[] {-1, 1}) {
            invalid("collarBps", c -> c.collarBps = bad);
            invalid("haltBps", c -> c.haltBps = bad);
            invalid("haltTrades", c -> c.haltTrades = bad);
        }
        for (final int bad : new int[] {1, 2, 255}) {
            invalid("required", c -> c.required = bad);
        }
    }

    @Test
    public void switchingOffNeedsNoNumbersAndTakesNoWrongOnes() {
        valid("on", c -> { });
        invalid("off with a bad age", c -> { c.mode = 0; c.maxAgeUs = 1; });
        invalid("off with a bad source", c -> { c.mode = 0; c.sourceId = -1; });
        invalid("off with a later field", c -> { c.mode = 0; c.collarBps = 1; });
        valid("off, all zero", c -> { c.mode = 0; c.sourceId = 0; c.maxAgeUs = 0; c.stepBps = 0; c.stepConfirm = 0; c.maxSkewUs = 0; });
        assertEquals(ReferencePriceRefusal.OFF, f.price(A, 100 * ONE));
        valid("off, numbers kept", c -> c.mode = 0);
    }

    @Test
    public void theVersionOnlyRises() {
        final ReferencePriceConfigSetCommand zero = ReferenceRig.settings(MKT, 0);
        assertEquals("0 is no version", AdminResult.STALE, f.send(zero).result());
        f.accept(ReferenceRig.settings(MKT, 5));
        assertEquals(AdminResult.DUPLICATE, f.send(ReferenceRig.settings(MKT, 5)).result());
        assertEquals("a duplicate tells nobody", 1, f.r.events().size());
        final ReferencePriceConfigSetCommand other = ReferenceRig.settings(MKT, 5);
        other.stepBps++;
        assertEquals("the same version, other settings", AdminResult.STALE, f.send(other).result());
        final CoreEngineEvent.AdminAck stale = f.send(ReferenceRig.settings(MKT, 4));
        assertEquals(AdminResult.STALE, stale.result());
        assertEquals("the answer names the stored version", 5L, stale.configVersion());
        assertEquals(ReferenceRig.STEP_BPS, f.stored().stepBps);
        f.accept(ReferenceRig.settings(MKT, 0xFFFF_FFFEL));
    }

    @Test
    public void anUnknownMarketAndACoreWithoutItsGenesisRefuse() {
        for (final int unknown : new int[] {-1, 0, 6}) {
            final CoreEngineEvent.AdminAck ack = f.send(ReferenceRig.settings(unknown, 1));
            assertEquals(AdminResult.REJECTED, ack.result());
            assertEquals(CoreRejectReason.UNKNOWN_MARKET.code(), ack.reason());
        }
        final CoreEngine bare = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        final RecordingCoreSink sink = new RecordingCoreSink();
        bare.setEventSink(sink);
        bare.referencePrices().applyConfigSet(ReferenceRig.settings(MKT, 1), 1);
        assertFalse(sink.events().stream().anyMatch(e -> e instanceof CoreEngineEvent.ConfigApplied));
        assertEquals(1L, bare.unconfiguredRefusedCount());
    }

    @Test
    public void anotherSourceOrModeEndsThePriceTheCandidateAndTheFollowing() {
        for (final boolean source : new boolean[] {true, false}) {
            valid("on", c -> { });
            f.r.advance(1);
            assertEquals(ReferencePriceRefusal.NONE, f.price(A, 100 * ONE));
            f.r.advance(1);
            assertEquals(ReferencePriceRefusal.STEP_PENDING, f.price(A, 150 * ONE));
            valid("changed", c -> {
                if (source) {
                    c.sourceId++;
                } else {
                    c.mode = 0;
                }
            });
            final ReferencePrice p = f.stored();
            assertEquals(ReferencePrice.STATE_EMPTY, p.state);
            assertEquals(0L, p.price);
            assertEquals(0L, p.priceTime);
            assertEquals(0L, p.validUntil);
            assertEquals(ReferencePrice.NOBODY, p.followed);
            assertFalse(p.hasCandidate());
            assertEquals(0L, p.candidateTime);
        }
    }

    @Test
    public void otherSettingsKeepThePriceAndJudgeTheNextEntry() {
        valid("on", c -> { });
        assertEquals(ReferencePriceRefusal.NONE, f.price(A, 100 * ONE));
        for (int i = 0; i < 2; i++) {
            f.r.advance(1);
            assertEquals(ReferencePriceRefusal.STEP_PENDING, f.price(A, 150 * ONE));
        }
        valid("fewer confirmations", c -> c.stepConfirm = 1);
        assertEquals(100 * ONE, f.stored().price);
        assertEquals(1, f.stored().candidateCount);
        assertEquals(ReferencePriceRefusal.NOT_FOLLOWED, f.price(B, 100 * ONE));
        f.r.advance(1);
        assertEquals(ReferencePriceRefusal.NONE, f.price(A, 150 * ONE));
        assertEquals(150 * ONE, f.stored().price);
    }

    // ---------------------------------------------------------------- who halts a market

    @Test
    public void aBreakerCommandWithAnotherReasonIsRefused() {
        f.r.markNow();
        f.r.orders.refuseCircuitBreakerReason(5, f.r.now);
        assertEquals(List.of(new CoreEngineEvent.AdminAck(5, 72, AdminResult.REJECTED, CoreRejectReason.INVALID.code(), 0)),
                f.r.events());
        assertEquals(HaltedBy.NONE, f.r.orders.market(MKT).haltedBy);
    }

    @Test
    public void anOperatorTakesOverAnAutomaticHaltAndNothingReopens() {
        final MarketRisk m = f.r.orders.market(MKT);
        m.haltedBy = HaltedBy.AUTOMATIC; // no rule of this build sets it
        final long reopened = f.r.orders.reopenedCount();
        f.r.markNow();
        f.r.orders.applyCircuitBreaker(6, MKT, true, f.r.now);
        assertEquals(new CoreEngineEvent.AdminAck(6, 72, AdminResult.ACCEPTED, 0, 0), f.r.events().get(0));
        final CoreEngineEvent.AdmissionState state = f.r.events().stream()
                .filter(CoreEngineEvent.AdmissionState.class::isInstance).map(CoreEngineEvent.AdmissionState.class::cast)
                .findFirst().orElseThrow();
        assertEquals("everybody learns who holds it now", HaltedBy.OPERATOR, state.haltedBy());
        assertEquals(HaltedBy.OPERATOR, m.haltedBy);
        assertEquals(reopened, f.r.orders.reopenedCount());

        f.r.markNow();
        f.r.orders.applyCircuitBreaker(7, MKT, true, f.r.now);
        assertEquals("its own halt again", AdminResult.DUPLICATE, ((CoreEngineEvent.AdminAck) f.r.events().get(0)).result());
        m.haltedBy = HaltedBy.AUTOMATIC;
        f.r.orders.applyCircuitBreaker(8, MKT, false, f.r.now);
        assertEquals("a reset ends either halt", HaltedBy.NONE, m.haltedBy);
    }
}
