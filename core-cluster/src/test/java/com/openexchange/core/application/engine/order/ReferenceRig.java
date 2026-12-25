// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.ReferencePriceRefusal;
import com.openexchange.core.domain.commands.ReferencePriceConfigSetCommand;

import static org.junit.Assert.assertEquals;

/** The reference price commands over an {@link OrderRig}, with settings every test shares; times are in microseconds. */
final class ReferenceRig {

    static final long ONE = OrderRig.ONE;
    static final long SECOND = 1_000_000L;
    static final int MKT = 1;
    static final int SOURCE = 7;
    static final long MAX_AGE = 10 * SECOND;
    static final long MAX_SKEW = 2 * SECOND;
    /** 1 %. */
    static final int STEP_BPS = 100;
    static final int STEP_CONFIRM = 3;
    static final long A = 11;
    static final long B = 12;

    final OrderRig r;
    private long corr = 9_000;

    ReferenceRig() {
        this(OrderRig.open());
    }

    ReferenceRig(final OrderRig r) {
        this.r = r;
        r.now = 1_700_000_000L * SECOND;
    }

    /** Valid settings of {@code market} at {@code version}: RECORD with this class's constants. */
    static ReferencePriceConfigSetCommand settings(final int market, final long version) {
        final ReferencePriceConfigSetCommand c = new ReferencePriceConfigSetCommand();
        c.configVersion = version;
        c.marketId = market;
        c.mode = ReferencePrice.MODE_RECORD;
        c.sourceId = SOURCE;
        c.maxAgeUs = MAX_AGE;
        c.stepBps = STEP_BPS;
        c.stepConfirm = STEP_CONFIRM;
        c.maxSkewUs = MAX_SKEW;
        return c;
    }

    CoreEngineEvent.AdminAck send(final ReferencePriceConfigSetCommand c) {
        c.correlationId = ++corr;
        r.markNow();
        r.engine.referencePrices().applyConfigSet(c, r.now);
        final CoreEngineEvent.AdminAck ack = (CoreEngineEvent.AdminAck) r.events().get(0);
        assertEquals(corr, ack.correlationId());
        assertEquals(82, ack.refTemplateId());
        return ack;
    }

    void accept(final ReferencePriceConfigSetCommand c) {
        assertEquals(new CoreEngineEvent.AdminAck(corr + 1, 82, AdminResult.ACCEPTED, CoreRejectReason.NONE.code(), c.configVersion),
                send(c));
    }

    ReferencePriceRefusal entry(final long sender, final int market, final int source, final int state, final long price,
                                final long timeUs, final long ageUs) {
        r.markNow();
        r.engine.referencePrices().begin(r.now);
        r.engine.referencePrices().entry(sender, market, source, state, state == ReferencePrice.STATE_LIVE ? 3 : 0, price, timeUs,
                ageUs);
        r.engine.referencePrices().end(++corr);
        assertEquals("one answer, nothing else", 1, r.events().size());
        final CoreEngineEvent.ReferencePriceAck ack = (CoreEngineEvent.ReferencePriceAck) r.events().get(0);
        final boolean taken = ack.firstReason() == ReferencePriceRefusal.NONE;
        assertEquals(new CoreEngineEvent.ReferencePriceAck(corr, taken ? 1 : 0, taken ? 0 : 1, taken ? 0 : market, ack.firstReason()),
                ack);
        return ack.firstReason();
    }

    /** A live price of market {@link #MKT} the sender made just now. */
    ReferencePriceRefusal price(final long sender, final long price) {
        return entry(sender, MKT, SOURCE, ReferencePrice.STATE_LIVE, price, r.now, 0);
    }

    ReferencePriceRefusal none(final long sender) {
        return entry(sender, MKT, SOURCE, ReferencePrice.STATE_NONE, 0, r.now, 0);
    }

    ReferencePrice stored(final int market) {
        return r.orders.market(market).reference;
    }

    ReferencePrice stored() {
        return stored(MKT);
    }

    boolean live() {
        return stored().live(r.now);
    }
}
