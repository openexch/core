// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.HaltedBy;
import com.openexchange.core.domain.ReferencePriceRefusal;
import com.openexchange.core.domain.commands.ReferencePriceConfigSetCommand;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static com.openexchange.core.application.engine.order.ReferencePrice.STATE_LIVE;
import static com.openexchange.core.application.engine.order.ReferenceRig.A;
import static com.openexchange.core.application.engine.order.ReferenceRig.B;
import static com.openexchange.core.application.engine.order.ReferenceRig.MAX_AGE;
import static com.openexchange.core.application.engine.order.ReferenceRig.ONE;
import static com.openexchange.core.application.engine.order.ReferenceRig.SOURCE;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** The outside price on a snapshot: a restored core goes on as the one that wrote it, and no changed byte is ignored. */
public class ReferencePriceSnapshotTest {

    private static final int HALTED_BY = 116;
    private static final int LAST_TRADE_TIME = 126;
    private static final int REFERENCE = 134;
    // inside the reference record
    private static final int CONFIG_VERSION = REFERENCE;
    private static final int MAX_AGE_AT = REFERENCE + 8;
    private static final int MAX_SKEW_AT = REFERENCE + 16;
    private static final int PRICE = REFERENCE + 24;
    private static final int PRICE_TIME = REFERENCE + 32;
    private static final int VALID_UNTIL = REFERENCE + 40;
    private static final int FOLLOWED = REFERENCE + 48;
    private static final int CANDIDATE_PRICE = REFERENCE + 56;
    private static final int CANDIDATE_TIME = REFERENCE + 64;
    private static final int TRADE_ID = REFERENCE + 72;
    private static final int SOURCE_ID = REFERENCE + 80;
    private static final int STEP_BPS = REFERENCE + 84;
    private static final int STEP_CONFIRM = REFERENCE + 88;
    private static final int CANDIDATE_COUNT = REFERENCE + 92;
    private static final int NO_RULE_YET = REFERENCE + 96; // five ints
    private static final int MODE = REFERENCE + 116;
    private static final int STATE = REFERENCE + 117;
    private static final int SOURCES = REFERENCE + 118;
    private static final int REQUIRED = REFERENCE + 119;

    /** 1: live with a waiting candidate; 2: stale, halted by an operator; 3: NONE; 4: off again; 5: live after a trade. */
    private final ReferenceRig f = new ReferenceRig();

    @Before
    public void story() {
        for (int m = 1; m <= 5; m++) {
            f.accept(ReferenceRig.settings(m, 1));
        }
        tick(5, 1, 500, 55);
        take(2, 200, 0);
        f.r.orders.applyCircuitBreaker(1, 2, true, f.r.now);
        f.r.advance(MAX_AGE + 1);
        take(1, 100, 0);
        take(3, 300, 0);
        take(4, 400, 0);
        take(5, 500, 0);
        f.r.advance(5);
        assertEquals(ReferencePriceRefusal.STEP_PENDING, send(1, A, 150));
        f.r.advance(5);
        assertEquals(ReferencePriceRefusal.STEP_PENDING, send(1, A, 151));
        assertEquals(ReferencePriceRefusal.NONE, f.entry(A, 3, SOURCE, ReferencePrice.STATE_NONE, 0, f.r.now, 0));
        final ReferencePriceConfigSetCommand off = ReferenceRig.settings(4, 2);
        off.mode = 0;
        f.accept(off);
        assertEquals(1, f.stored(1).candidateCount);
        assertFalse(f.stored(2).live(f.r.now));
        assertEquals(55L, f.stored(5).acceptedTradeId);
    }

    private void tick(final int market, final long version, final long price, final long tradeId) {
        f.r.orders.applyMarketTick(market, version, (price - 1) * ONE, (price + 1) * ONE, price * ONE, tradeId, V3Genesis.GENESIS_ID,
                f.r.now);
    }

    private ReferencePriceRefusal send(final int market, final long sender, final long price) {
        return f.entry(sender, market, SOURCE, STATE_LIVE, price * ONE, f.r.now, 0);
    }

    private void take(final int market, final long price, final long ageUs) {
        assertEquals(ReferencePriceRefusal.NONE, f.entry(A, market, SOURCE, STATE_LIVE, price * ONE, f.r.now, ageUs));
    }

    private static byte[] image(final CoreEngine engine) {
        final ExpandableArrayBuffer buffer = new ExpandableArrayBuffer();
        final int length = BalanceSnapshotCodec.serialize(engine, buffer, 0);
        return Arrays.copyOf(buffer.byteArray(), length);
    }

    private static CoreEngine restore(final byte[] image) {
        final CoreEngine fresh = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(image), 0, image.length, fresh);
        fresh.verifyRestoredInvariants();
        return fresh;
    }

    /** Where market {@code id}'s record starts. */
    private static int record(final byte[] image, final int id) {
        final UnsafeBuffer b = new UnsafeBuffer(image);
        int p = 8 + 7 * 8 + 1 + 1 + 4;
        while (b.getShort(p) != BalanceSnapshotCodec.SECTION_MARKET_STATE) {
            p += 6 + b.getInt(p + 2);
        }
        return p + 6 + 4 + id * MarketRisk.SNAPSHOT_BYTES;
    }

    private static String refusal(final byte[] image) {
        try {
            restore(image);
            return null;
        } catch (final IllegalStateException refused) {
            assertNotNull(refused.getMessage());
            return refused.getMessage();
        }
    }

    // ---------------------------------------------------------------- the same answers afterwards

    private static void price(final CoreEngine engine, final int market, final long sender, final long price, final long now) {
        engine.referencePrices().begin(now);
        engine.referencePrices().entry(sender, market, SOURCE, STATE_LIVE, 3, price * ONE, now, 0);
        engine.referencePrices().end(now);
    }

    @Test
    public void aRestoredCoreAnswersAsTheOneThatWroteTheImage() {
        final byte[] image = image(f.r.engine);
        final CoreEngine restored = restore(image);
        assertArrayEquals("the image of the restored core", image, image(restored));
        final RecordingCoreSink other = new RecordingCoreSink();
        restored.setEventSink(other);
        final List<List<CoreEngineEvent>> events = new ArrayList<>();
        for (final CoreEngine e : new CoreEngine[] {f.r.engine, restored}) {
            final RecordingCoreSink sink = e == restored ? other : f.r.sink;
            final int from = sink.events().size();
            long now = f.r.now;
            for (int i = 0; i < 2; i++) { // the candidate gets its second and third confirmation
                now += 5;
                price(e, 1, A, 151, now);
            }
            price(e, 2, B, 210, now); // a stale market changes hands
            price(e, 3, B, 310, now); // so does one without a price
            price(e, 4, A, 400, now);
            price(e, 5, B, 500, now); // a live one does not
            e.orders().applyCircuitBreaker(9, 2, true, now); // the operator's halt is still there
            e.orders().applyCircuitBreaker(10, 2, false, now);
            now += MAX_AGE;
            price(e, 5, B, 500, now);
            now++;
            price(e, 5, B, 500, now);
            events.add(List.copyOf(sink.events().subList(from, sink.events().size())));
        }
        assertEquals(events.get(0), events.get(1));
        final List<ReferencePriceRefusal> answers = events.get(1).stream()
                .filter(CoreEngineEvent.ReferencePriceAck.class::isInstance)
                .map(e -> ((CoreEngineEvent.ReferencePriceAck) e).firstReason()).toList();
        assertEquals(List.of(ReferencePriceRefusal.STEP_PENDING, ReferencePriceRefusal.NONE, ReferencePriceRefusal.NONE,
                ReferencePriceRefusal.NONE, ReferencePriceRefusal.OFF, ReferencePriceRefusal.NOT_FOLLOWED,
                ReferencePriceRefusal.NONE, ReferencePriceRefusal.NONE), answers);
        assertArrayEquals(image(f.r.engine), image(restored));
    }

    // ---------------------------------------------------------------- a changed byte

    @Test
    public void everyChangedByteIsRefusedOrRestoredNeverIgnored() {
        final byte[] image = image(f.r.engine);
        int refused = 0;
        int restored = 0;
        for (int market = 0; market <= 5; market++) {
            final int record = record(image, market);
            for (int at = LAST_TRADE_TIME - 9; at < MarketRisk.SNAPSHOT_BYTES; at++) {
                final int field = at == LAST_TRADE_TIME - 9 ? HALTED_BY : at;
                if (field >= LAST_TRADE_TIME - 8 && field < LAST_TRADE_TIME) {
                    continue; // the stops' trade id
                }
                for (final int flip : new int[] {0x01, 0x80, 0xFF}) {
                    final byte[] changed = image.clone();
                    changed[record + field] ^= (byte) flip;
                    final CoreEngine e;
                    try {
                        e = restore(changed);
                    } catch (final IllegalStateException expected) {
                        refused++;
                        continue;
                    }
                    restored++;
                    assertArrayEquals("market " + market + " byte " + field + " flip " + flip, changed, image(e));
                }
            }
        }
        assertTrue("both ends are exercised: " + refused + " refused, " + restored + " restored", refused > 1_000 && restored > 100);
    }

    private void refused(final int market, final int at, final long value, final int bytes) {
        final byte[] changed = image(f.r.engine);
        final UnsafeBuffer b = new UnsafeBuffer(changed);
        final int p = record(changed, market) + at;
        switch (bytes) {
            case 1 -> b.putByte(p, (byte) value);
            case 4 -> b.putInt(p, (int) value);
            default -> b.putLong(p, value);
        }
        final String text = refusal(changed);
        assertNotNull("market " + market + " offset " + at + " = " + value + " was restored", text);
        assertTrue(text, text.startsWith("balance snapshot MARKET_STATE section: market " + market));
    }

    @Test
    public void valuesNoCommandCouldLeaveAreRefused() {
        assertNull("the image itself is good", refusal(image(f.r.engine)));
        final long now = f.r.now;
        final long skew = 60_000_000L;
        for (int market = 0; market <= 5; market++) {
            for (int i = 0; i < 5; i++) {
                refused(market, NO_RULE_YET + 4 * i, 1, 4);
            }
            refused(market, REQUIRED, 1, 1);
            refused(market, MODE, 2, 1);
            refused(market, STATE, 3, 1);
            refused(market, HALTED_BY, HaltedBy.AUTOMATIC.code(), 1);
            refused(market, LAST_TRADE_TIME, now + 1, 8);
            refused(market, LAST_TRADE_TIME, -1, 8);
            refused(market, CONFIG_VERSION, -1, 8);
        }
        refused(0, CONFIG_VERSION, 1, 8);
        refused(1, LAST_TRADE_TIME, 1, 8); // no trade, but a time of one
        refused(1, CONFIG_VERSION, 0, 8);
        refused(1, CONFIG_VERSION, 0x1_0000_0000L, 8);
        for (final long bad : new long[] {0, 999_999, 300_000_001}) {
            refused(1, MAX_AGE_AT, bad, 8);
        }
        refused(1, MAX_SKEW_AT, -1, 8);
        refused(1, MAX_SKEW_AT, skew + 1, 8);
        refused(1, SOURCE_ID, 0, 4);
        refused(1, STEP_BPS, 0, 4);
        refused(1, STEP_BPS, 10_001, 4);
        refused(1, STEP_CONFIRM, 0, 4);
        refused(1, STEP_CONFIRM, 101, 4);
        // a live price
        refused(1, PRICE, 0, 8);
        refused(1, PRICE, -1, 8);
        refused(1, PRICE, V3Genesis.TICK - 1, 8);
        refused(1, SOURCES, 0, 1);
        refused(1, PRICE_TIME, 0, 8);
        refused(1, PRICE_TIME, now + skew + 1, 8);
        refused(5, PRICE_TIME, now + skew + 1, 8); // no candidate whose own check would catch it
        refused(1, VALID_UNTIL, -1, 8);
        refused(1, VALID_UNTIL, now + 300_000_001, 8);
        refused(1, FOLLOWED, ReferencePrice.NOBODY, 8);
        refused(1, FOLLOWED, 1L << 31, 8);
        refused(1, TRADE_ID, 1, 8); // the market never traded
        refused(5, TRADE_ID, 56, 8);
        refused(5, TRADE_ID, -1, 8);
        // its candidate
        refused(1, CANDIDATE_PRICE, 0, 8);
        refused(1, CANDIDATE_PRICE, V3Genesis.TICK - 1, 8);
        refused(1, CANDIDATE_TIME, 0, 8);
        refused(1, CANDIDATE_TIME, f.stored(1).priceTime, 8);
        refused(1, CANDIDATE_TIME, now + skew + 1, 8);
        refused(1, CANDIDATE_COUNT, -1, 4);
        refused(1, CANDIDATE_COUNT, 100, 4);
        // NONE holds no price
        refused(3, PRICE, ONE, 8);
        refused(3, VALID_UNTIL, 1, 8);
        refused(3, CANDIDATE_COUNT, 1, 4);
        // an OFF market holds nothing but its settings
        refused(4, STATE, 1, 1);
        refused(4, PRICE, ONE, 8);
        refused(4, PRICE_TIME, 1, 8);
        refused(4, FOLLOWED, A, 8);
        refused(4, SOURCES, 1, 1);
    }

    @Test
    public void aLoweredConfirmationCountRestoresWithTheCandidateItFound() {
        final ReferencePriceConfigSetCommand fewer = ReferenceRig.settings(1, 2);
        fewer.stepConfirm = 1;
        f.accept(fewer);
        assertEquals(1, restore(image(f.r.engine)).orders().market(1).reference.candidateCount);
    }

    @Test
    public void aTradeOfItsOwnSetsTheTradeTime() {
        final FeedRig feed = FeedRig.pair(1_000 * ONE, 10 * ONE, 100 * ONE, ONE, 100 * ONE, ONE);
        assertEquals(0L, feed.r.orders.market(1).lastTradeTime);
        feed.r.advance(7);
        feed.buyHits(1, 100 * ONE, ONE);
        assertEquals(100 * ONE, feed.r.orders.market(1).lastTradePrice);
        assertEquals(feed.r.now, feed.r.orders.market(1).lastTradeTime);
        assertEquals(feed.r.now, restore(image(feed.r.engine)).orders().market(1).lastTradeTime);
    }

    /** The log time never runs back, so neither does the trade time, whatever the stamp of the entry says. */
    @Test
    public void aTradeOrATickStampedBeforeTheLastLogTimeTakesTheLastLogTime() {
        final FeedRig feed = FeedRig.pair(1_000 * ONE, 10 * ONE, 100 * ONE, ONE, 100 * ONE, ONE);
        final long last = feed.r.now + 3;
        feed.r.engine.observeLogTime(last);
        feed.buyHits(1, 100 * ONE, ONE);
        assertEquals(100 * ONE, feed.r.orders.market(1).lastTradePrice);
        assertEquals(last, feed.r.orders.market(1).lastTradeTime);
        f.r.engine.observeLogTime(f.r.now + 3);
        tick(1, 1_000, 100, 1);
        assertEquals(1L, f.r.orders.market(1).lastTradeId);
        assertEquals(f.r.now + 3, f.r.orders.market(1).lastTradeTime);
    }
}
