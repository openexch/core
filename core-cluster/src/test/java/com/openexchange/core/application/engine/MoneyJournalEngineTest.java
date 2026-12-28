// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine;

import com.openexchange.core.application.engine.config.CoreLimits;
import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.FixedPoint;
import com.openexchange.core.domain.MoneyJournalSink;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.domain.commands.SetMoneyJournalCommand;
import com.openexchange.core.domain.commands.WithdrawCommand;
import com.openexchange.core.infrastructure.journal.MoneyJournal;
import com.openexchange.core.infrastructure.journal.generated.JournalDepositDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalWithdrawDecoder;
import com.openexchange.core.infrastructure.journal.generated.MessageHeaderDecoder;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Engine-level contract of the money journal port: exact record sequence (opening-balance epoch on a
 * pre-funded ledger, then movements), journalSeq density (no gaps, no dupes), and the negative space
 * (rejects, refused trades, holds/releases, and the dark default journal NOTHING). Runs past a behaviour-5 genesis; the
 * holds are core orders' and a trade goes through the order engine's trade apply.
 */
public class MoneyJournalEngineTest {

    private static final int USD = Asset.USD.id(); // 0
    private static final int BTC = Asset.BTC.id(); // 1
    private static final long TS = 1000L;

    /** Captures journal emissions inline, rendering one canonical line per record. */
    private static final class RecordingJournal implements MoneyJournalSink {
        final List<String> lines = new ArrayList<>();
        final List<Long> seqs = new ArrayList<>();
        final List<Long> positions = new ArrayList<>();
        /** The requestId of every deposit and withdrawal record, {@code "high:low"} in hex, in emission order. */
        final List<String> requests = new ArrayList<>();

        @Override
        public void onOpeningBalance(long journalSeq, long userId, int assetId, long amount, long logPosition) {
            positions.add(logPosition);
            seqs.add(journalSeq);
            lines.add("OPENING seq=" + journalSeq + " u=" + userId + " asset=" + assetId + " amt=" + amount);
        }

        @Override
        public void onDeposit(long journalSeq, long userId, int assetId, long amount,
                              long balanceAfter, long clusterTimeUs, long logPosition,
                              long requestIdHigh, long requestIdLow) {
            positions.add(logPosition);
            requests.add(Long.toHexString(requestIdHigh) + ":" + Long.toHexString(requestIdLow));
            seqs.add(journalSeq);
            lines.add("DEPOSIT seq=" + journalSeq + " u=" + userId + " asset=" + assetId + " amt=" + amount
                    + " after=" + balanceAfter + " t=" + clusterTimeUs);
        }

        @Override
        public void onWithdraw(long journalSeq, long userId, int assetId, long amount,
                               long balanceAfter, long clusterTimeUs, long logPosition,
                               long requestIdHigh, long requestIdLow) {
            positions.add(logPosition);
            requests.add(Long.toHexString(requestIdHigh) + ":" + Long.toHexString(requestIdLow));
            seqs.add(journalSeq);
            lines.add("WITHDRAW seq=" + journalSeq + " u=" + userId + " asset=" + assetId + " amt=" + amount
                    + " after=" + balanceAfter + " t=" + clusterTimeUs);
        }

        @Override
        public void onSettle(long journalSeq, long tradeId, int marketId, long price, long quantity,
                             long buyerUserId, long sellerUserId, boolean takerIsBuy,
                             long buyerBaseAfter, long buyerQuoteAfter,
                             long sellerBaseAfter, long sellerQuoteAfter, long clusterTimeUs, long logPosition) {
            positions.add(logPosition);
            seqs.add(journalSeq);
            lines.add("SETTLE seq=" + journalSeq + " trade=" + tradeId + " market=" + marketId
                    + " px=" + price + " qty=" + quantity
                    + " buyer=" + buyerUserId + " seller=" + sellerUserId + " takerBuy=" + takerIsBuy
                    + " buyerBase=" + buyerBaseAfter + " buyerQuote=" + buyerQuoteAfter
                    + " sellerBase=" + sellerBaseAfter + " sellerQuote=" + sellerQuoteAfter
                    + " t=" + clusterTimeUs);
        }

        @Override
        public void onMarketAdded(long journalSeq, long clusterTimeUs, long logPosition, int marketId, int baseAssetId,
                                  int quoteAssetId, int assetCount) {
            positions.add(logPosition);
            seqs.add(journalSeq);
            lines.add("MARKET seq=" + journalSeq + " market=" + marketId + " assets=" + assetCount);
        }

        /** journalSeq density: strictly 1..n in emission order. */
        void assertDense() {
            for (int i = 0; i < seqs.size(); i++) {
                assertEquals("journalSeq at record " + i, i + 1L, (long) seqs.get(i));
            }
        }
    }

    private CoreEngine engine;
    private RecordingJournal journal;

    /** An engine past its genesis (behaviour 5 recorded, feed bound, GLOBAL open), journal sink wired but dark. */
    private void newEngine() {
        engine = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        engine.setEventSink(new RecordingCoreSink());
        V3Genesis.boot(engine, TS);
        engine.gate().clearAll(OrderEntryGate.GLOBAL);
        engine.orders().workingChanged(OrderEntryGate.GLOBAL);
        journal = new RecordingJournal();
        // The sink is node-local and always wired; arming is a replicated command (see armJournal).
        engine.setMoneyJournalSink(journal);
    }

    /** Arm the journal the way production does: a command through the log, not a node setting. */
    private void armJournal() {
        setJournal(true);
    }

    private void setJournal(boolean enabled) {
        final SetMoneyJournalCommand c = new SetMoneyJournalCommand();
        c.setEnabled(enabled);
        engine.applyCommand(CoreEngine.CMD_SET_MONEY_JOURNAL, c, TS);
    }

    // ---- the log position of the applying entry on every record ----

    @Test
    public void everyRecordCarriesTheLogPositionOfTheEntryThatProducedIt() {
        newEngine();
        deposit(100, BTC, FixedPoint.fromDouble(1.0));
        deposit(200, USD, FixedPoint.fromDouble(60000.0));
        armJournal();
        engine.setLogPosition(4_160L);
        deposit(300, USD, FixedPoint.fromDouble(100.0)); // engages journaling: two epoch rows, then the deposit
        engine.setLogPosition(8_384L);
        final long sell = order(100, SELL, FixedPoint.fromDouble(60000.0), FixedPoint.fromDouble(1.0), LEG_SELL);
        final long buy = order(200, BUY, FixedPoint.fromDouble(60000.0), FixedPoint.fromDouble(1.0), LEG_BUY);
        engine.setLogPosition(12_608L);
        trade(1L, buy, LEG_BUY, 200, sell, LEG_SELL, 100, FixedPoint.fromDouble(60000.0), FixedPoint.fromDouble(1.0), true);
        engine.setLogPosition(16_832L);
        withdraw(200, BTC, FixedPoint.fromDouble(0.4));
        assertEquals("epoch rows carry the engaging movement's position; each movement its own entry's",
                List.of(4_160L, 4_160L, 4_160L, 12_608L, 16_832L), journal.positions);
        journal.assertDense();
    }

    // ---- the approved scenario: epoch on a pre-funded ledger, then deposit -> settle -> withdraw ----

    @Test
    public void openingEpochThenDepositSettleWithdrawInExactOrder() {
        newEngine();
        // Pre-fund BEFORE journaling is armed: this history must surface only as the epoch.
        deposit(100, BTC, FixedPoint.fromDouble(1.0));
        deposit(200, USD, FixedPoint.fromDouble(60000.0));
        deposit(100, USD, FixedPoint.fromDouble(5.0));
        assertEquals("dark engine journals nothing", 0L, engine.getJournalSeq());

        armJournal();

        // Holds (the orders' own) journal nothing and do not trigger the epoch (they do not change totals).
        final long sell = order(100, SELL, FixedPoint.fromDouble(60000.0), FixedPoint.fromDouble(1.0), LEG_SELL);
        final long buy = order(200, BUY, FixedPoint.fromDouble(60000.0), FixedPoint.fromDouble(1.0), LEG_BUY);
        assertEquals(0, journal.lines.size());

        // First journaled event: the epoch (PRE-event totals, ascending userId then assetId) precedes it.
        deposit(300, USD, FixedPoint.fromDouble(100.0));
        // Taker 200 buys 1 BTC @ 60000 from maker 100.
        trade(1L, buy, LEG_BUY, 200, sell, LEG_SELL, 100, FixedPoint.fromDouble(60000.0), FixedPoint.fromDouble(1.0), true);
        withdraw(200, BTC, FixedPoint.fromDouble(0.4));

        assertEquals(List.of(
                "OPENING seq=1 u=100 asset=0 amt=" + FixedPoint.fromDouble(5.0),
                "OPENING seq=2 u=100 asset=1 amt=" + FixedPoint.fromDouble(1.0),
                "OPENING seq=3 u=200 asset=0 amt=" + FixedPoint.fromDouble(60000.0),
                "DEPOSIT seq=4 u=300 asset=0 amt=" + FixedPoint.fromDouble(100.0)
                        + " after=" + FixedPoint.fromDouble(100.0) + " t=" + TS,
                "SETTLE seq=5 trade=1 market=1 px=" + FixedPoint.fromDouble(60000.0)
                        + " qty=" + FixedPoint.fromDouble(1.0)
                        + " buyer=200 seller=100 takerBuy=true"
                        + " buyerBase=" + FixedPoint.fromDouble(1.0) + " buyerQuote=0"
                        + " sellerBase=0 sellerQuote=" + FixedPoint.fromDouble(60005.0) + " t=" + TS,
                "WITHDRAW seq=6 u=200 asset=1 amt=" + FixedPoint.fromDouble(0.4)
                        + " after=" + FixedPoint.fromDouble(0.6) + " t=" + TS),
                journal.lines);
        journal.assertDense();
        assertEquals(6L, engine.getJournalSeq());
    }

    // ---- implicit epoch on an empty ledger ----

    @Test
    public void emptyLedgerEpochIsImplicit() {
        newEngine();
        armJournal();
        deposit(1, USD, FixedPoint.fromDouble(10.0));
        assertEquals(List.of(
                "DEPOSIT seq=1 u=1 asset=0 amt=" + FixedPoint.fromDouble(10.0)
                        + " after=" + FixedPoint.fromDouble(10.0) + " t=" + TS),
                journal.lines);
        journal.assertDense();
    }

    // ---- negative space: rejects, dedupes, holds/releases journal NOTHING ----

    @Test
    public void rejectsJournalNothingAndConsumeNoSeq() {
        newEngine();
        armJournal();
        withdraw(1, USD, FixedPoint.fromDouble(1.0)); // overdraft reject: not even the epoch
        deposit(1, USD, -5L); // invalid amount reject
        assertEquals(0, journal.lines.size());
        assertEquals(0L, engine.getJournalSeq());

        deposit(1, USD, FixedPoint.fromDouble(10.0));
        withdraw(1, USD, FixedPoint.fromDouble(999.0)); // overdraft reject after a journaled event
        assertEquals(1, journal.lines.size());
        assertEquals(1L, engine.getJournalSeq());
    }

    @Test
    public void refusedTradeJournalsNothingAndConsumesNoSeq() {
        newEngine();
        armJournal();
        deposit(100, BTC, FixedPoint.fromDouble(1.0));
        deposit(200, USD, FixedPoint.fromDouble(60000.0));
        final long sell = order(100, SELL, FixedPoint.fromDouble(60000.0), FixedPoint.fromDouble(0.5), LEG_SELL);
        final long buy = order(200, BUY, FixedPoint.fromDouble(60000.0), FixedPoint.fromDouble(0.5), LEG_BUY);
        trade(1L, buy, LEG_BUY, 200, sell, LEG_SELL, 100, FixedPoint.fromDouble(60000.0), FixedPoint.fromDouble(0.25), true);
        assertEquals(3, journal.lines.size()); // 2 deposits + 1 settle
        final long seqAfter = engine.getJournalSeq();

        // A re-delivery of the applied tradeId and a tradeId that skips one: refused (behaviour 5 applies only the
        // exactly-next tradeId), so neither settles nor journals.
        trade(1L, buy, LEG_BUY, 200, sell, LEG_SELL, 100, FixedPoint.fromDouble(60000.0), FixedPoint.fromDouble(0.25), true);
        trade(3L, buy, LEG_BUY, 200, sell, LEG_SELL, 100, FixedPoint.fromDouble(60000.0), FixedPoint.fromDouble(0.25), true);
        assertEquals("the high-water stays at the applied trade", 1L, engine.getLastAppliedTradeId());
        assertEquals(3, journal.lines.size());
        assertEquals(seqAfter, engine.getJournalSeq());
        journal.assertDense();
    }

    @Test
    public void holdAndReleaseJournalNothing() {
        newEngine();
        deposit(7, USD, FixedPoint.fromDouble(50.0));
        armJournal();
        // the hold is an order's (BUY 0.2 @ 100 = 20 USD), the release its terminal (the ME refuses the create)
        final long id = order(7, BUY, FixedPoint.fromDouble(100.0), FixedPoint.fromDouble(0.2), 0L);
        assertEquals("precondition: the order holds 20 USD", FixedPoint.fromDouble(20.0), engine.account(7).locked(USD));
        outcome(id, 7, 1 /* REJECTED */, 0L);
        assertEquals("precondition: the terminal released the hold", 0L, engine.account(7).locked(USD));
        assertEquals(0, journal.lines.size());
        assertEquals(0L, engine.getJournalSeq());

        // The epoch still fires intact on the first real movement (totals unchanged by hold cycles).
        deposit(7, USD, FixedPoint.fromDouble(1.0));
        assertEquals(List.of(
                "OPENING seq=1 u=7 asset=0 amt=" + FixedPoint.fromDouble(50.0),
                "DEPOSIT seq=2 u=7 asset=0 amt=" + FixedPoint.fromDouble(1.0)
                        + " after=" + FixedPoint.fromDouble(51.0) + " t=" + TS),
                journal.lines);
        journal.assertDense();
    }

    /**
     * A money journal that has a record stays on: a movement made while it is off would be in no record, and nothing
     * could find it later. Before the first record it can still be switched off.
     */
    @Test
    public void theCommandDoesNotSwitchAJournalOffThatHasARecord() {
        newEngine();
        armJournal();
        setJournal(false);
        assertFalse("nothing is recorded yet", engine.isMoneyJournalEnabled());
        assertEquals(0L, engine.moneyJournalOffRefused());
        armJournal();
        deposit(7, USD, FixedPoint.fromDouble(50.0));
        final long recorded = engine.getJournalSeq();
        assertTrue(recorded > 0);

        setJournal(false);
        assertTrue("refused", engine.isMoneyJournalEnabled());
        assertEquals(1L, engine.moneyJournalOffRefused());
        assertEquals("nothing else changed", recorded, engine.getJournalSeq());
        deposit(7, USD, FixedPoint.fromDouble(1.0));
        assertEquals("the next movement is recorded", recorded + 1, engine.getJournalSeq());
        journal.assertDense();
        armJournal();
        assertEquals("on is not counted", 1L, engine.moneyJournalOffRefused());
    }

    /**
     * Arming is a log command and the setting and journalSeq ride the snapshot: the ledger is funded dark, armed (the
     * opening epoch precedes the first journaled movement), disarmed (movements continue, the sequence stops) and re-armed
     * (resumes at the high-water: no reuse, no gap, no second epoch; arming twice changes nothing). A restore spliced at
     * every position reproduces the uninterrupted journal record for record (the old corpus scenario
     * money_journal_armed_through_the_log, past the genesis with the ledger's own hold external).
     */
    @Test
    public void armingRidesTheLogAndEverySnapshotSplice() {
        final List<java.util.function.Consumer<CoreEngine>> story = List.of(
                e -> on(e, () -> deposit(100, BTC, FixedPoint.fromDouble(1.0))),
                e -> on(e, () -> deposit(200, USD, FixedPoint.fromDouble(60_000.0))),
                e -> on(e, () -> deposit(100, USD, FixedPoint.fromDouble(5.0))),
                e -> on(e, () -> setJournal(true)),
                e -> on(e, () -> sellHold(100, FixedPoint.fromDouble(1.0))),        // an order's hold journals nothing
                e -> on(e, () -> deposit(300, USD, FixedPoint.fromDouble(100.0))),        // the epoch precedes it
                e -> on(e, () -> withdraw(200, USD, FixedPoint.fromDouble(400.0))),
                e -> on(e, () -> e.setMoneyJournalEnabled(false)), // no command does this once a record is written
                e -> on(e, () -> deposit(400, USD, FixedPoint.fromDouble(250.0))),
                e -> on(e, () -> withdraw(400, USD, FixedPoint.fromDouble(50.0))),
                e -> on(e, () -> setJournal(true)),
                e -> on(e, () -> deposit(500, USD, FixedPoint.fromDouble(10.0))),
                e -> on(e, () -> setJournal(true)));

        newEngine();
        final CoreEngine whole = engine;
        final RecordingJournal reference = journal;
        story.forEach(step -> step.accept(whole));
        reference.assertDense();
        assertEquals("three opening rows (u=100 BTC, u=100 USD, u=200 USD), then the deposit and the withdraw, then u=500",
                List.of("OPENING", "OPENING", "OPENING", "DEPOSIT", "WITHDRAW", "DEPOSIT"),
                reference.lines.stream().map(l -> l.substring(0, l.indexOf(' '))).toList());
        assertTrue(reference.lines.get(3), reference.lines.get(3).startsWith("DEPOSIT seq=4 u=300"));
        assertTrue("disarmed movements are not journaled: " + reference.lines,
                reference.lines.stream().noneMatch(l -> l.contains(" u=400 ")));
        assertTrue(reference.lines.get(5), reference.lines.get(5).startsWith("DEPOSIT seq=6 u=500"));
        assertEquals(6L, whole.getJournalSeq());
        assertTrue(whole.isMoneyJournalEnabled());

        for (int cut = 0; cut <= story.size(); cut++) {
            newEngine();
            final CoreEngine before = engine;
            final RecordingJournal first = journal;
            story.subList(0, cut).forEach(step -> step.accept(before));
            final org.agrona.ExpandableArrayBuffer image = new org.agrona.ExpandableArrayBuffer();
            final int length = com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec.serialize(before, image, 0);
            final CoreEngine after = new CoreEngine(com.openexchange.core.TestClusterTime.US);
            after.setEventSink(new RecordingCoreSink());
            final RecordingJournal second = new RecordingJournal();
            after.setMoneyJournalSink(second);
            com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec.deserialize(image, 0, length, after);
            after.verifyRestoredInvariants();
            assertEquals("cut " + cut + ": the arm flag rides the image", before.isMoneyJournalEnabled(),
                    after.isMoneyJournalEnabled());
            story.subList(cut, story.size()).forEach(step -> step.accept(after));
            final List<String> spliced = new ArrayList<>(first.lines);
            spliced.addAll(second.lines);
            assertEquals("cut " + cut + ": the journal across the restore", reference.lines, spliced);
            assertEquals("cut " + cut, whole.getJournalSeq(), after.getJournalSeq());
            assertEquals("cut " + cut, whole.isMoneyJournalEnabled(), after.isMoneyJournalEnabled());
        }
    }

    /** Run {@code r} with {@link #engine} pointing at {@code e}. */
    private void on(final CoreEngine e, final Runnable r) {
        final CoreEngine saved = engine;
        engine = e;
        try {
            r.run();
        } finally {
            engine = saved;
        }
    }

    /** A GTC LIMIT SELL of {@code qty} BTC on market 1 by {@code userId}: the create takes the hold. One per story. */
    private void sellHold(final long userId, final long qty) {
        final CreateOrderCommand c = new CreateOrderCommand();
        c.reset();
        c.userId = userId;
        c.marketId = 1;
        c.side = 1;
        c.price = FixedPoint.fromDouble(60_000.0);
        c.quantity = qty;
        c.requestIdHigh = 0x5E11L;
        c.requestIdLow = 1L;
        engine.orders().applyCreate(c, TS);
        assertEquals("the order took its hold", qty, engine.account(userId).locked(BTC));
    }

    @Test
    public void darkByDefaultAdvancesNothing() {
        newEngine();
        deposit(1, USD, FixedPoint.fromDouble(10.0));
        withdraw(1, USD, FixedPoint.fromDouble(5.0));
        assertEquals(0L, engine.getJournalSeq());
        assertTrue(journal.lines.isEmpty());
    }

    // ---- the production writer's bytes for one fixed story ----

    /**
     * The fixed story of the byte pin, through the production writer ({@link MoneyJournal}): a ledger funded dark,
     * armed, then deposits and withdrawals with requestIds (one deposit retried within the TTL), a settle, a deposit
     * of a command that carries no requestId, a refused withdrawal and a withdrawal that reuses the refused one's
     * requestId (a refused request is not remembered). Returns every ring payload in order.
     */
    private List<byte[]> productionStoryPayloads() {
        newEngine();
        final MoneyJournal ring = new MoneyJournal(1 << 16);
        engine.setMoneyJournalSink(ring);
        deposit(100, BTC, FixedPoint.fromDouble(1.0), 0xA1L, 1L);
        deposit(200, USD, FixedPoint.fromDouble(60000.0), 0xA1L, 2L);
        armJournal();
        engine.setLogPosition(4_160L);
        deposit(300, USD, FixedPoint.fromDouble(100.0), 0xA1L, 3L);
        engine.setLogPosition(8_384L);
        final long sell = order(100, SELL, FixedPoint.fromDouble(60000.0), FixedPoint.fromDouble(1.0), LEG_SELL);
        final long buy = order(200, BUY, FixedPoint.fromDouble(60000.0), FixedPoint.fromDouble(1.0), LEG_BUY);
        engine.setLogPosition(12_608L);
        trade(1L, buy, LEG_BUY, 200, sell, LEG_SELL, 100, FixedPoint.fromDouble(60000.0), FixedPoint.fromDouble(1.0), true);
        engine.setLogPosition(16_832L);
        withdraw(200, BTC, FixedPoint.fromDouble(0.4), 0xB2L, 4L);
        engine.setLogPosition(21_056L);
        deposit(300, USD, FixedPoint.fromDouble(100.0), 0xA1L, 3L); // the same request again: a replayed ack only
        engine.setLogPosition(25_280L);
        deposit(300, USD, FixedPoint.fromDouble(5.0), 0L, 0L);    // a session without a requestId
        engine.setLogPosition(29_504L);
        withdraw(300, USD, -1L, 0xB2L, 5L);                         // refused: journals nothing
        withdraw(300, USD, FixedPoint.fromDouble(1.0), 0xB2L, 5L);
        final List<byte[]> out = new ArrayList<>();
        ring.ringBuffer().read((msgTypeId, buffer, index, length) -> {
            final byte[] copy = new byte[length];
            buffer.getBytes(index, copy);
            out.add(copy);
        });
        return out;
    }

    private static String sha256(final List<byte[]> payloads) {
        try {
            final java.security.MessageDigest md = java.security.MessageDigest.getInstance("SHA-256");
            for (final byte[] p : payloads) {
                md.update(java.nio.ByteBuffer.allocate(4).putInt(p.length).array());
                md.update(p);
            }
            return java.util.HexFormat.of().formatHex(md.digest());
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new AssertionError(e);
        }
    }

    /**
     * SHA-256 of {@link #productionStoryPayloads} as the production writer wrote them before the journal carried the
     * requestId (version 2, deposit and withdrawal block length {@link #BLOCK_BEFORE_REQUEST_ID}), computed on the
     * commit before the requestId fields with this same story and digest.
     */
    private static final String STORY_SHA256_BEFORE_REQUEST_ID =
            "208f5b261cb90ad9b96da7e1a7cd1a305df2ce74a40e39b0950fc31c67e5b9e7";
    /** The deposit and withdrawal block length before the requestId: it ended after the log position. */
    private static final int BLOCK_BEFORE_REQUEST_ID = 52;

    /**
     * {@code payload} as version 2 wrote it: version 3 changed no record but the version in the header.
     */
    private static byte[] atVersionTwo(final byte[] payload) {
        final byte[] old = payload.clone();
        final org.agrona.concurrent.UnsafeBuffer b = new org.agrona.concurrent.UnsafeBuffer(old);
        assertEquals("the version every record is written in", 3, new MessageHeaderDecoder().wrap(b, 0).version());
        b.putShort(6, (short) 2, java.nio.ByteOrder.LITTLE_ENDIAN);
        return old;
    }

    /**
     * {@code payload} without the requestId fields: a deposit or withdrawal cut back to the block that ended after the
     * log position, the header's block length set back with it; every other record unchanged.
     */
    private static byte[] withoutRequestId(final byte[] payload) {
        final org.agrona.concurrent.UnsafeBuffer b = new org.agrona.concurrent.UnsafeBuffer(payload);
        final MessageHeaderDecoder h = new MessageHeaderDecoder().wrap(b, 0);
        if (h.templateId() != JournalDepositDecoder.TEMPLATE_ID && h.templateId() != JournalWithdrawDecoder.TEMPLATE_ID) {
            return payload;
        }
        final byte[] old = java.util.Arrays.copyOf(payload, MessageHeaderDecoder.ENCODED_LENGTH + BLOCK_BEFORE_REQUEST_ID);
        new org.agrona.concurrent.UnsafeBuffer(old).putShort(0, (short) BLOCK_BEFORE_REQUEST_ID,
                java.nio.ByteOrder.LITTLE_ENDIAN);
        return old;
    }

    /**
     * Same input, same bytes, and the bytes changed only by the appended fields: the story's journal without the
     * requestId fields is, record for record, what the writer wrote before them (same count, same SHA-256), and the
     * cut fields are exactly the deposit's or withdrawal's requestId.
     */
    @Test
    public void theJournalBytesGainOnlyTheRequestIdFields() {
        final List<byte[]> now = productionStoryPayloads();
        assertEquals("same input log, same journal bytes", sha256(now), sha256(productionStoryPayloads()));
        final List<byte[]> cut = new ArrayList<>();
        int widened = 0;
        for (final byte[] p : now) {
            final byte[] c = withoutRequestId(p);
            if (c != p) {
                widened++;
                assertEquals("only the two requestId halves are appended", 2 * Long.BYTES, p.length - c.length);
                assertEquals(JournalDepositDecoder.BLOCK_LENGTH, BLOCK_BEFORE_REQUEST_ID + 2 * Long.BYTES);
                assertEquals(JournalWithdrawDecoder.BLOCK_LENGTH, BLOCK_BEFORE_REQUEST_ID + 2 * Long.BYTES);
            }
            cut.add(atVersionTwo(c));
        }
        assertEquals("records: two opening rows, two deposits, a settle, two withdrawals", 7, now.size());
        assertEquals("the four deposits and withdrawals gained the fields", 4, widened);
        assertEquals("without the requestId the journal is the one written before it", STORY_SHA256_BEFORE_REQUEST_ID,
                sha256(cut));
    }

    /**
     * The production writer journals each applied deposit and withdrawal with the requestId of the command that applied
     * it, read back with the generated decoders; a refused command and a replayed request journal nothing, and a
     * command without a requestId (an ADMIN or TOOL session may omit it) journals 0/0.
     */
    @Test
    public void aDepositAndAWithdrawalAreJournaledWithTheirRequestIds() {
        final List<String> rows = new ArrayList<>();
        for (final byte[] p : productionStoryPayloads()) {
            final org.agrona.concurrent.UnsafeBuffer b = new org.agrona.concurrent.UnsafeBuffer(p);
            final MessageHeaderDecoder h = new MessageHeaderDecoder().wrap(b, 0);
            assertEquals(3, h.version());
            if (h.templateId() == JournalDepositDecoder.TEMPLATE_ID) {
                final JournalDepositDecoder d = new JournalDepositDecoder().wrapAndApplyHeader(b, 0, h);
                assertEquals(JournalDepositDecoder.BLOCK_LENGTH, h.blockLength());
                rows.add("DEPOSIT seq=" + d.journalSeq() + " u=" + d.userId() + " amt=" + d.amount() + " rid="
                        + Long.toHexString(d.requestIdHigh()) + ":" + Long.toHexString(d.requestIdLow()));
            } else if (h.templateId() == JournalWithdrawDecoder.TEMPLATE_ID) {
                final JournalWithdrawDecoder w = new JournalWithdrawDecoder().wrapAndApplyHeader(b, 0, h);
                assertEquals(JournalWithdrawDecoder.BLOCK_LENGTH, h.blockLength());
                rows.add("WITHDRAW seq=" + w.journalSeq() + " u=" + w.userId() + " amt=" + w.amount() + " rid="
                        + Long.toHexString(w.requestIdHigh()) + ":" + Long.toHexString(w.requestIdLow()));
            }
        }
        assertEquals(List.of(
                "DEPOSIT seq=3 u=300 amt=" + FixedPoint.fromDouble(100.0) + " rid=a1:3",
                "WITHDRAW seq=5 u=200 amt=" + FixedPoint.fromDouble(0.4) + " rid=b2:4",
                "DEPOSIT seq=6 u=300 amt=" + FixedPoint.fromDouble(5.0) + " rid=0:0",
                "WITHDRAW seq=7 u=300 amt=" + FixedPoint.fromDouble(1.0) + " rid=b2:5"), rows);
    }

    /** A request sent again within the TTL is answered from the requestId table: it journals nothing. */
    @Test
    public void aRetryWithinTheTtlJournalsNothing() {
        newEngine();
        armJournal();
        engine.observeLogTime(TS);
        deposit(7, USD, FixedPoint.fromDouble(50.0), 0xC1L, 1L);
        withdraw(7, USD, FixedPoint.fromDouble(20.0), 0xC1L, 2L);
        assertEquals(List.of("c1:1", "c1:2"), journal.requests);
        final long seq = engine.getJournalSeq();

        engine.observeLogTime(TS + CoreLimits.DEFAULT_MONEY_REQUEST_TTL_MS * 1_000L - 1);
        engine.sweep(TS + CoreLimits.DEFAULT_MONEY_REQUEST_TTL_MS * 1_000L - 1);
        deposit(7, USD, FixedPoint.fromDouble(50.0), 0xC1L, 1L);
        withdraw(7, USD, FixedPoint.fromDouble(20.0), 0xC1L, 2L);
        assertEquals("a retry within the TTL journals nothing", List.of("c1:1", "c1:2"), journal.requests);
        assertEquals(seq, engine.getJournalSeq());
        assertEquals("credited and debited once", FixedPoint.fromDouble(30.0), engine.account(7).available(USD));
        journal.assertDense();
    }

    /**
     * Past the TTL the core has forgotten the requestId, and the journal still answers for it: a reader of the journal
     * finds the deposit and the withdrawal it applied by the user and the requestId alone (no amount, no time). Only
     * while the journal holds the record: an empty answer is not proof that a request was not applied (a dark journal,
     * retention, a lagging reader).
     */
    @Test
    public void pastTheTtlTheJournalStillFindsTheRecordByItsRequestId() {
        newEngine();
        final MoneyJournal ring = new MoneyJournal(1 << 16);
        engine.setMoneyJournalSink(ring);
        armJournal();
        engine.observeLogTime(TS);
        deposit(7, USD, FixedPoint.fromDouble(50.0), 0xC1L, 1L);
        deposit(8, USD, FixedPoint.fromDouble(50.0), 0xC1L, 1L); // the same requestId, another user's request
        withdraw(7, USD, FixedPoint.fromDouble(20.0), 0xC1L, 2L);
        deposit(7, USD, FixedPoint.fromDouble(1.0), 0xC1L, 3L);
        assertTrue("remembered within the TTL", engine.orders().requests().get(7, 0xC1L, 1L) != null);

        engine.observeLogTime(TS + CoreLimits.DEFAULT_MONEY_REQUEST_TTL_MS * 1_000L + 1);
        engine.sweep(TS + CoreLimits.DEFAULT_MONEY_REQUEST_TTL_MS * 1_000L + 1);
        for (long low = 1; low <= 3; low++) {
            assertNull("the core forgot request " + low, engine.orders().requests().get(7, 0xC1L, low));
        }

        final List<byte[]> journalBytes = new ArrayList<>();
        ring.ringBuffer().read((msgTypeId, buffer, index, length) -> {
            final byte[] copy = new byte[length];
            buffer.getBytes(index, copy);
            journalBytes.add(copy);
        });
        assertEquals(List.of("DEPOSIT seq=1 u=7 amt=" + FixedPoint.fromDouble(50.0)),
                findByRequestId(journalBytes, 7, 0xC1L, 1L));
        assertEquals(List.of("DEPOSIT seq=2 u=8 amt=" + FixedPoint.fromDouble(50.0)),
                findByRequestId(journalBytes, 8, 0xC1L, 1L));
        assertEquals(List.of("WITHDRAW seq=3 u=7 amt=" + FixedPoint.fromDouble(20.0)),
                findByRequestId(journalBytes, 7, 0xC1L, 2L));
        assertEquals(List.of("DEPOSIT seq=4 u=7 amt=" + FixedPoint.fromDouble(1.0)),
                findByRequestId(journalBytes, 7, 0xC1L, 3L));
        assertEquals("a request never applied is not in the journal", List.of(),
                findByRequestId(journalBytes, 7, 0xC1L, 4L));
    }

    /**
     * (user, requestId) is unique in the journal only within the TTL: a request sent again past the TTL is a new
     * request to the core, applied and journaled again. A rail adapter reads the journal before it sends a request
     * again past the TTL; this test pins that the journal then shows both applications.
     */
    @Test
    public void aRequestSentAgainPastTheTtlIsAppliedAndJournaledAgain() {
        newEngine();
        final MoneyJournal ring = new MoneyJournal(1 << 16);
        engine.setMoneyJournalSink(ring);
        armJournal();
        engine.observeLogTime(TS);
        deposit(7, USD, FixedPoint.fromDouble(50.0), 0xC1L, 1L);
        withdraw(7, USD, FixedPoint.fromDouble(20.0), 0xC1L, 2L);
        final long past = TS + CoreLimits.DEFAULT_MONEY_REQUEST_TTL_MS * 1_000L + 1;
        engine.observeLogTime(past);
        engine.sweep(past);
        deposit(7, USD, FixedPoint.fromDouble(50.0), 0xC1L, 1L);
        withdraw(7, USD, FixedPoint.fromDouble(20.0), 0xC1L, 2L);
        assertEquals("applied twice: credited and debited twice", FixedPoint.fromDouble(60.0),
                engine.account(7).available(USD));
        final List<byte[]> journalBytes = new ArrayList<>();
        ring.ringBuffer().read((msgTypeId, buffer, index, length) -> {
            final byte[] copy = new byte[length];
            buffer.getBytes(index, copy);
            journalBytes.add(copy);
        });
        assertEquals(List.of("DEPOSIT seq=1 u=7 amt=" + FixedPoint.fromDouble(50.0),
                "DEPOSIT seq=3 u=7 amt=" + FixedPoint.fromDouble(50.0)), findByRequestId(journalBytes, 7, 0xC1L, 1L));
        assertEquals(List.of("WITHDRAW seq=2 u=7 amt=" + FixedPoint.fromDouble(20.0),
                "WITHDRAW seq=4 u=7 amt=" + FixedPoint.fromDouble(20.0)), findByRequestId(journalBytes, 7, 0xC1L, 2L));
    }

    /**
     * Every deposit or withdrawal of {@code userId} with the requestId {@code high}/{@code low} in {@code journal}
     * (generated decoders), rendered, in journal order.
     */
    private static List<String> findByRequestId(final List<byte[]> journal, final long userId, final long high,
                                                final long low) {
        final List<String> found = new ArrayList<>();
        for (final byte[] p : journal) {
            final org.agrona.concurrent.UnsafeBuffer b = new org.agrona.concurrent.UnsafeBuffer(p);
            final MessageHeaderDecoder h = new MessageHeaderDecoder().wrap(b, 0);
            if (h.templateId() == JournalDepositDecoder.TEMPLATE_ID) {
                final JournalDepositDecoder d = new JournalDepositDecoder().wrapAndApplyHeader(b, 0, h);
                if (d.userId() == userId && d.requestIdHigh() == high && d.requestIdLow() == low) {
                    found.add("DEPOSIT seq=" + d.journalSeq() + " u=" + d.userId() + " amt=" + d.amount());
                }
            } else if (h.templateId() == JournalWithdrawDecoder.TEMPLATE_ID) {
                final JournalWithdrawDecoder w = new JournalWithdrawDecoder().wrapAndApplyHeader(b, 0, h);
                if (w.userId() == userId && w.requestIdHigh() == high && w.requestIdLow() == low) {
                    found.add("WITHDRAW seq=" + w.journalSeq() + " u=" + w.userId() + " amt=" + w.amount());
                }
            }
        }
        return found;
    }

    // ---- command helpers ----

    private void deposit(long userId, int assetId, long amount) {
        deposit(userId, assetId, amount, 0L, 0L);
    }

    private void deposit(long userId, int assetId, long amount, long requestIdHigh, long requestIdLow) {
        DepositCommand c = new DepositCommand();
        c.setUserId(userId);
        c.setAssetId(assetId);
        c.setAmount(amount);
        c.setRequestIdHigh(requestIdHigh);
        c.setRequestIdLow(requestIdLow);
        engine.applyCommand(CoreEngine.CMD_DEPOSIT, c, TS);
    }

    private void withdraw(long userId, int assetId, long amount) {
        withdraw(userId, assetId, amount, 0L, 0L);
    }

    private void withdraw(long userId, int assetId, long amount, long requestIdHigh, long requestIdLow) {
        WithdrawCommand c = new WithdrawCommand();
        c.setUserId(userId);
        c.setAssetId(assetId);
        c.setAmount(amount);
        c.setRequestIdHigh(requestIdHigh);
        c.setRequestIdLow(requestIdLow);
        engine.applyCommand(CoreEngine.CMD_WITHDRAW, c, TS);
    }

    private static final int BUY = 0;
    private static final int SELL = 1;
    private static final long LEG_SELL = 101;
    private static final long LEG_BUY = 202;
    private long nextRequest = 1;
    private long egress;

    /**
     * A GTC LIMIT order of {@code userId} on market 1 (BTC-USD), its hold the order's own; with {@code leg > 0} the ME's
     * CREATE outcome APPLIED rests it on that leg. Returns the orderId.
     */
    private long order(long userId, int side, long price, long qty, long leg) {
        final long id = engine.getNextOrderId() <= 0 ? 1L : engine.getNextOrderId();
        final CreateOrderCommand c = new CreateOrderCommand();
        c.reset();
        c.userId = userId;
        c.marketId = 1;
        c.side = side;
        c.price = price;
        c.quantity = qty;
        c.requestIdHigh = 0xC0DEL;
        c.requestIdLow = nextRequest++;
        engine.orders().applyCreate(c, TS);
        assertTrue("order " + id + " admitted", engine.orders().orders().get(id) != null);
        if (leg > 0) {
            outcome(id, userId, 0 /* APPLIED */, leg);
        }
        return id;
    }

    /** The ME's CREATE outcome (attempt 0) for {@code orderId}. */
    private void outcome(long orderId, long userId, int result, long leg) {
        engine.orders().applyOutcome(++egress, orderId, 0L, userId, orderId, 0L, 0L, 0L, 0L, 1, 0, result, leg, 0, TS, 0L, TS);
    }

    /** One MeJournalTrade between two resting core orders (the order engine's trade apply, which settles through the ledger). */
    private void trade(long tradeId, long takerOrder, long takerLeg, long takerUser, long makerOrder, long makerLeg, long makerUser,
                       long price, long quantity, boolean takerIsBuy) {
        engine.orders().applyTradeV3(0L, ++egress, tradeId, 1, takerLeg, takerUser, makerLeg, makerUser, price, quantity,
                takerIsBuy, TS, takerOrder, makerOrder, 0L, TS);
    }
}
