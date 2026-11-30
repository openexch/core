// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.projection.SettlementProjector;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.FixedPoint;
import com.openexchange.core.infrastructure.generated.BalanceSnapshotEndDecoder;
import com.openexchange.core.infrastructure.generated.BalanceUpdateDecoder;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.DepositAckDecoder;
import com.openexchange.core.infrastructure.generated.DepositEncoder;
import com.openexchange.core.infrastructure.generated.HoldAckDecoder;
import com.openexchange.core.infrastructure.generated.HoldEncoder;
import com.openexchange.core.infrastructure.generated.HoldRejectDecoder;
import com.openexchange.core.infrastructure.generated.HoldSnapshotEndDecoder;
import com.openexchange.core.infrastructure.generated.HoldSnapshotEntryDecoder;
import com.openexchange.core.infrastructure.generated.InitTradeHighWaterEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.RequestBalanceSnapshotEncoder;
import com.openexchange.core.infrastructure.generated.RequestHoldSnapshotEncoder;
import com.openexchange.core.infrastructure.generated.FeedPositionReportDecoder;
import com.openexchange.core.infrastructure.generated.QueryFeedPositionEncoder;
import com.openexchange.core.infrastructure.generated.SettleBatchEncoder;
import com.openexchange.core.infrastructure.generated.SettleEncoder;
import com.openexchange.core.infrastructure.generated.TerminalReleaseEncoder;
import com.openexchange.core.infrastructure.generated.SettlementAppliedDecoder;
import com.openexchange.core.infrastructure.generated.WithdrawAckDecoder;
import com.openexchange.core.infrastructure.generated.WithdrawEncoder;
import com.openexchange.core.infrastructure.generated.WithdrawRejectDecoder;
import com.openexchange.core.infrastructure.persistence.CoreSbeDemuxer;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * End-to-end validation of the cluster seams (not just compilation): an SBE ingress message decoded by
 * {@link CoreSbeDemuxer} drives the real {@link CoreEngine}, whose events are encoded by
 * {@link CoreEventPublisher} to SBE egress, which we decode back and assert. This proves the wire
 * codecs and the engine agree on money — including the v2 correlationId echo, the deposit/withdraw acks,
 * and the read-only snapshot queries.
 */
public class WireRoundTripTest {

    /** Capturing egress: decodes each SBE message the publisher emits into a canonical line. */
    private static final class CapturingEgress implements CoreEventPublisher.Egress {
        final List<String> lines = new ArrayList<>();
        /** Channel each emitted frame was tagged with, parallel to {@link #lines}. */
        final List<Integer> channels = new ArrayList<>();
        /** Routing each emitted frame was tagged with, parallel to {@link #lines}. */
        final List<CoreEventPublisher.Routing> routings = new ArrayList<>();
        private final MessageHeaderDecoder header = new MessageHeaderDecoder();
        private final BalanceUpdateDecoder balance = new BalanceUpdateDecoder();
        private final DepositAckDecoder depositAck = new DepositAckDecoder();
        private final WithdrawAckDecoder withdrawAck = new WithdrawAckDecoder();
        private final HoldAckDecoder holdAck = new HoldAckDecoder();
        private final HoldRejectDecoder holdReject = new HoldRejectDecoder();
        private final WithdrawRejectDecoder withdrawReject = new WithdrawRejectDecoder();
        private final SettlementAppliedDecoder settled = new SettlementAppliedDecoder();
        private final BalanceSnapshotEndDecoder balSnapEnd = new BalanceSnapshotEndDecoder();
        private final HoldSnapshotEntryDecoder holdSnapEntry = new HoldSnapshotEntryDecoder();
        private final HoldSnapshotEndDecoder holdSnapEnd = new HoldSnapshotEndDecoder();
        private final FeedPositionReportDecoder feedPos = new FeedPositionReportDecoder();

        @Override
        public void emit(MutableDirectBuffer buffer, int offset, int length, int channel,
                         CoreEventPublisher.Routing routing) {
            channels.add(channel);
            routings.add(routing);
            header.wrap(buffer, offset);
            switch (header.templateId()) {
                case BalanceUpdateDecoder.TEMPLATE_ID:
                    balance.wrapAndApplyHeader(buffer, offset, header);
                    lines.add(String.format("BALANCE u=%d asset=%d avail=%d locked=%d",
                            balance.userId(), balance.assetId(), balance.available(), balance.locked()));
                    break;
                case DepositAckDecoder.TEMPLATE_ID:
                    depositAck.wrapAndApplyHeader(buffer, offset, header);
                    lines.add(String.format("DEPOSITACK corr=%d u=%d asset=%d amt=%d newAvail=%d",
                            depositAck.correlationId(), depositAck.userId(), depositAck.assetId(),
                            depositAck.amount(), depositAck.newAvailable()));
                    break;
                case WithdrawAckDecoder.TEMPLATE_ID:
                    withdrawAck.wrapAndApplyHeader(buffer, offset, header);
                    lines.add(String.format("WITHDRAWACK corr=%d u=%d asset=%d amt=%d newAvail=%d",
                            withdrawAck.correlationId(), withdrawAck.userId(), withdrawAck.assetId(),
                            withdrawAck.amount(), withdrawAck.newAvailable()));
                    break;
                case HoldAckDecoder.TEMPLATE_ID:
                    holdAck.wrapAndApplyHeader(buffer, offset, header);
                    lines.add(String.format("HOLDACK corr=%d order=%d u=%d asset=%d amt=%d",
                            holdAck.correlationId(), holdAck.orderId(), holdAck.userId(),
                            holdAck.assetId(), holdAck.amount()));
                    break;
                case HoldRejectDecoder.TEMPLATE_ID:
                    holdReject.wrapAndApplyHeader(buffer, offset, header);
                    lines.add(String.format("HOLDREJECT corr=%d order=%d u=%d asset=%d amt=%d reason=%s",
                            holdReject.correlationId(), holdReject.orderId(), holdReject.userId(),
                            holdReject.assetId(), holdReject.amount(), holdReject.reason().name()));
                    break;
                case WithdrawRejectDecoder.TEMPLATE_ID:
                    withdrawReject.wrapAndApplyHeader(buffer, offset, header);
                    lines.add(String.format("WITHDRAWREJECT corr=%d u=%d asset=%d amt=%d reason=%s",
                            withdrawReject.correlationId(), withdrawReject.userId(), withdrawReject.assetId(),
                            withdrawReject.amount(), withdrawReject.reason().name()));
                    break;
                case SettlementAppliedDecoder.TEMPLATE_ID:
                    settled.wrapAndApplyHeader(buffer, offset, header);
                    lines.add(String.format("SETTLED tradeId=%d buyer=%d seller=%d",
                            settled.tradeId(), settled.buyerUserId(), settled.sellerUserId()));
                    break;
                case BalanceSnapshotEndDecoder.TEMPLATE_ID:
                    balSnapEnd.wrapAndApplyHeader(buffer, offset, header);
                    lines.add(String.format("BALSNAPEND corr=%d count=%d",
                            balSnapEnd.correlationId(), balSnapEnd.entryCount()));
                    break;
                case HoldSnapshotEntryDecoder.TEMPLATE_ID:
                    holdSnapEntry.wrapAndApplyHeader(buffer, offset, header);
                    lines.add(String.format("HOLDSNAPENTRY order=%d u=%d asset=%d remaining=%d",
                            holdSnapEntry.orderId(), holdSnapEntry.userId(), holdSnapEntry.assetId(),
                            holdSnapEntry.remaining()));
                    break;
                case HoldSnapshotEndDecoder.TEMPLATE_ID:
                    holdSnapEnd.wrapAndApplyHeader(buffer, offset, header);
                    lines.add(String.format("HOLDSNAPEND corr=%d count=%d",
                            holdSnapEnd.correlationId(), holdSnapEnd.entryCount()));
                    break;
                case FeedPositionReportDecoder.TEMPLATE_ID:
                    feedPos.wrapAndApplyHeader(buffer, offset, header);
                    lines.add(String.format("FEEDPOS corr=%d consumePos=%d lastTradeId=%d",
                            feedPos.correlationId(), feedPos.consumePosition(), feedPos.lastAppliedTradeId()));
                    break;
                default:
                    lines.add("UNKNOWN template " + header.templateId());
            }
        }
    }

    private final MutableDirectBuffer ingress = new UnsafeBuffer(new byte[4096]);
    private final MessageHeaderEncoder header = new MessageHeaderEncoder();
    private final DepositEncoder depositEncoder = new DepositEncoder();
    private final WithdrawEncoder withdrawEncoder = new WithdrawEncoder();
    private final HoldEncoder holdEncoder = new HoldEncoder();
    private final SettleEncoder settleEncoder = new SettleEncoder();
    private final InitTradeHighWaterEncoder initEncoder = new InitTradeHighWaterEncoder();
    private final RequestBalanceSnapshotEncoder balSnapReqEncoder = new RequestBalanceSnapshotEncoder();
    private final RequestHoldSnapshotEncoder holdSnapReqEncoder = new RequestHoldSnapshotEncoder();
    private final TerminalReleaseEncoder terminalReleaseEncoder = new TerminalReleaseEncoder();
    private final QueryFeedPositionEncoder queryFeedPosEncoder = new QueryFeedPositionEncoder();

    @Test
    public void depositHoldSettleRoundTripThroughTheWire() {
        CoreEngine engine = new CoreEngine();
        CapturingEgress egress = new CapturingEgress();
        engine.setEventSink(new CoreEventPublisher(egress, () -> false));
        CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine, new SettlementProjector(engine));

        // seller (100) deposits 1 BTC, buyer (200) deposits 60000 USD (correlationIds echoed on the acks)
        deposit(demuxer, 11, 100, Asset.BTC.id(), FixedPoint.fromDouble(1.0));
        deposit(demuxer, 12, 200, Asset.USD.id(), FixedPoint.fromDouble(60000.0));
        // both place holds
        hold(demuxer, 21, 1, 100, Asset.BTC.id(), FixedPoint.fromDouble(1.0));
        hold(demuxer, 22, 2, 200, Asset.USD.id(), FixedPoint.fromDouble(60000.0));
        // a full 1 BTC @ 60000 settlement (taker=buyer)
        settle(demuxer, 1, 1, 2, 200, 1, 100, FixedPoint.fromDouble(60000.0), FixedPoint.fromDouble(1.0), true);

        // Engine ended where the money should be:
        assertEquals(FixedPoint.fromDouble(1.0), engine.account(200).available(Asset.BTC.id()));
        assertEquals(FixedPoint.fromDouble(60000.0), engine.account(100).available(Asset.USD.id()));
        assertEquals(0L, engine.account(200).locked(Asset.USD.id()));
        assertEquals(0L, engine.account(100).locked(Asset.BTC.id()));

        // And the egress, decoded back off the wire, matches the settlement bookkeeping (acks echo corr).
        List<String> expected = List.of(
                "DEPOSITACK corr=11 u=100 asset=1 amt=100000000 newAvail=100000000",
                "BALANCE u=100 asset=1 avail=100000000 locked=0",
                "DEPOSITACK corr=12 u=200 asset=0 amt=6000000000000 newAvail=6000000000000",
                "BALANCE u=200 asset=0 avail=6000000000000 locked=0",
                "HOLDACK corr=21 order=1 u=100 asset=1 amt=100000000",
                "BALANCE u=100 asset=1 avail=0 locked=100000000",
                "HOLDACK corr=22 order=2 u=200 asset=0 amt=6000000000000",
                "BALANCE u=200 asset=0 avail=0 locked=6000000000000",
                "BALANCE u=200 asset=0 avail=0 locked=0",
                "BALANCE u=200 asset=1 avail=100000000 locked=0",
                "BALANCE u=100 asset=1 avail=0 locked=0",
                "BALANCE u=100 asset=0 avail=6000000000000 locked=0",
                "SETTLED tradeId=1 buyer=200 seller=100");
        assertEquals(expected, egress.lines);
    }

    @Test
    public void feedPathAdvancesConsumePositionAndAnswersFeedQuery() {
        CoreEngine engine = new CoreEngine();
        CapturingEgress egress = new CapturingEgress();
        engine.setEventSink(new CoreEventPublisher(egress, () -> false));
        CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine, new SettlementProjector(engine));

        deposit(demuxer, 1, 100, Asset.BTC.id(), FixedPoint.fromDouble(2.0));
        deposit(demuxer, 2, 200, Asset.USD.id(), FixedPoint.fromDouble(120000.0));
        hold(demuxer, 3, 1, 100, Asset.BTC.id(), FixedPoint.fromDouble(2.0));      // sell 2 BTC
        hold(demuxer, 4, 2, 200, Asset.USD.id(), FixedPoint.fromDouble(120000.0)); // buy budget

        // A feed-forward settle stamped with the ME journal position advances the cursor with the money.
        settleAt(demuxer, 7_777L, 1, 1, 2, 200, 1, 100,
                FixedPoint.fromDouble(60000.0), FixedPoint.fromDouble(1.0), true);
        assertEquals(7_777L, engine.getConsumePosition());
        assertEquals(1L, engine.getLastAppliedTradeId());

        // Terminal for the half-consumed sell releases its residual (1 BTC) and advances further.
        terminalRelease(demuxer, 7_900L, 1, 100);
        assertEquals(7_900L, engine.getConsumePosition());
        assertEquals(FixedPoint.fromDouble(1.0), engine.account(100).available(Asset.BTC.id()));
        assertEquals(0L, engine.account(100).locked(Asset.BTC.id()));

        // Terminal for an unknown order is a money no-op but still advances the cursor.
        terminalRelease(demuxer, 8_000L, 999, 100);
        assertEquals(8_000L, engine.getConsumePosition());

        // An over-replayed (stale) position never regresses the cursor.
        terminalRelease(demuxer, 7_500L, 998, 100);
        assertEquals(8_000L, engine.getConsumePosition());

        // The feed query answers cursor + settlement high-water, decoded back off the wire.
        egress.lines.clear();
        queryFeedPosition(demuxer, 42);
        assertEquals(List.of("FEEDPOS corr=42 consumePos=8000 lastTradeId=1"), egress.lines);
    }

    /**
     * The v5 SettleBatch ingress: entries apply strictly in group order with per-entry semantics
     * identical to single Settle — including the tradeId idempotency high-water and the
     * journalPosition -> consumePosition advance. A batch straddling the high-water must skip the
     * already-applied entry and apply the rest, exactly as three single Settles would.
     */
    @Test
    public void settleBatchAppliesEntriesInOrderWithSingleSettleSemantics() {
        CoreEngine engine = new CoreEngine();
        CapturingEgress egress = new CapturingEgress();
        engine.setEventSink(new CoreEventPublisher(egress, () -> false));
        CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine, new SettlementProjector(engine));

        // Seller has 2 BTC held, buyer has 120k USD held: room for exactly two 1-BTC settles.
        deposit(demuxer, 1, 100, Asset.BTC.id(), FixedPoint.fromDouble(2.0));
        deposit(demuxer, 2, 200, Asset.USD.id(), FixedPoint.fromDouble(120000.0));
        hold(demuxer, 3, 1, 100, Asset.BTC.id(), FixedPoint.fromDouble(2.0));
        hold(demuxer, 4, 2, 200, Asset.USD.id(), FixedPoint.fromDouble(120000.0));

        // Trade 1 lands as a single Settle: the high-water is now 1.
        settleAt(demuxer, 5_000L, 1, 1, 2, 200, 1, 100,
                FixedPoint.fromDouble(60000.0), FixedPoint.fromDouble(1.0), true);
        egress.lines.clear();

        // Batch of [trade 1 (already applied), trade 2 (new)]: entry 1 must be an idempotent no-op,
        // entry 2 must settle, and the cursor must land on the LAST entry's journalPosition.
        SettleBatchEncoder batchEncoder = new SettleBatchEncoder();
        SettleBatchEncoder.SettlesEncoder g = batchEncoder
                .wrapAndApplyHeader(ingress, 0, header)
                .settlesCount(2);
        g.next()
                .tradeId(1).marketId(1)
                .takerOrderId(2).takerUserId(200).makerOrderId(1).makerUserId(100)
                .price(FixedPoint.fromDouble(60000.0)).quantity(FixedPoint.fromDouble(1.0))
                .takerIsBuy(BoolFlag.TRUE).journalPosition(5_000L);
        g.next()
                .tradeId(2).marketId(1)
                .takerOrderId(2).takerUserId(200).makerOrderId(1).makerUserId(100)
                .price(FixedPoint.fromDouble(60000.0)).quantity(FixedPoint.fromDouble(1.0))
                .takerIsBuy(BoolFlag.TRUE).journalPosition(6_000L);
        demuxer.dispatchTrusted(ingress, 0,
                MessageHeaderEncoder.ENCODED_LENGTH + batchEncoder.encodedLength(), 1000L);

        // Only trade 2 applied: exactly one settle's egress (4 balance lines + 1 SETTLED).
        assertEquals(List.of(
                "BALANCE u=200 asset=0 avail=0 locked=0",
                "BALANCE u=200 asset=1 avail=200000000 locked=0",
                "BALANCE u=100 asset=1 avail=0 locked=0",
                "BALANCE u=100 asset=0 avail=12000000000000 locked=0",
                "SETTLED tradeId=2 buyer=200 seller=100"), egress.lines);

        // Money ended where two settles put it, not three.
        assertEquals(FixedPoint.fromDouble(2.0), engine.account(200).available(Asset.BTC.id()));
        assertEquals(FixedPoint.fromDouble(120000.0), engine.account(100).available(Asset.USD.id()));
        assertEquals(2L, engine.getLastAppliedTradeId());
        assertEquals("cursor advances to the batch's last journalPosition",
                6_000L, engine.getConsumePosition());
    }

    @Test
    public void withdrawAckAndRejectRoundTrip() {
        CoreEngine engine = new CoreEngine();
        CapturingEgress egress = new CapturingEgress();
        engine.setEventSink(new CoreEventPublisher(egress, () -> false));
        CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine, new SettlementProjector(engine));

        deposit(demuxer, 1, 300, Asset.USD.id(), FixedPoint.fromDouble(1000.0));
        withdraw(demuxer, 2, 300, Asset.USD.id(), FixedPoint.fromDouble(300.0));   // accepted
        withdraw(demuxer, 3, 300, Asset.USD.id(), FixedPoint.fromDouble(800.0));   // rejected (only 700 left)

        List<String> expected = List.of(
                "DEPOSITACK corr=1 u=300 asset=0 amt=100000000000 newAvail=100000000000",
                "BALANCE u=300 asset=0 avail=100000000000 locked=0",
                "WITHDRAWACK corr=2 u=300 asset=0 amt=30000000000 newAvail=70000000000",
                "BALANCE u=300 asset=0 avail=70000000000 locked=0",
                "WITHDRAWREJECT corr=3 u=300 asset=0 amt=80000000000 reason=INSUFFICIENT_FUNDS");
        assertEquals(expected, egress.lines);
    }

    @Test
    public void snapshotQueriesRoundTrip() {
        CoreEngine engine = new CoreEngine();
        CapturingEgress egress = new CapturingEgress();
        engine.setEventSink(new CoreEventPublisher(egress, () -> false));
        CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine, new SettlementProjector(engine));

        deposit(demuxer, 0, 100, Asset.USD.id(), FixedPoint.fromDouble(1000.0));
        deposit(demuxer, 0, 200, Asset.BTC.id(), FixedPoint.fromDouble(2.0));
        hold(demuxer, 0, 1, 100, Asset.USD.id(), FixedPoint.fromDouble(600.0));
        hold(demuxer, 0, 2, 200, Asset.BTC.id(), FixedPoint.fromDouble(0.5));
        egress.lines.clear(); // drop the setup egress; assert only the query answers

        requestBalanceSnapshot(demuxer, 777);
        requestHoldSnapshot(demuxer, 888);

        List<String> expected = List.of(
                // balances streamed userId-ascending, asset-ascending; both users have exactly one asset
                "BALANCE u=100 asset=0 avail=40000000000 locked=60000000000",
                "BALANCE u=200 asset=1 avail=150000000 locked=50000000",
                "BALSNAPEND corr=777 count=2",
                // holds streamed userId-ascending then orderId-ascending
                "HOLDSNAPENTRY order=1 u=100 asset=0 remaining=60000000000",
                "HOLDSNAPENTRY order=2 u=200 asset=1 remaining=50000000",
                "HOLDSNAPEND corr=888 count=2");
        assertEquals(expected, egress.lines);
    }

    @Test
    public void initTradeHighWaterPrimesOnlyVirginLedger() {
        CoreEngine engine = new CoreEngine();
        CapturingEgress egress = new CapturingEgress();
        engine.setEventSink(new CoreEventPublisher(egress, () -> false));
        CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine, new SettlementProjector(engine));

        // Virgin ledger: the primer is accepted and seeds the scalars, emitting no egress.
        initTradeHighWater(demuxer, 500L, 12345L);
        assertEquals(500L, engine.getLastAppliedTradeId());
        assertEquals(12345L, engine.getConsumePosition());
        assertEquals(0, egress.lines.size());

        // After activity the ledger is no longer virgin: a second primer is a strict no-op.
        deposit(demuxer, 0, 100, Asset.USD.id(), FixedPoint.fromDouble(1.0));
        initTradeHighWater(demuxer, 999L, 99999L);
        assertEquals("high-water unchanged by refused primer", 500L, engine.getLastAppliedTradeId());
        assertEquals("consumePosition unchanged by refused primer", 12345L, engine.getConsumePosition());
    }

    // ---- ingress SBE encoding ----

    private void deposit(CoreSbeDemuxer demuxer, long corr, long userId, int assetId, long amount) {
        depositEncoder.wrapAndApplyHeader(ingress, 0, header)
                .correlationId(corr).userId(userId).assetId(assetId).amount(amount).requestIdHigh(0).requestIdLow(0);
        demuxer.dispatchTrusted(ingress, 0, MessageHeaderEncoder.ENCODED_LENGTH + depositEncoder.encodedLength(), 1000L);
    }

    private void withdraw(CoreSbeDemuxer demuxer, long corr, long userId, int assetId, long amount) {
        withdrawEncoder.wrapAndApplyHeader(ingress, 0, header)
                .correlationId(corr).userId(userId).assetId(assetId).amount(amount).requestIdHigh(0).requestIdLow(0);
        demuxer.dispatchTrusted(ingress, 0, MessageHeaderEncoder.ENCODED_LENGTH + withdrawEncoder.encodedLength(), 1000L);
    }

    private void hold(CoreSbeDemuxer demuxer, long corr, long orderId, long userId, int assetId, long amount) {
        holdEncoder.wrapAndApplyHeader(ingress, 0, header)
                .correlationId(corr).orderId(orderId).userId(userId).assetId(assetId).amount(amount);
        demuxer.dispatchTrusted(ingress, 0, MessageHeaderEncoder.ENCODED_LENGTH + holdEncoder.encodedLength(), 1000L);
    }

    private void settle(CoreSbeDemuxer demuxer, long tradeId, int marketId, long takerOrder, long takerUser,
                        long makerOrder, long makerUser, long price, long qty, boolean takerIsBuy) {
        settleAt(demuxer, 0L, tradeId, marketId, takerOrder, takerUser, makerOrder, makerUser, price, qty, takerIsBuy);
    }

    private void settleAt(CoreSbeDemuxer demuxer, long journalPosition, long tradeId, int marketId,
                          long takerOrder, long takerUser, long makerOrder, long makerUser,
                          long price, long qty, boolean takerIsBuy) {
        settleEncoder.wrapAndApplyHeader(ingress, 0, header)
                .tradeId(tradeId).marketId(marketId)
                .takerOrderId(takerOrder).takerUserId(takerUser)
                .makerOrderId(makerOrder).makerUserId(makerUser)
                .price(price).quantity(qty)
                .takerIsBuy(takerIsBuy ? BoolFlag.TRUE : BoolFlag.FALSE)
                .journalPosition(journalPosition);
        demuxer.dispatchTrusted(ingress, 0, MessageHeaderEncoder.ENCODED_LENGTH + settleEncoder.encodedLength(), 1000L);
    }

    private void terminalRelease(CoreSbeDemuxer demuxer, long journalPosition, long orderId, long userId) {
        terminalReleaseEncoder.wrapAndApplyHeader(ingress, 0, header)
                .journalPosition(journalPosition).orderId(orderId).userId(userId).timestamp(1000L);
        demuxer.dispatchTrusted(ingress, 0, MessageHeaderEncoder.ENCODED_LENGTH + terminalReleaseEncoder.encodedLength(), 1000L);
    }

    private void queryFeedPosition(CoreSbeDemuxer demuxer, long corr) {
        queryFeedPosEncoder.wrapAndApplyHeader(ingress, 0, header).correlationId(corr);
        demuxer.dispatchTrusted(ingress, 0, MessageHeaderEncoder.ENCODED_LENGTH + queryFeedPosEncoder.encodedLength(), 1000L);
    }

    private void initTradeHighWater(CoreSbeDemuxer demuxer, long tradeId, long consumePosition) {
        initEncoder.wrapAndApplyHeader(ingress, 0, header).tradeId(tradeId).consumePosition(consumePosition);
        demuxer.dispatchTrusted(ingress, 0, MessageHeaderEncoder.ENCODED_LENGTH + initEncoder.encodedLength(), 1000L);
    }

    private void requestBalanceSnapshot(CoreSbeDemuxer demuxer, long corr) {
        balSnapReqEncoder.wrapAndApplyHeader(ingress, 0, header).correlationId(corr);
        demuxer.dispatchTrusted(ingress, 0, MessageHeaderEncoder.ENCODED_LENGTH + balSnapReqEncoder.encodedLength(), 1000L);
    }

    private void requestHoldSnapshot(CoreSbeDemuxer demuxer, long corr) {
        holdSnapReqEncoder.wrapAndApplyHeader(ingress, 0, header).correlationId(corr);
        demuxer.dispatchTrusted(ingress, 0, MessageHeaderEncoder.ENCODED_LENGTH + holdSnapReqEncoder.encodedLength(), 1000L);
    }

    /**
     * Every egress message must be filed under the channel a subscriber would expect. This is not
     * cosmetic: a frame filed under the wrong channel is silently dropped for any session that did not
     * subscribe to that channel, which looks exactly like the engine never emitting it. A new message
     * added without a channel decision would land here.
     */
    @Test
    public void everyEventIsFiledUnderTheChannelSubscribersExpect() {
        final CapturingEgress egress = new CapturingEgress();
        final CoreEventPublisher p = new CoreEventPublisher(egress, () -> false);

        p.onHoldAck(1, 2, 3, 0, 100);
        assertChannel(egress, CoreEventPublisher.CH_ACKS, "HoldAck");
        p.onHoldReject(1, 2, 3, 0, 100, com.openexchange.core.domain.RejectReason.INSUFFICIENT_FUNDS);
        assertChannel(egress, CoreEventPublisher.CH_ACKS, "HoldReject");
        p.onDepositAck(1, 2, 0, 100, 100, false);
        assertChannel(egress, CoreEventPublisher.CH_ACKS, "DepositAck");
        p.onWithdrawAck(1, 2, 0, 100, 0, false);
        assertChannel(egress, CoreEventPublisher.CH_ACKS, "WithdrawAck");
        p.onWithdrawReject(1, 2, 0, 100, com.openexchange.core.domain.RejectReason.INSUFFICIENT_FUNDS);
        assertChannel(egress, CoreEventPublisher.CH_ACKS, "WithdrawReject");
        p.onFeedPositionReport(1, 42, 7, true);
        assertChannel(egress, CoreEventPublisher.CH_ACKS, "FeedPositionReport");

        p.onBalanceUpdate(2, 0, 100, 0);
        assertChannel(egress, CoreEventPublisher.CH_BALANCES, "BalanceUpdate");

        p.onSettlementApplied(9, 1, 2);
        assertChannel(egress, CoreEventPublisher.CH_SETTLEMENTS, "SettlementApplied");
        p.onSettleFault(9, 1, 2, 0, 5, 5);
        assertChannel(egress, CoreEventPublisher.CH_SETTLEMENTS, "SettleFault");

        p.onBalanceSnapshotEnd(1, 3);
        assertChannel(egress, CoreEventPublisher.CH_SNAPSHOTS, "BalanceSnapshotEnd");
        p.onHoldSnapshotEntry(1, 2, 0, 50);
        assertChannel(egress, CoreEventPublisher.CH_SNAPSHOTS, "HoldSnapshotEntry");
        p.onHoldSnapshotEnd(1, 1);
        assertChannel(egress, CoreEventPublisher.CH_SNAPSHOTS, "HoldSnapshotEnd");
    }

    /**
     * The routing table, method by method: request-scoped events go to the ORIGIN session only,
     * shared streams BROADCAST. Misrouting is silently wrong in both directions — an ORIGIN frame
     * broadcast resurrects the foreign-ack fanout this table removed; a BROADCAST frame origin-scoped
     * starves every other consumer of money events. BalanceUpdate is the context-dependent one:
     * BROADCAST live, ORIGIN while a query reply is being streamed (the balance-snapshot entries).
     */
    @Test
    public void everyEventIsRoutedToOriginOrBroadcastAsDesigned() {
        final boolean[] queryReply = {false};
        final CapturingEgress egress = new CapturingEgress();
        final CoreEventPublisher p = new CoreEventPublisher(egress, () -> queryReply[0]);

        p.onDepositAck(1, 2, 0, 100, 100, false);
        assertRouting(egress, CoreEventPublisher.Routing.ORIGIN, "DepositAck");
        p.onWithdrawAck(1, 2, 0, 100, 0, false);
        assertRouting(egress, CoreEventPublisher.Routing.ORIGIN, "WithdrawAck");
        p.onHoldAck(1, 2, 3, 0, 100);
        assertRouting(egress, CoreEventPublisher.Routing.ORIGIN, "HoldAck");
        p.onHoldReject(1, 2, 3, 0, 100, com.openexchange.core.domain.RejectReason.INSUFFICIENT_FUNDS);
        assertRouting(egress, CoreEventPublisher.Routing.ORIGIN, "HoldReject");
        p.onWithdrawReject(1, 2, 0, 100, com.openexchange.core.domain.RejectReason.INSUFFICIENT_FUNDS);
        assertRouting(egress, CoreEventPublisher.Routing.ORIGIN, "WithdrawReject");
        p.onFeedPositionReport(1, 42, 7, true);
        assertRouting(egress, CoreEventPublisher.Routing.ORIGIN, "FeedPositionReport");
        p.onBalanceSnapshotEnd(1, 3);
        assertRouting(egress, CoreEventPublisher.Routing.ORIGIN, "BalanceSnapshotEnd");
        p.onHoldSnapshotEntry(1, 2, 0, 50);
        assertRouting(egress, CoreEventPublisher.Routing.ORIGIN, "HoldSnapshotEntry");
        p.onHoldSnapshotEnd(1, 1);
        assertRouting(egress, CoreEventPublisher.Routing.ORIGIN, "HoldSnapshotEnd");

        p.onSettlementApplied(9, 1, 2);
        assertRouting(egress, CoreEventPublisher.Routing.BROADCAST, "SettlementApplied");
        p.onSettleFault(9, 1, 2, 0, 5, 5);
        assertRouting(egress, CoreEventPublisher.Routing.BROADCAST, "SettleFault");

        p.onBalanceUpdate(2, 0, 100, 0);
        assertRouting(egress, CoreEventPublisher.Routing.BROADCAST, "live BalanceUpdate");
        queryReply[0] = true;
        p.onBalanceUpdate(2, 0, 100, 0);
        assertRouting(egress, CoreEventPublisher.Routing.ORIGIN, "snapshot-reply BalanceUpdate");
        queryReply[0] = false;
        p.onBalanceUpdate(2, 0, 100, 0);
        assertRouting(egress, CoreEventPublisher.Routing.BROADCAST, "live BalanceUpdate after the reply");
    }

    // ---- (contract 8.1 assets, 8.3): money-schema v7 templates and tails ----

    /** Copies every emitted frame (the publisher reuses one scratch buffer). */
    private static final class RawEgress implements CoreEventPublisher.Egress {
        final List<byte[]> frames = new ArrayList<>();

        @Override
        public void emit(MutableDirectBuffer buffer, int offset, int length, int channel, CoreEventPublisher.Routing routing) {
            final byte[] copy = new byte[length];
            buffer.getBytes(offset, copy);
            frames.add(copy);
        }

        UnsafeBuffer last() {
            return new UnsafeBuffer(frames.get(frames.size() - 1));
        }
    }

    private static MessageHeaderDecoder headerOf(final UnsafeBuffer b) {
        return new MessageHeaderDecoder().wrap(b, 0);
    }

    /** An OrderEvent whose body is all 0xFF where the order carries a long: dirties the publisher scratch. */
    private static UnsafeBuffer dirtyScratch(final CoreEventPublisher p, final RawEgress egress) {
        final com.openexchange.core.application.engine.order.CoreOrder o = new com.openexchange.core.application.engine.order.CoreOrder();
        o.clear();
        o.orderId = -1; o.userId = -1; o.price = -1; o.stopPrice = -1; o.quantity = -1; o.filledQty = -1; o.remainingQty = -1;
        o.holdAmount = -1; o.clientOrderIdHigh = -1; o.clientOrderIdLow = -1; o.createdAtMs = -1; o.currentLegId = -1;
        o.marketId = -1;
        o.timeInForce = 1;
        o.cumQuoteQty = -1; o.pendingClientOrderIdHigh = -1; o.pendingClientOrderIdLow = -1;
        p.onOrderEvent(-1L, -1L, o, com.openexchange.core.domain.EventKind.ACK_NEW,
                com.openexchange.core.domain.CoreRejectReason.NONE, -1L, -1L, -1L, -1L, -1L, 255, 2);
        return egress.last();
    }

    @Test
    public void v7NewTemplatesRoundTrip() {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[2048]);
        final MessageHeaderEncoder he = new MessageHeaderEncoder();
        final MessageHeaderDecoder hd = new MessageHeaderDecoder();

        new com.openexchange.core.infrastructure.generated.FeedHaltEncoder().wrapAndApplyHeader(b, 0, he).correlationId(1)
                .reason(com.openexchange.core.infrastructure.generated.FeedHaltReason.SETTLE_REFUSED).meEpochSeen(2)
                .expectedJournalSeq(3).seenJournalSeq(4).bridgeIdentity(5);
        final var fh = new com.openexchange.core.infrastructure.generated.FeedHaltDecoder().wrapAndApplyHeader(b, 0, hd);
        assertEquals(66, hd.templateId());
        assertEquals(11, hd.version());
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L), List.of(fh.correlationId(), fh.meEpochSeen(), fh.expectedJournalSeq(),
                fh.seenJournalSeq(), fh.bridgeIdentity()));
        assertEquals(com.openexchange.core.infrastructure.generated.FeedHaltReason.SETTLE_REFUSED, fh.reason());

        for (final int n : new int[] {0, 1, 48}) {
            final var re = new com.openexchange.core.infrastructure.generated.MeCommandReleaseEncoder().wrapAndApplyHeader(b, 0, he)
                    .egressSeq(10).journalSeq(11).meEpoch(12).releaseSeq(13).ledgerSize(14).ledgerCapacity(15).tombstoneRanges(16);
            final var g = re.releasesCount(n);
            for (int i = 0; i < n; i++) {
                g.next().commandIdHigh(100 + i).idLowFloor(4 * i)
                        .scope(i % 2 == 0 ? com.openexchange.core.infrastructure.generated.ReleaseScope.UP_TO
                                : com.openexchange.core.infrastructure.generated.ReleaseScope.ORDER)
                        .result(com.openexchange.core.infrastructure.generated.ReleaseResult.get((short) (i % 3)))
                        .removed(i);
            }
            assertEquals(MessageHeaderEncoder.ENCODED_LENGTH + 44 + 4 + 22 * n, MessageHeaderEncoder.ENCODED_LENGTH + re.encodedLength());
            final var rd = new com.openexchange.core.infrastructure.generated.MeCommandReleaseDecoder().wrapAndApplyHeader(b, 0, hd);
            assertEquals(List.of(10L, 11L, 12L, 13L), List.of(rd.egressSeq(), rd.journalSeq(), rd.meEpoch(), rd.releaseSeq()));
            assertEquals(List.of(14, 15, 16), List.of(rd.ledgerSize(), rd.ledgerCapacity(), rd.tombstoneRanges()));
            int i = 0;
            for (final var e : rd.releases()) {
                assertEquals(100 + i, e.commandIdHigh());
                assertEquals(4L * i, e.idLowFloor());
                assertEquals(i % 2, e.scopeRaw());
                assertEquals(i % 3, e.resultRaw());
                assertEquals(i, e.removed());
                i++;
            }
            assertEquals(n, i);
        }

        new com.openexchange.core.infrastructure.generated.MeEngineConfigEncoder().wrapAndApplyHeader(b, 0, he)
                .egressSeq(20).journalSeq(1).meEpoch(21).configVersion(3).behaviorVersion(2).ledgerCapacity(100_000L)
                .maxWireVersion(12).decision(com.openexchange.core.infrastructure.generated.ConfigDecision.BUMP);
        final var ec = new com.openexchange.core.infrastructure.generated.MeEngineConfigDecoder().wrapAndApplyHeader(b, 0, hd);
        assertEquals(List.of(20L, 1L, 21L, 3L, 2L, 100_000L), List.of(ec.egressSeq(), ec.journalSeq(), ec.meEpoch(),
                ec.configVersion(), ec.behaviorVersion(), ec.ledgerCapacity()));
        assertEquals(12, ec.maxWireVersion());
        assertEquals(com.openexchange.core.infrastructure.generated.ConfigDecision.BUMP, ec.decision());

        new com.openexchange.core.infrastructure.generated.FeedLatchClearEncoder().wrapAndApplyHeader(b, 0, he).correlationId(30)
                .haltReason(com.openexchange.core.infrastructure.generated.FeedHaltReason.GAP).journalSeq(31);
        final var lc = new com.openexchange.core.infrastructure.generated.FeedLatchClearDecoder().wrapAndApplyHeader(b, 0, hd);
        assertEquals(76, hd.templateId());
        assertEquals(30, lc.correlationId());
        assertEquals(com.openexchange.core.infrastructure.generated.FeedHaltReason.GAP, lc.haltReason());
        assertEquals(31, lc.journalSeq());

        new com.openexchange.core.infrastructure.generated.RegisterSessionEncoder().wrapAndApplyHeader(b, 0, he).correlationId(40)
                .sessionClass(com.openexchange.core.infrastructure.generated.SessionClass.REPLICA).readerKind((short) 0)
                .resumable(BoolFlag.TRUE).identity(0).sourceEpoch(0);
        final var rs = new com.openexchange.core.infrastructure.generated.RegisterSessionDecoder().wrapAndApplyHeader(b, 0, hd);
        assertEquals(7, rs.sessionClassRaw());
        assertEquals(com.openexchange.core.infrastructure.generated.SessionClass.REPLICA, rs.sessionClass());
    }

    @Test
    public void v7FeedAndBatchTailsRoundTrip() {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[8192]);
        final MessageHeaderEncoder he = new MessageHeaderEncoder();
        final MessageHeaderDecoder hd = new MessageHeaderDecoder();
        new com.openexchange.core.infrastructure.generated.MeCommandOutcomeEncoder().wrapAndApplyHeader(b, 0, he)
                .result(8).meEpoch(1).journalSeq(2).timeInForce((short) 2).expectedOldRemaining(3).ledgerSize(4)
                .ledgerCapacity(5).behaviorVersion(6);
        final var oc = new com.openexchange.core.infrastructure.generated.MeCommandOutcomeDecoder().wrapAndApplyHeader(b, 0, hd);
        assertEquals(List.of(8L, 1L, 2L, 2L, 3L, 4L, 5L, 6L), List.of((long) oc.result(), oc.meEpoch(), oc.journalSeq(),
                (long) oc.timeInForce(), oc.expectedOldRemaining(), (long) oc.ledgerSize(), (long) oc.ledgerCapacity(),
                oc.behaviorVersion()));

        new com.openexchange.core.infrastructure.generated.MeJournalTerminalEncoder().wrapAndApplyHeader(b, 0, he)
                .journalSeq(9).rejectReason((short) 254);
        final var jt = new com.openexchange.core.infrastructure.generated.MeJournalTerminalDecoder().wrapAndApplyHeader(b, 0, hd);
        assertEquals(9, jt.journalSeq());
        assertEquals(254, jt.rejectReason());

        final var tb = new com.openexchange.core.infrastructure.generated.MeJournalTradeBatchEncoder().wrapAndApplyHeader(b, 0, he);
        final var tg = tb.tradesCount(64);
        for (int i = 0; i < 64; i++) {
            tg.next().tradeId(i).journalSeq(1_000 + i);
        }
        assertEquals(6988, MessageHeaderEncoder.ENCODED_LENGTH + tb.encodedLength());
        int i = 0;
        for (final var t : new com.openexchange.core.infrastructure.generated.MeJournalTradeBatchDecoder().wrapAndApplyHeader(b, 0, hd).trades()) {
            assertEquals(1_000 + i, t.journalSeq());
            i++;
        }
        assertEquals(64, i);

        final var ob = new com.openexchange.core.infrastructure.generated.OrderEventBatchEncoder().wrapAndApplyHeader(b, 0, he);
        final var og = ob.eventsCount(42);
        for (int k = 0; k < 42; k++) {
            og.next().orderId(k).meReason((short) (k == 0 ? 255 : k));
        }
        assertEquals(8076, MessageHeaderEncoder.ENCODED_LENGTH + ob.encodedLength());
        i = 0;
        for (final var e : new com.openexchange.core.infrastructure.generated.OrderEventBatchDecoder().wrapAndApplyHeader(b, 0, hd).events()) {
            assertEquals(i == 0 ? 255 : i, e.meReason());
            i++;
        }
        assertEquals(42, i);

        final var db = new com.openexchange.core.infrastructure.generated.MeDispatchBatchEncoder().wrapAndApplyHeader(b, 0, he);
        final var dg = db.dispatchesCount(64);
        for (int k = 0; k < 64; k++) {
            dg.next().dispatchSeq(k).releaseScope(com.openexchange.core.infrastructure.generated.ReleaseScope.ORDER)
                    .expectedOldRemaining(k * 10L);
        }
        i = 0;
        for (final var d : new com.openexchange.core.infrastructure.generated.MeDispatchBatchDecoder().wrapAndApplyHeader(b, 0, hd).dispatches()) {
            assertEquals(com.openexchange.core.infrastructure.generated.ReleaseScope.ORDER, d.releaseScope());
            assertEquals(i * 10L, d.expectedOldRemaining());
            i++;
        }
        assertEquals(64, i);
    }

    /**
     * WithdrawReject (14) carries the v6 {@code duplicate} flag. The publisher must write it on every frame: the
     * scratch buffer is reused, so an unwritten field ships whatever byte the previous frame left there, and a strict
     * decoder refuses it ({@code bad_value duplicate}). Over a dirty scratch the field must decode FALSE, never the
     * leftover byte.
     */
    @Test
    public void withdrawRejectWritesDuplicateOverADirtyScratch() {
        final RawEgress egress = new RawEgress();
        final CoreEventPublisher p = new CoreEventPublisher(egress, () -> false);
        final int at = MessageHeaderEncoder.ENCODED_LENGTH + WithdrawRejectDecoder.duplicateEncodingOffset();
        final UnsafeBuffer dirty = dirtyScratch(p, egress);
        // precondition: the duplicate byte starts over a value that is neither FALSE nor TRUE
        final int stale = dirty.getByte(at) & 0xFF;
        assertTrue("dirty scratch byte at duplicate = " + stale, stale != 0 && stale != 1);

        p.onWithdrawReject(7L, 2L, 0, 100L, com.openexchange.core.domain.RejectReason.INSUFFICIENT_FUNDS);
        final UnsafeBuffer f = egress.last();
        assertEquals(WithdrawRejectDecoder.TEMPLATE_ID, headerOf(f).templateId());
        final WithdrawRejectDecoder d = new WithdrawRejectDecoder().wrapAndApplyHeader(f, 0, headerOf(f));
        assertEquals(30, headerOf(f).blockLength());
        assertEquals("duplicate raw byte", BoolFlag.FALSE.value(), d.duplicateRaw());
        assertEquals(BoolFlag.FALSE, d.duplicate());
        assertEquals(7L, d.correlationId());
        assertEquals(com.openexchange.core.infrastructure.generated.RejectReason.INSUFFICIENT_FUNDS, d.reason());
    }

    /**
     * The same flag through the real engine with requestIds. Money commands remember only ACCEPTED decisions
     * (CoreEngine.applyWithdraw), so no WithdrawReject ever replays a stored decision: a refused withdrawal retried
     * under the same requestId is decided afresh, and a payload mismatch against a remembered accept is a fresh
     * refusal. Every WithdrawReject is duplicate FALSE; only the replayed accept (WithdrawAck) is duplicate TRUE.
     */
    @Test
    public void withdrawRejectDuplicateIsFalseForFreshAndRetriedRejectsThroughTheEngine() {
        final CoreEngine engine = new CoreEngine();
        final RawEgress egress = new RawEgress();
        engine.setEventSink(new CoreEventPublisher(egress, () -> false));
        final CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine, new SettlementProjector(engine));
        final int usd = Asset.USD.id();
        final long u = 300L;

        depositReq(demuxer, 1, u, usd, FixedPoint.fromDouble(1000.0), 9L, 1L);
        // fresh reject: more than the balance
        withdrawReq(demuxer, 2, u, usd, FixedPoint.fromDouble(5000.0), 9L, 2L);
        assertWithdrawReject(egress.last(), 2L, "INSUFFICIENT_FUNDS", BoolFlag.FALSE);
        // the same requestId and payload again: refusals are not remembered, so this is a fresh decision too
        withdrawReq(demuxer, 3, u, usd, FixedPoint.fromDouble(5000.0), 9L, 2L);
        assertWithdrawReject(egress.last(), 3L, "INSUFFICIENT_FUNDS", BoolFlag.FALSE);
        // an accepted withdrawal is remembered ...
        withdrawReq(demuxer, 4, u, usd, FixedPoint.fromDouble(10.0), 9L, 3L);
        // ... its exact retry replays the stored accept: WithdrawAck duplicate TRUE (the sibling)
        withdrawReq(demuxer, 5, u, usd, FixedPoint.fromDouble(10.0), 9L, 3L);
        final UnsafeBuffer ack = egress.last();
        assertEquals(WithdrawAckDecoder.TEMPLATE_ID, headerOf(ack).templateId());
        final WithdrawAckDecoder wa = new WithdrawAckDecoder().wrapAndApplyHeader(ack, 0, headerOf(ack));
        assertEquals(5L, wa.correlationId());
        assertEquals(BoolFlag.TRUE, wa.duplicate());
        // ... and another payload under that requestId is a fresh refusal, not a replay
        withdrawReq(demuxer, 6, u, usd, FixedPoint.fromDouble(11.0), 9L, 3L);
        assertWithdrawReject(egress.last(), 6L, "REQUEST_ID_MISMATCH", BoolFlag.FALSE);
        // an unknown user: fresh reject without an account
        withdrawReq(demuxer, 7, 301L, usd, FixedPoint.fromDouble(1.0), 9L, 4L);
        assertWithdrawReject(egress.last(), 7L, "INSUFFICIENT_FUNDS", BoolFlag.FALSE);
    }

    private static void assertWithdrawReject(final UnsafeBuffer f, final long corr, final String reason, final BoolFlag dup) {
        assertEquals(WithdrawRejectDecoder.TEMPLATE_ID, headerOf(f).templateId());
        final WithdrawRejectDecoder d = new WithdrawRejectDecoder().wrapAndApplyHeader(f, 0, headerOf(f));
        assertEquals(corr, d.correlationId());
        assertEquals(reason, d.reason().name());
        assertEquals("WithdrawReject corr=" + corr + " duplicate raw byte", dup.value(), d.duplicateRaw());
    }

    private void depositReq(CoreSbeDemuxer demuxer, long corr, long userId, int assetId, long amount, long high, long low) {
        depositEncoder.wrapAndApplyHeader(ingress, 0, header)
                .correlationId(corr).userId(userId).assetId(assetId).amount(amount).requestIdHigh(high).requestIdLow(low);
        demuxer.dispatchTrusted(ingress, 0, MessageHeaderEncoder.ENCODED_LENGTH + depositEncoder.encodedLength(), 1000L);
    }

    private void withdrawReq(CoreSbeDemuxer demuxer, long corr, long userId, int assetId, long amount, long high, long low) {
        withdrawEncoder.wrapAndApplyHeader(ingress, 0, header)
                .correlationId(corr).userId(userId).assetId(assetId).amount(amount).requestIdHigh(high).requestIdLow(low);
        demuxer.dispatchTrusted(ingress, 0, MessageHeaderEncoder.ENCODED_LENGTH + withdrawEncoder.encodedLength(), 1000L);
    }

    /** 4.6: the publisher writes the value of every appended egress field, over a dirty scratch buffer. */
    @Test
    public void publisherWritesTheS1ValuesOfTheV7Tails() {
        final RawEgress egress = new RawEgress();
        final CoreEventPublisher p = new CoreEventPublisher(egress, () -> false);

        // 17 FeedPositionReport: 0, 0, FALSE, NONE
        UnsafeBuffer dirty = dirtyScratch(p, egress);
        // precondition: every v7 field of 17 (meEpoch @25, lastAppliedJournalSeq @33, feedHalted @41, haltReason @42)
        // starts over nonzero scratch bytes
        assertTrue(dirty.getLong(MessageHeaderEncoder.ENCODED_LENGTH + 25) != 0);
        assertTrue(dirty.getLong(MessageHeaderEncoder.ENCODED_LENGTH + 33) != 0);
        assertTrue(dirty.getByte(MessageHeaderEncoder.ENCODED_LENGTH + 41) != 0);
        assertTrue(dirty.getByte(MessageHeaderEncoder.ENCODED_LENGTH + 42) != 0);
        assertTrue(dirty.getInt(MessageHeaderEncoder.ENCODED_LENGTH + 23) != 0); // 109 gateReasons @23
        p.onFeedPositionReport(1L, 2L, 3L, true);
        UnsafeBuffer f = egress.last();
        final FeedPositionReportDecoder fp = new FeedPositionReportDecoder().wrapAndApplyHeader(f, 0, headerOf(f));
        assertEquals(43, headerOf(f).blockLength());
        assertEquals(0L, fp.meEpoch());
        assertEquals(0L, fp.lastAppliedJournalSeq());
        assertEquals(BoolFlag.FALSE, fp.feedHalted());
        assertEquals(com.openexchange.core.infrastructure.generated.FeedHaltReason.NONE, fp.haltReason());

        // 109 AdmissionState: OPEN -> 0, SUSPENDED -> 1 << gateReason
        final Object[][] gates = {
            {com.openexchange.core.domain.GateState.OPEN, com.openexchange.core.domain.GateReason.ADMIN, 0L},
            {com.openexchange.core.domain.GateState.SUSPENDED, com.openexchange.core.domain.GateReason.ADMIN, 1L},
            {com.openexchange.core.domain.GateState.SUSPENDED, com.openexchange.core.domain.GateReason.GENESIS, 1L << 5},
            {com.openexchange.core.domain.GateState.SUSPENDED, com.openexchange.core.domain.GateReason.ME_BEHAVIOR, 1L << 8},
        };
        for (final Object[] g : gates) {
            dirtyScratch(p, egress);
            p.onAdmissionState(1, (com.openexchange.core.domain.GateState) g[0], (com.openexchange.core.domain.GateReason) g[1],
                    false, 5L, 6L, false);
            f = egress.last();
            final var as = new com.openexchange.core.infrastructure.generated.AdmissionStateDecoder().wrapAndApplyHeader(f, 0, headerOf(f));
            assertEquals(g[0] + "/" + g[1], (long) g[2], as.gateReasons().getRaw());
            assertEquals(((com.openexchange.core.domain.GateReason) g[1]).code(), as.gateReasonRaw());
        }

        // 102 OrderEvent: meReason 255 (not ME-sourced)
        dirtyScratch(p, egress);
        f = egress.last();
        final OrderEventDecoderView oe = new OrderEventDecoderView(f);
        assertEquals(255, oe.meReason());

        // 104 MeDispatch (broadcast and the ORIGIN reply): releaseScope 0, expectedOldRemaining 0
        dirty = dirtyScratch(p, egress);
        assertTrue(dirty.getLong(MessageHeaderEncoder.ENCODED_LENGTH + 81) != 0);
        p.onMeDispatch(1L, 2L, 3L, com.openexchange.core.domain.DispatchKind.CREATE, 4L, 5L, 6L, 1, 0, 0, 7L, 8L, 9L, 0);
        f = egress.last();
        var md = new com.openexchange.core.infrastructure.generated.MeDispatchDecoder().wrapAndApplyHeader(f, 0, headerOf(f));
        assertEquals(89, headerOf(f).blockLength());
        assertEquals(com.openexchange.core.infrastructure.generated.ReleaseScope.UP_TO, md.releaseScope());
        assertEquals(0L, md.expectedOldRemaining());
        dirtyScratch(p, egress);
        p.onMeDispatchReply(1L, 2L, 3L, com.openexchange.core.domain.DispatchKind.CANCEL, 4L, 5L, 6L, 1, 0, 0, 7L, 8L, 9L, 0);
        f = egress.last();
        md = new com.openexchange.core.infrastructure.generated.MeDispatchDecoder().wrapAndApplyHeader(f, 0, headerOf(f));
        assertEquals(com.openexchange.core.infrastructure.generated.ReleaseScope.UP_TO, md.releaseScope());
        assertEquals(0L, md.expectedOldRemaining());
    }

    /**
     * The three appended enum values on the wire (OrderFault kinds 7 and 8, CoreRejectReason
     * 43 on an OrderReject) and the publisher's MeDispatch fields 15 and 16 (releaseScope on RELEASE_ID, the AMEND
     * reference), BROADCAST and ORIGIN alike.
     */
    @Test
    public void s8EnumAppendsAndDispatchFieldsRoundTrip() {
        final RawEgress egress = new RawEgress();
        final CoreEventPublisher p = new CoreEventPublisher(egress, () -> false);
        for (final com.openexchange.core.domain.OrderFaultKind k : new com.openexchange.core.domain.OrderFaultKind[] {
                com.openexchange.core.domain.OrderFaultKind.ME_INVALID, com.openexchange.core.domain.OrderFaultKind.ME_AMEND_MISMATCH}) {
            p.onOrderFault(k, 11L, 12L, 1, 0L, 13L, 14L);
            final UnsafeBuffer f = egress.last();
            final var d = new com.openexchange.core.infrastructure.generated.OrderFaultDecoder().wrapAndApplyHeader(f, 0, headerOf(f));
            assertEquals(k.code(), d.kindRaw());
            assertEquals(k.name(), d.kind().name());
            assertEquals(13L, d.amount());
        }
        assertEquals(7, com.openexchange.core.domain.OrderFaultKind.ME_INVALID.code());
        assertEquals(8, com.openexchange.core.domain.OrderFaultKind.ME_AMEND_MISMATCH.code());
        assertEquals(43, com.openexchange.core.domain.CoreRejectReason.ME_RELEASED.code());
        p.onOrderReject(5L, 0L, 0L, 1L, 2L, 1, 50, com.openexchange.core.domain.CoreRejectReason.ME_RELEASED, 255, 0L, 9L);
        UnsafeBuffer f = egress.last();
        final var rej = new com.openexchange.core.infrastructure.generated.OrderRejectDecoder().wrapAndApplyHeader(f, 0, headerOf(f));
        assertEquals(com.openexchange.core.infrastructure.generated.CoreRejectReason.ME_RELEASED, rej.reason());
        // 104 fields 15 and 16
        p.onMeDispatch(1L, 2L, 7L, com.openexchange.core.domain.DispatchKind.RELEASE_ID, 0L, 0L, 0L, 0, 0, 0, 0L, 0L, 0L, 0,
                com.openexchange.core.domain.ReleaseScope.ORDER, 0L);
        f = egress.last();
        var md = new com.openexchange.core.infrastructure.generated.MeDispatchDecoder().wrapAndApplyHeader(f, 0, headerOf(f));
        assertEquals(com.openexchange.core.infrastructure.generated.ReleaseScope.ORDER, md.releaseScope());
        assertEquals(7L, md.commandIdLow());
        p.onMeDispatchReply(1L, 2L, 6L, com.openexchange.core.domain.DispatchKind.AMEND, 3L, 2L, 101L, 1, 0, 0, 100L, 50L, 0L, 0,
                com.openexchange.core.domain.ReleaseScope.UP_TO, 75L);
        f = egress.last();
        md = new com.openexchange.core.infrastructure.generated.MeDispatchDecoder().wrapAndApplyHeader(f, 0, headerOf(f));
        assertEquals(75L, md.expectedOldRemaining());
        assertEquals(com.openexchange.core.infrastructure.generated.ReleaseScope.UP_TO, md.releaseScope());
        // releaseScope is written 0 on every other kind, whatever the caller passes
        p.onMeDispatch(1L, 2L, 6L, com.openexchange.core.domain.DispatchKind.CANCEL, 3L, 2L, 101L, 1, 0, 0, 0L, 0L, 0L, 0,
                com.openexchange.core.domain.ReleaseScope.ORDER, 0L);
        f = egress.last();
        md = new com.openexchange.core.infrastructure.generated.MeDispatchDecoder().wrapAndApplyHeader(f, 0, headerOf(f));
        assertEquals(com.openexchange.core.infrastructure.generated.ReleaseScope.UP_TO, md.releaseScope());
    }

    /** Fill the publisher's reused encode buffer with 0xFF, so a field the encoder skips reads as 0xFF bytes. */
    private static void fillScratch(final CoreEventPublisher p) {
        try {
            final java.lang.reflect.Field f = CoreEventPublisher.class.getDeclaredField("buffer");
            f.setAccessible(true);
            final MutableDirectBuffer b = (MutableDirectBuffer) f.get(p);
            b.setMemory(0, b.capacity(), (byte) 0xFF);
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    /** A live order record with every value distinct from 0 and from 0xFF bytes. */
    private static com.openexchange.core.application.engine.order.CoreOrder liveOrder() {
        final com.openexchange.core.application.engine.order.CoreOrder o = new com.openexchange.core.application.engine.order.CoreOrder();
        o.clear();
        o.orderId = 11; o.userId = 12; o.marketId = 1; o.price = 13; o.quantity = 14; o.filledQty = 3; o.remainingQty = 11;
        o.cumQuoteQty = 39; o.holdAssetId = 0; o.holdAmount = 15; o.clientOrderIdHigh = 16; o.clientOrderIdLow = 17;
        o.createdAtMs = 18; o.updatedAtMs = 19;
        return o;
    }

    /**
     * Every v11 field is written at every encoder site of the templates that grow (100, 102 and the ring record that 103
     * and 115 carry byte for byte, 106 root and entry): over a buffer pre-filled with 0xFF each one reads the value it
     * was given (the live record's quantities, the event's liquidity, the order's cumQuoteQty and the other side of its
     * replace, the request's correlationId), never a leftover byte and never a constant.
     */
    @Test
    public void everyV11FieldIsWrittenOverADirtyBuffer() {
        final RawEgress egress = new RawEgress();
        final CoreEventPublisher p = new CoreEventPublisher(egress, () -> false);
        final com.openexchange.core.application.engine.order.CoreOrder o = liveOrder();
        o.pendingClientOrderIdHigh = 40; o.pendingClientOrderIdLow = 41;

        // 100 OrderAck
        fillScratch(p);
        p.onOrderAck(1L, 2L, 3L, 11L, 12L, 1, com.openexchange.core.domain.OrderStatus.NEW, false, 0, 15L, 20L, 21L, 3L, 11L, 39L);
        UnsafeBuffer f = egress.last();
        assertEquals(98, headerOf(f).blockLength());
        final var ack = new com.openexchange.core.infrastructure.generated.OrderAckDecoder().wrapAndApplyHeader(f, 0, headerOf(f));
        assertEquals("OrderAck.filledQty", 3L, ack.filledQty());
        assertEquals("OrderAck.remainingQty", 11L, ack.remainingQty());
        assertEquals("OrderAck.cumQuoteQty", 39L, ack.cumQuoteQty());
        assertEquals(21L, ack.eventSeq());
        // the record is gone: 0, over the same dirty buffer
        fillScratch(p);
        p.onOrderAck(1L, 2L, 3L, 11L, 12L, 1, com.openexchange.core.domain.OrderStatus.NEW, true, 0, 0L, 20L, 0L, 0L, 0L, 0L);
        f = egress.last();
        final var gone = new com.openexchange.core.infrastructure.generated.OrderAckDecoder().wrapAndApplyHeader(f, 0, headerOf(f));
        assertEquals(List.of(0L, 0L, 0L), List.of(gone.filledQty(), gone.remainingQty(), gone.cumQuoteQty()));

        // 102 OrderEvent (and so the 103 batch entry, a copy of this body), each liquidity
        for (final int liq : new int[] {0, 1, 2}) {
            fillScratch(p);
            p.onOrderEvent(5L, 6L, o, com.openexchange.core.domain.EventKind.FILL, com.openexchange.core.domain.CoreRejectReason.NONE,
                    13L, 3L, 9L, 15L, 19L, 255, liq);
            f = egress.last();
            assertEquals(192, headerOf(f).blockLength());
            final var ev = new com.openexchange.core.infrastructure.generated.OrderEventDecoder().wrapAndApplyHeader(f, 0, headerOf(f));
            assertEquals("OrderEvent.liquidity raw", liq, ev.liquidityRaw());
            assertEquals("OrderEvent.cumQuoteQty", 39L, ev.cumQuoteQty());
            assertEquals("OrderEvent.replaceClientOrderIdHigh", 40L, ev.replaceClientOrderIdHigh());
            assertEquals("OrderEvent.replaceClientOrderIdLow", 41L, ev.replaceClientOrderIdLow());
            assertEquals(16L, ev.clientOrderIdHigh());
            assertEquals(17L, ev.clientOrderIdLow());
            assertEquals(255, ev.meReason());
        }
        // the legacy overloads carry no liquidity: the publisher refuses them rather than write a made-up one
        try {
            p.onOrderEvent(5L, 6L, o, com.openexchange.core.domain.EventKind.ACK_NEW,
                    com.openexchange.core.domain.CoreRejectReason.NONE, 0L, 0L, 0L, 15L, 19L);
            org.junit.Assert.fail("the 10-argument OrderEvent was published");
        } catch (final UnsupportedOperationException expected) {
            // refused
        }
        try {
            p.onOrderAck(1L, 2L, 3L, 11L, 12L, 1, com.openexchange.core.domain.OrderStatus.NEW, false, 0, 15L, 20L, 21L);
            org.junit.Assert.fail("the 12-argument OrderAck was published");
        } catch (final UnsupportedOperationException expected) {
            // refused
        }

        // the ring record (what 115 copies, and what the image carries): encoded over a dirty slot
        final com.openexchange.core.application.engine.order.OrderEventRing ring =
                new com.openexchange.core.application.engine.order.OrderEventRing(1);
        final UnsafeBuffer dirty = new UnsafeBuffer(new byte[com.openexchange.core.application.engine.order.OrderEventRing.RECORD_BYTES]);
        dirty.setMemory(0, dirty.capacity(), (byte) 0xFF);
        ring.restoreRecord(1L, dirty, 0);
        ring.append(2L, 6L, o, com.openexchange.core.domain.EventKind.ACK_NEW, com.openexchange.core.domain.CoreRejectReason.NONE,
                13L, 3L, 9L, 15L, 19L, 255, 1);
        final UnsafeBuffer rec = new UnsafeBuffer(new byte[com.openexchange.core.application.engine.order.OrderEventRing.RECORD_BYTES]);
        ring.copyRecord(2L, rec, 0);
        final var re = new com.openexchange.core.infrastructure.generated.OrderEventDecoder().wrap(rec, 0, 192,
                MessageHeaderDecoder.SCHEMA_VERSION);
        assertEquals("ring liquidity raw", 1, re.liquidityRaw());
        assertEquals("ring cumQuoteQty", 39L, re.cumQuoteQty());
        assertEquals("ring replaceClientOrderIdHigh", 40L, re.replaceClientOrderIdHigh());
        assertEquals("ring replaceClientOrderIdLow", 41L, re.replaceClientOrderIdLow());
        assertEquals(2L, re.eventSeq());

        // 106 OrderSnapshotBatch: root correlationId and entry cumQuoteQty
        fillScratch(p);
        p.onOrderSnapshotBatch(77L, new com.openexchange.core.domain.CoreOrderView[] {o}, 1);
        f = egress.last();
        assertEquals(8, headerOf(f).blockLength());
        final var sb = new com.openexchange.core.infrastructure.generated.OrderSnapshotBatchDecoder().wrapAndApplyHeader(f, 0, headerOf(f));
        assertEquals("OrderSnapshotBatch.correlationId", 77L, sb.correlationId());
        final var entries = sb.orders();
        assertEquals(168, com.openexchange.core.infrastructure.generated.OrderSnapshotBatchDecoder.OrdersDecoder.sbeBlockLength());
        assertEquals(1, entries.count());
        entries.next();
        assertEquals("OrderSnapshotBatch entry cumQuoteQty", 39L, entries.cumQuoteQty());
        assertEquals(11L, entries.orderId());
    }

    /** The AmendOrder frame the frame helpers write carries the v11 fields explicitly: 0/0 keeps the clientOrderId. */
    @Test
    public void theFrameHelpersAmendOrderCarriesTheV11Fields() {
        final byte[] frame = new com.openexchange.core.feedharness.CoreFrames().amend(1L, 2L, 3L, 4L, 5L, 6L, 7L);
        final UnsafeBuffer f = new UnsafeBuffer(frame);
        assertEquals(72, headerOf(f).blockLength());
        final var a = new com.openexchange.core.infrastructure.generated.AmendOrderDecoder().wrapAndApplyHeader(f, 0, headerOf(f));
        assertEquals(0L, a.newClientOrderIdHigh());
        assertEquals(0L, a.newClientOrderIdLow());
        assertEquals(7L, a.newQuantity());
    }

    private static final class OrderEventDecoderView {
        private final com.openexchange.core.infrastructure.generated.OrderEventDecoder d;

        OrderEventDecoderView(final UnsafeBuffer f) {
            d = new com.openexchange.core.infrastructure.generated.OrderEventDecoder().wrapAndApplyHeader(f, 0, headerOf(f));
        }

        int meReason() {
            return d.meReason();
        }
    }

    /**
     * 4.4 row 70 as served by (contract 7.1 rows 2 and 2b; the form of this test pinned "decoded, neither
     * compared nor recorded" and said turns the other-nonce resend into a re-genesis REJECT): genesisId is recorded at
     * ADOPT as sent, carried by section 8 layout v2, and any later config with another nonce is REJECTED INVALID.
     */
    @Test
    public void coreConfigGenesisIdIsRecordedAndComparedFromS7() {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[2048]);
        final MessageHeaderEncoder he = new MessageHeaderEncoder();
        final MessageHeaderDecoder hd = new MessageHeaderDecoder();
        final int len = coreConfig(b, he, 0x1234_5678_9ABCL);
        final var cd = new com.openexchange.core.infrastructure.generated.CoreConfigDecoder().wrapAndApplyHeader(b, 0, hd);
        assertEquals("round trip", 0x1234_5678_9ABCL, cd.genesisId());

        final CoreEngine engine = new CoreEngine();
        final com.openexchange.core.determinism.RecordingCoreSink sink = new com.openexchange.core.determinism.RecordingCoreSink();
        engine.setEventSink(sink);
        engine.setConfigFailFast(() -> { throw new AssertionError("the compiled tables must pass the cross-check"); });
        final CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine, new SettlementProjector(engine));
        demuxer.dispatchTrusted(b, 0, len, 1_000L);
        assertEquals(1, engine.coreConfig().adoptedCount());
        assertEquals("recorded as sent", 0x1234_5678_9ABCL, engine.coreConfig().recorded().genesisId);
        final org.agrona.ExpandableArrayBuffer img = new org.agrona.ExpandableArrayBuffer();
        final int imgLen = com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec.serialize(engine, img);

        // the same config under another nonce is a re-genesis attempt: REJECTED INVALID (row 2b), nothing recorded
        demuxer.dispatchTrusted(b, 0, coreConfig(b, he, 42L), 1_000L);
        assertEquals(0, engine.coreConfig().duplicateCount());
        assertEquals(1, engine.coreConfig().rejectCount());
        assertEquals(0, demuxer.decodeRejectCount());
        final var ack = (com.openexchange.core.determinism.CoreEngineEvent.AdminAck) sink.events().get(sink.events().size() - 1);
        assertEquals(com.openexchange.core.domain.AdminResult.REJECTED, ack.result());
        assertEquals(com.openexchange.core.domain.CoreRejectReason.INVALID.code(), ack.reason());
        assertEquals(0x1234_5678_9ABCL, engine.coreConfig().recorded().genesisId);
        final org.agrona.ExpandableArrayBuffer img2 = new org.agrona.ExpandableArrayBuffer();
        final int imgLen2 = com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec.serialize(engine, img2);
        final byte[] a = new byte[imgLen];
        final byte[] c = new byte[imgLen2];
        img.getBytes(0, a);
        img2.getBytes(0, c);
        org.junit.Assert.assertArrayEquals("the refused re-genesis leaves no trace in the image", a, c);
    }

    /** The compiled market and asset tables as a behaviour-1 CoreConfig (what the cross-check accepts). */
    private static int coreConfig(final UnsafeBuffer b, final MessageHeaderEncoder he, final long genesisId) {
        final var e = new com.openexchange.core.infrastructure.generated.CoreConfigEncoder().wrapAndApplyHeader(b, 0, he)
                .correlationId(1).configVersion(1).behaviorVersion(1).genesisId(genesisId).maxWireVersion(com.openexchange.core.infrastructure.generated.MessageHeaderEncoder.SCHEMA_VERSION);
        final var m = e.marketsCount(com.openexchange.core.domain.Market.ALL.length);
        for (final com.openexchange.core.domain.Market d : com.openexchange.core.domain.Market.ALL) {
            m.next().marketId(d.marketId()).symbol(d.symbol()).baseAssetId(d.baseAsset().id()).quoteAssetId(d.quoteAsset().id())
                    .tickSize(1).minPrice(1).maxPrice(Long.MAX_VALUE / 4).lotSize(1);
        }
        final var a = e.assetsCount(Asset.values().length);
        for (final Asset d : Asset.values()) {
            a.next().assetId(d.id()).code(d.name()).scale((short) 8);
        }
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    private static void assertChannel(CapturingEgress egress, int expected, String what) {
        assertEquals(what + " must be filed under channel " + expected,
                Integer.valueOf(expected), egress.channels.get(egress.channels.size() - 1));
    }

    private static void assertRouting(CapturingEgress egress, CoreEventPublisher.Routing expected,
                                      String what) {
        assertEquals(what + " must be routed " + expected,
                expected, egress.routings.get(egress.routings.size() - 1));
    }
}
