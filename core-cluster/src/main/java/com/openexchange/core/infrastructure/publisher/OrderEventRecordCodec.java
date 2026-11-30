// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.publisher;

import com.openexchange.core.domain.CoreOrderView;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.OrderJournalSink;
import com.openexchange.core.infrastructure.generated.Liquidity;
import com.openexchange.core.infrastructure.generated.OrderEventEncoder;

/**
 * The one place that writes the body of a wire OrderEvent. The live broadcast and the replay ring both encode through
 * it, so a replayed record is the broadcast record byte for byte by construction. The encoder must already be wrapped
 * where the body goes.
 *
 * <p>Every field is written on every call, the v11 fields included: the callers reuse scratch buffers, so a field
 * left out would carry the previous event's bytes. {@code liquidity} is the engine's (TAKER or MAKER on a FILL with a
 * trade, NONE on every other event), {@code cumQuoteQty} and {@code replaceClientOrderId} are the order's
 * ({@link CoreOrderView#cumQuoteQty}, {@link CoreOrderView#replaceClientOrderIdHigh}).</p>
 */
public final class OrderEventRecordCodec {

    /** Bytes of one OrderEvent body. Every byte is a field: there is no padding to leave stale. */
    public static final int RECORD_BYTES = OrderEventEncoder.BLOCK_LENGTH;

    private OrderEventRecordCodec() {
    }

    public static void encode(final OrderEventEncoder e, final long eventSeq, final long logPosition, final CoreOrderView o,
                              final EventKind kind, final CoreRejectReason reason, final long lastPrice, final long lastQty,
                              final long tradeId, final long holdRemaining, final long updatedAtMs, final int meReason,
                              final int liquidity) {
        e.eventSeq(eventSeq).logPosition(logPosition).orderId(o.orderId()).userId(o.userId()).marketId(o.marketId())
                .eventKind(com.openexchange.core.infrastructure.generated.EventKind.get((short) kind.code()))
                .status(com.openexchange.core.infrastructure.generated.OrderStatus.get((short) o.statusCode()))
                .reason(com.openexchange.core.infrastructure.generated.CoreRejectReason.get((short) reason.code()))
                .side(com.openexchange.core.infrastructure.generated.Side.get((short) o.sideCode()))
                .orderType(com.openexchange.core.infrastructure.generated.OrderType.get((short) o.orderTypeCode()))
                .timeInForce(com.openexchange.core.infrastructure.generated.TimeInForce.get((short) o.timeInForceCode()))
                .price(o.price()).stopPrice(o.stopPrice()).quantity(o.quantity()).filledQty(o.filledQty())
                .remainingQty(o.remainingQty()).lastPrice(lastPrice).lastQty(lastQty).tradeId(tradeId)
                .meOrderId(o.meOrderId()).holdAssetId(o.holdAssetId()).holdAmount(o.holdAmount()).holdRemaining(holdRemaining)
                .clientOrderIdHigh(o.clientOrderIdHigh()).clientOrderIdLow(o.clientOrderIdLow())
                .createdAtMs(o.createdAtMs()).updatedAtMs(updatedAtMs)
                .meReason((short) meReason) // the engine's code on engine-caused events, else 255
                .liquidity(liquidityOf(liquidity))
                .cumQuoteQty(o.cumQuoteQty())
                .replaceClientOrderIdHigh(o.replaceClientOrderIdHigh())
                .replaceClientOrderIdLow(o.replaceClientOrderIdLow());
    }

    /** The wire value of an {@code OrderJournalSink} liquidity code; anything else is a programming error. */
    static Liquidity liquidityOf(final int code) {
        switch (code) {
            case OrderJournalSink.LIQUIDITY_NONE: return Liquidity.NONE;
            case OrderJournalSink.LIQUIDITY_TAKER: return Liquidity.TAKER;
            case OrderJournalSink.LIQUIDITY_MAKER: return Liquidity.MAKER;
            default: throw new IllegalArgumentException("liquidity code " + code);
        }
    }
}
