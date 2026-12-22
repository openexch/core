// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

/**
 * Read-only view of one core order as the outbound port needs it. The application-layer record
 * implements it; the publisher encodes from it. Values are raw 8dp fixed-point longs and wire codes.
 */
public interface CoreOrderView {
    long orderId();
    long userId();
    int marketId();
    int statusCode();
    int sideCode();
    int orderTypeCode();
    int timeInForceCode();
    long price();
    long stopPrice();
    long quantity();
    long filledQty();
    long remainingQty();
    long meOrderId();
    int holdAssetId();
    long holdAmount();
    long clientOrderIdHigh();
    long clientOrderIdLow();
    long createdAtUs();
    long updatedAtUs();
    /**
     * Money schema 11: the sum over this order's fills of price x filled quantity, each term
     * {@code FixedPoint.multiply(price, fillQty)} truncated to 10^-8 as the ledger computes it, which is the quote the ledger
     * moved for this order: a trade past the remaining quantity is refused before settlement. {@link Long#MAX_VALUE} once
     * saturated (an OrderFault CUM_QUOTE_OVERFLOW said so): unknown from then on.
     */
    long cumQuoteQty();
    /**
     * Money schema 11: the clientOrderId on the other side of a replace that names a new one, 0/0 when none. While the
     * replace window is open (and on the terminal event of an order that dies inside it) it is the id the order would
     * take; on the REPLACED event that resolves it, the id the order had before; on the REPLACED event that aborts it,
     * the id that was refused. 0/0 on every other event.
     */
    long replaceClientOrderIdHigh();
    long replaceClientOrderIdLow();

    // ---- (OrderSnapshotBatch fields) ----
    long budget();
    long displayQty();
    long hiddenQty();
    long expiresAtUs();
    long trailingArmPrice();
    /** The order's attempt counter (slice/leg sequence on the wire). */
    int sliceSeq();
}
