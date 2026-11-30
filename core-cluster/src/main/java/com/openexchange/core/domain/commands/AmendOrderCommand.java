// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain.commands;

/** AmendOrder (52): cancel/replace with a new leg; newPrice 0 keeps the price, newQuantity 0 keeps the TOTAL quantity. */
public final class AmendOrderCommand {
    public long correlationId;
    public long userId;
    public long orderId;
    public long requestIdHigh;
    public long requestIdLow;
    public long newPrice;
    public long newQuantity;
    /**
     * The SBE int64 null value of either half of {@code newClientOrderId}: never an id. An amend carrying it in either half
     * is refused INVALID ({@code MoneySchemaV11ValuesTest} pins it to the generated decoder's null value).
     */
    public static final long CLIENT_ORDER_ID_NULL = Long.MIN_VALUE;

    /** v11: the clientOrderId the order takes when the replace succeeds; 0/0 keeps it (a frame below v11 reads 0/0). */
    public long newClientOrderIdHigh;
    public long newClientOrderIdLow;

    public void reset() {
        correlationId = 0; userId = 0; orderId = 0; requestIdHigh = 0; requestIdLow = 0; newPrice = 0; newQuantity = 0;
        newClientOrderIdHigh = 0; newClientOrderIdLow = 0;
    }

    public boolean hasRequestId() {
        return requestIdHigh != 0 || requestIdLow != 0;
    }

    /**
     * Payload fingerprint for requestId replay detection (userId, orderId, newPrice, newQuantity, then the v11
     * newClientOrderId when it is not 0/0, so an amend that keeps the id fingerprints as before v11).
     */
    public long fingerprint() {
        long h = 0x416d656e64L;
        h = CreateOrderCommand.mix(h, userId);
        h = CreateOrderCommand.mix(h, orderId);
        h = CreateOrderCommand.mix(h, newPrice);
        h = CreateOrderCommand.mix(h, newQuantity);
        if (newClientOrderIdHigh != 0 || newClientOrderIdLow != 0) {
            h = CreateOrderCommand.mix(h, newClientOrderIdHigh);
            h = CreateOrderCommand.mix(h, newClientOrderIdLow);
        }
        return h;
    }
}
