// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.domain.CoreOrderView;

/**
 * One order as the core keeps it (lifecycle spec B3; layout page section 2). Plain fields, pooled, slab
 * indexed by the dense {@code orderId}. Every field is replicated state except nothing: diagnostics live on
 * the engine. Codes are wire codes (money-schema v6 enums) so the record serializes without a mapping table.
 *
 * <p>Serialized size is fixed at {@link #SNAPSHOT_BYTES}: 38 longs, 5 ints, 1 short, 6 bytes (added
 * {@code pendingDispatchSeq} and {@code replaceDeadlineUs}; added {@code pendingLegQty} and
 * {@code pendingExpectedOldRemaining}, 288 -> 304 B; snapshot layout v8 added {@code pendingClientOrderIdHigh} and
 * {@code pendingClientOrderIdLow}, 304 -> 320 B, every behaviour; added {@code protectionPrice}, 320 -> 328 B; layout v12 added
 * {@code mintBehaviour}, 328 -> 332 B, and {@code lastKind}, 332 -> 333 B).</p>
 */
public final class CoreOrder implements CoreOrderView {

    public static final int SNAPSHOT_BYTES = 38 * 8 + 5 * 4 + 2 + 7;

    // state flags (u16)
    public static final int F_CANCEL_PENDING = 1;
    public static final int F_REPLACE_PENDING = 1 << 1;
    public static final int F_DISPATCH_PENDING = 1 << 2;
    public static final int F_EXPIRY_REQUESTED = 1 << 3;
    public static final int F_IOC = 1 << 4;
    public static final int F_FOK = 1 << 5;
    public static final int F_QUARANTINED = 1 << 6;
    /** The pending command got CAPACITY and was not resolved since; decides nothing, feeds a metric. */
    public static final int F_ME_CAPACITY_WAIT = 1 << 7;
    /**
     * A pending command of this order came back RELEASED 7, so the ME floor or tombstone of the order is unknown
     * to the core: its backlog entry was abandoned and no release is minted for it while set (3.1 rule 2).
     */
    public static final int F_ME_RELEASED = 1 << 8;
    /**
     * A quarantine exit was accepted while a CREATE or AMEND was in flight: its cancel goes out when that command is
     * answered. Or it was accepted for an order with nothing at the match engine during a start check, and the order ends
     * after the opening. Only on a quarantined order with F_CANCEL_PENDING; cleared when the cancel is sent, when the order is
     * quarantined again by a CONFLICT, and by the end of the order.
     */
    public static final int F_EXIT_WAITING = 1 << 9;
    /**
     * The cancel this order waits for came from an ADMIN (AdminCancelOrder), not from its owner: its CANCELLED event says
     * so. Only with F_CANCEL_PENDING; it decides nothing else.
     */
    public static final int F_ADMIN_CANCEL = 1 << 10;
    /**
     * An operator's quarantine exit asked for the cancel this order waits for. When the match engine answers that cancel with
     * UNKNOWN_LEG, the order may end although its leg's own end was never read; without this flag it may not. Set by an
     * accepted exit that did not end the order. Cleared by every refusal of that cancel, by a CONFLICT and by the end of the
     * order, so one exit is good for one answer. Only on a quarantined order with F_CANCEL_PENDING.
     */
    public static final int F_EXIT_ASKED = 1 << 11;
    /** Every state flag this build defines (a restored record carries no other bit). */
    public static final int KNOWN_STATE_FLAGS = (1 << 12) - 1;

    // pending command kinds (byte)
    public static final int PK_NONE = 0;
    public static final int PK_CREATE = 1;
    public static final int PK_CANCEL = 2;
    public static final int PK_AMEND = 3;

    public long orderId;
    public long userId;
    public long clientOrderIdHigh;
    public long clientOrderIdLow;
    public long requestIdHigh;
    public long requestIdLow;
    public long price;
    public long quantity;
    public long budget;
    public long stopPrice;
    public long trailingDelta;
    public long trailingArmPrice;
    public long displayQty;
    public long hiddenQty;
    public long sliceRemainingQty;
    public long expiresAtUs;
    public long filledQty;
    public long remainingQty;
    public long cumQuoteQty;
    public long lastPrice;
    public long lastQty;
    public long holdAmount;
    public long createdAtUs;
    public long updatedAtUs;
    public long eventSeq;
    public long currentLegId;
    public long pendingPrice;
    public long pendingQuantity;
    public long pendingHoldDelta;
    public long pendingHoldTarget;
    public long oldLegId;
    /** dispatchSeq of the ME command in flight (0 = none); orders the RequestPendingDispatch replay. */
    public long pendingDispatchSeq;
    /** Log-time deadline of the open replace window (0 = none); its deadline-index entry is derived from it. */
    public long replaceDeadlineUs;
    /** The AMEND quantity minted ({@code newQty - filledQty} at mint); 0 outside a replace window. */
    public long pendingLegQty;
    /** {@code remainingQty} at the amend mint; 0 outside a replace window. */
    public long pendingExpectedOldRemaining;
    /**
     * The clientOrderId on the other side of a replace that names a new one (AmendOrder v11 newClientOrderId), 0/0
     * when none. Set at the amend's acceptance to the id the order would take, and reserved for this order in the
     * active clientOrderId index for the whole window. When the window resolves, the order takes it and this field
     * holds the id the order had, for the REPLACED event only; when the window aborts it keeps the refused id for the
     * REPLACED event only; either way it is 0/0 again right after that event. Replicated and snapshotted.
     */
    public long pendingClientOrderIdHigh;
    public long pendingClientOrderIdLow;
    /**
     * The worst price of the MARKET create this order sent: a buy trades at most at it, a sell at least. Set once, when
     * that create is minted, from the market's quote; the replay of the create carries it again. 0 while no MARKET create
     * was minted (a limit order, an armed stop). {@code price} stays 0 for clients.
     */
    public long protectionPrice;
    public int marketId;
    public int flags;
    public int holdAssetId;
    public int attempt;
    /** The core behaviour the command in flight was minted under; 0 while none is. Its repeat is built by that rule. */
    public int mintBehaviour;
    public int stateFlags;
    public byte side;
    public byte orderType;
    public byte timeInForce;
    public byte status;
    public byte rejectReason;
    public byte pendingKind;
    /**
     * The kind of the last command sent, the one of {@link #attempt}; it stays when the match engine answered. PK_NONE while
     * nothing was sent (an armed order). An outcome of the same attempt and another kind answers a command this core lost.
     */
    public byte lastKind;

    public void clear() {
        orderId = 0; userId = 0; clientOrderIdHigh = 0; clientOrderIdLow = 0; requestIdHigh = 0; requestIdLow = 0;
        price = 0; quantity = 0; budget = 0; stopPrice = 0; trailingDelta = 0; trailingArmPrice = 0; displayQty = 0;
        hiddenQty = 0; sliceRemainingQty = 0; expiresAtUs = 0; filledQty = 0; remainingQty = 0; cumQuoteQty = 0;
        lastPrice = 0; lastQty = 0; holdAmount = 0; createdAtUs = 0; updatedAtUs = 0; eventSeq = 0; currentLegId = 0;
        pendingPrice = 0; pendingQuantity = 0; pendingHoldDelta = 0; pendingHoldTarget = 0; oldLegId = 0; pendingDispatchSeq = 0; replaceDeadlineUs = 0;
        pendingLegQty = 0; pendingExpectedOldRemaining = 0; pendingClientOrderIdHigh = 0; pendingClientOrderIdLow = 0;
        protectionPrice = 0;
        marketId = 0; flags = 0; holdAssetId = 0; attempt = 0; mintBehaviour = 0; stateFlags = 0;
        side = 0; orderType = 0; timeInForce = 0; status = 0; rejectReason = 0; pendingKind = 0; lastKind = 0;
    }

    public boolean has(final int flag) {
        return (stateFlags & flag) != 0;
    }

    public void set(final int flag) {
        stateFlags |= flag;
    }

    public void unset(final int flag) {
        stateFlags &= ~flag;
    }

    /**
     * The matching engine can replace only at the expected old remainder. Either leg may
     * win until resolution. Old-leg fills consume the reservation even while amending.
     */
    long fillableQuantity() {
        return has(F_REPLACE_PENDING) ? Math.max(remainingQty, pendingQuantity - filledQty) : remainingQty;
    }

    /** FILLED, CANCELLED, REJECTED or EXPIRED. */
    public boolean isTerminal() {
        return status == 2 || status == 3 || status == 4 || status == 5;
    }

    public boolean hasClientOrderId() {
        return clientOrderIdHigh != 0 || clientOrderIdLow != 0;
    }

    /** A replace names a new clientOrderId: {@link #pendingClientOrderIdHigh}/{@code Low} is not 0/0. */
    public boolean hasPendingClientOrderId() {
        return pendingClientOrderIdHigh != 0 || pendingClientOrderIdLow != 0;
    }

    // ---- CoreOrderView ----
    public long orderId() { return orderId; }
    public long userId() { return userId; }
    public int marketId() { return marketId; }
    public int statusCode() { return status; }
    public int sideCode() { return side; }
    public int orderTypeCode() { return orderType; }
    public int timeInForceCode() { return timeInForce; }
    public long price() { return price; }
    public long stopPrice() { return stopPrice; }
    public long quantity() { return quantity; }
    public long filledQty() { return filledQty; }
    public long remainingQty() { return remainingQty; }
    public long meOrderId() { return currentLegId; }
    public int holdAssetId() { return holdAssetId; }
    public long holdAmount() { return holdAmount; }
    public long clientOrderIdHigh() { return clientOrderIdHigh; }
    public long clientOrderIdLow() { return clientOrderIdLow; }
    public long createdAtUs() { return createdAtUs; }
    public long updatedAtUs() { return updatedAtUs; }
    public long cumQuoteQty() { return cumQuoteQty; }
    public long replaceClientOrderIdHigh() { return pendingClientOrderIdHigh; }
    public long replaceClientOrderIdLow() { return pendingClientOrderIdLow; }
    public long budget() { return budget; }
    public long displayQty() { return displayQty; }
    public long hiddenQty() { return hiddenQty; }
    public long expiresAtUs() { return expiresAtUs; }
    public long trailingArmPrice() { return trailingArmPrice; }
    public int sliceSeq() { return attempt; }

    /** A live ME leg is known for this order (learned from the create outcome or an implicit-ack trade). */
    public boolean hasLeg() {
        return currentLegId != 0;
    }
}
