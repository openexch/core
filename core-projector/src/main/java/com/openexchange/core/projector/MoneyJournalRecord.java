// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import java.util.List;
import java.util.Objects;

/**
 * A decoded, Postgres-ready money-journal record: the {@code money_journal} header row plus the
 * exploded {@code money_journal_leg} balance-after facts. Built by pure factories (no Aeron), so
 * the header mapping and the settle four-leg explosion are unit-testable without a driver.
 *
 * Nullable columns are boxed. A movement stamps only the columns its type carries; the rest stay
 * null (opening has no clusterTimeUs; settle has no single user/asset/amount, only per-leg totals).
 * {@code logPosition} (journal version 2) is on every record: the core log position of the entry that produced it.
 * {@code requestIdHigh}/{@code requestIdLow} are on a deposit and a withdrawal only: the requestId of the command that
 * applied it, as the journal carries it (0/0 for a command that carried none); null on an opening and a settle.
 *
 * Value equality over every projected field, legs included: a record decoded from the journal equals the record
 * rebuilt from its stored rows ({@link #stored}) exactly when the stored rows are what the journal says.
 *
 * Leg explosion:
 *  - opening/deposit/withdraw -> ONE leg with a real assetId and a null assetRole.
 *  - settle                   -> FOUR legs, each with a null assetId and a set assetRole
 *    (0=BASE, 1=QUOTE); the base/quote assetIds are not on the settle record (it carries marketId
 *    only), so asset resolution is a downstream join on money_journal.market_id.
 */
public final class MoneyJournalRecord {

    /** movement_type values == journal message templateId. */
    public static final short TYPE_OPENING = 1;
    public static final short TYPE_DEPOSIT = 2;
    public static final short TYPE_WITHDRAW = 3;
    public static final short TYPE_SETTLE = 4;
    /** A market the running core added: moves no money and has no leg. */
    public static final short TYPE_MARKET_ADDED = 5;

    /** asset_role values for settle legs (resolved to a real asset via market_id downstream). */
    public static final short ROLE_BASE = 0;
    public static final short ROLE_QUOTE = 1;

    /**
     * One exploded balance-after fact. {@code assetId} is non-null for deposit/withdraw/opening and
     * null for settle legs (which set {@code assetRole} instead). {@code delta} is the signed
     * movement where known (deposit +amount, withdraw -amount) and null where it cannot be derived
     * from the record alone (opening epoch; settle, whose per-leg prior balance is unknown and whose
     * moved amount can be less than price*quantity on a faulted leg).
     */
    public record Leg(short legNo, long userId, Integer assetId, Short assetRole,
                      long balanceAfter, Long delta) {
    }

    private final long journalSeq;
    private final long logPosition;
    private final short movementType;
    private final Long clusterTimeUs;
    private final Long userId;
    private final Integer assetId;
    private final Long amount;
    private final Long balanceAfter;
    private final Long tradeId;
    private final Integer marketId;
    private final Long price;
    private final Long quantity;
    private final Long buyerUserId;
    private final Long sellerUserId;
    private final Boolean takerIsBuy;
    private final Long requestIdHigh;
    private final Long requestIdLow;
    private final Integer baseAssetId;
    private final Integer quoteAssetId;
    private final Integer assetCount;
    private final List<Leg> legs;

    private MoneyJournalRecord(final long journalSeq, final long logPosition, final short movementType,
                              final Long clusterTimeUs,
                              final Long userId, final Integer assetId, final Long amount,
                              final Long balanceAfter, final Long tradeId, final Integer marketId,
                              final Long price, final Long quantity, final Long buyerUserId,
                              final Long sellerUserId, final Boolean takerIsBuy, final Long requestIdHigh,
                              final Long requestIdLow, final Integer baseAssetId, final Integer quoteAssetId,
                              final Integer assetCount, final List<Leg> legs) {
        this.journalSeq = journalSeq;
        this.logPosition = logPosition;
        this.movementType = movementType;
        this.clusterTimeUs = clusterTimeUs;
        this.userId = userId;
        this.assetId = assetId;
        this.amount = amount;
        this.balanceAfter = balanceAfter;
        this.tradeId = tradeId;
        this.marketId = marketId;
        this.price = price;
        this.quantity = quantity;
        this.buyerUserId = buyerUserId;
        this.sellerUserId = sellerUserId;
        this.takerIsBuy = takerIsBuy;
        this.requestIdHigh = requestIdHigh;
        this.requestIdLow = requestIdLow;
        this.baseAssetId = baseAssetId;
        this.quoteAssetId = quoteAssetId;
        this.assetCount = assetCount;
        this.legs = legs;
    }

    /** Opening-balance epoch row: amount = the (available + locked) total at journaling engage. */
    public static MoneyJournalRecord opening(final long journalSeq, final long userId,
                                             final int assetId, final long amount, final long logPosition) {
        final Leg leg = new Leg((short) 0, userId, assetId, null, amount, null);
        return new MoneyJournalRecord(journalSeq, logPosition, TYPE_OPENING, null, userId, assetId, amount, amount,
                null, null, null, null, null, null, null, null, null, null, null, null, List.of(leg));
    }

    public static MoneyJournalRecord deposit(final long journalSeq, final long userId, final int assetId,
                                             final long amount, final long balanceAfter,
                                             final long clusterTimeUs, final long logPosition,
                                             final long requestIdHigh, final long requestIdLow) {
        final Leg leg = new Leg((short) 0, userId, assetId, null, balanceAfter, amount);
        return new MoneyJournalRecord(journalSeq, logPosition, TYPE_DEPOSIT, clusterTimeUs, userId, assetId, amount,
                balanceAfter, null, null, null, null, null, null, null, requestIdHigh, requestIdLow, null, null, null,
                List.of(leg));
    }

    public static MoneyJournalRecord withdraw(final long journalSeq, final long userId, final int assetId,
                                              final long amount, final long balanceAfter,
                                              final long clusterTimeUs, final long logPosition,
                                              final long requestIdHigh, final long requestIdLow) {
        final Leg leg = new Leg((short) 0, userId, assetId, null, balanceAfter, -amount);
        return new MoneyJournalRecord(journalSeq, logPosition, TYPE_WITHDRAW, clusterTimeUs, userId, assetId, amount,
                balanceAfter, null, null, null, null, null, null, null, requestIdHigh, requestIdLow, null, null, null,
                List.of(leg));
    }

    /**
     * Settle: one header row (marketId, price, quantity, both users, taker side) exploded into four
     * balance-after legs. The *After totals are authoritative (they reflect what actually moved).
     */
    public static MoneyJournalRecord settle(final long journalSeq, final long tradeId, final int marketId,
                                            final long price, final long quantity, final long buyerUserId,
                                            final long sellerUserId, final boolean takerIsBuy,
                                            final long buyerBaseAfter, final long buyerQuoteAfter,
                                            final long sellerBaseAfter, final long sellerQuoteAfter,
                                            final long clusterTimeUs, final long logPosition) {
        final List<Leg> legs = List.of(
                new Leg((short) 0, buyerUserId, null, ROLE_BASE, buyerBaseAfter, null),
                new Leg((short) 1, buyerUserId, null, ROLE_QUOTE, buyerQuoteAfter, null),
                new Leg((short) 2, sellerUserId, null, ROLE_BASE, sellerBaseAfter, null),
                new Leg((short) 3, sellerUserId, null, ROLE_QUOTE, sellerQuoteAfter, null));
        return new MoneyJournalRecord(journalSeq, logPosition, TYPE_SETTLE, clusterTimeUs, null, null, null, null,
                tradeId, marketId, price, quantity, buyerUserId, sellerUserId, takerIsBuy, null, null, null, null, null,
                legs);
    }

    /** A market added to the running core: {@code assetCount} is the number of assets after it. */
    public static MoneyJournalRecord marketAdded(final long journalSeq, final int marketId, final int baseAssetId,
                                                 final int quoteAssetId, final int assetCount,
                                                 final long clusterTimeUs, final long logPosition) {
        return new MoneyJournalRecord(journalSeq, logPosition, TYPE_MARKET_ADDED, clusterTimeUs, null, null, null, null,
                null, marketId, null, null, null, null, null, null, null, baseAssetId, quoteAssetId, assetCount,
                List.of());
    }

    /**
     * A record rebuilt from its stored {@code money_journal} row and {@code money_journal_leg} rows (legs in leg_no
     * order), for the comparison of a duplicate with what was stored.
     */
    static MoneyJournalRecord stored(final long journalSeq, final long logPosition, final short movementType,
                                     final Long clusterTimeUs, final Long userId, final Integer assetId,
                                     final Long amount, final Long balanceAfter, final Long tradeId,
                                     final Integer marketId, final Long price, final Long quantity,
                                     final Long buyerUserId, final Long sellerUserId, final Boolean takerIsBuy,
                                     final Long requestIdHigh, final Long requestIdLow, final Integer baseAssetId,
                                     final Integer quoteAssetId, final Integer assetCount, final List<Leg> legs) {
        return new MoneyJournalRecord(journalSeq, logPosition, movementType, clusterTimeUs, userId, assetId, amount,
                balanceAfter, tradeId, marketId, price, quantity, buyerUserId, sellerUserId, takerIsBuy,
                requestIdHigh, requestIdLow, baseAssetId, quoteAssetId, assetCount, List.copyOf(legs));
    }

    public long journalSeq() {
        return journalSeq;
    }

    public long logPosition() {
        return logPosition;
    }

    public short movementType() {
        return movementType;
    }

    public Long clusterTimeUs() {
        return clusterTimeUs;
    }

    public Long userId() {
        return userId;
    }

    public Integer assetId() {
        return assetId;
    }

    public Long amount() {
        return amount;
    }

    public Long balanceAfter() {
        return balanceAfter;
    }

    public Long tradeId() {
        return tradeId;
    }

    public Integer marketId() {
        return marketId;
    }

    public Long price() {
        return price;
    }

    public Long quantity() {
        return quantity;
    }

    public Long buyerUserId() {
        return buyerUserId;
    }

    public Long sellerUserId() {
        return sellerUserId;
    }

    public Boolean takerIsBuy() {
        return takerIsBuy;
    }

    public Long requestIdHigh() {
        return requestIdHigh;
    }

    public Long requestIdLow() {
        return requestIdLow;
    }

    public Integer baseAssetId() {
        return baseAssetId;
    }

    public Integer quoteAssetId() {
        return quoteAssetId;
    }

    public Integer assetCount() {
        return assetCount;
    }

    public List<Leg> legs() {
        return legs;
    }

    @Override
    public boolean equals(final Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof MoneyJournalRecord r)) {
            return false;
        }
        return journalSeq == r.journalSeq && logPosition == r.logPosition && movementType == r.movementType
                && Objects.equals(clusterTimeUs, r.clusterTimeUs) && Objects.equals(userId, r.userId)
                && Objects.equals(assetId, r.assetId) && Objects.equals(amount, r.amount)
                && Objects.equals(balanceAfter, r.balanceAfter) && Objects.equals(tradeId, r.tradeId)
                && Objects.equals(marketId, r.marketId) && Objects.equals(price, r.price)
                && Objects.equals(quantity, r.quantity) && Objects.equals(buyerUserId, r.buyerUserId)
                && Objects.equals(sellerUserId, r.sellerUserId) && Objects.equals(takerIsBuy, r.takerIsBuy)
                && Objects.equals(requestIdHigh, r.requestIdHigh) && Objects.equals(requestIdLow, r.requestIdLow)
                && Objects.equals(baseAssetId, r.baseAssetId) && Objects.equals(quoteAssetId, r.quoteAssetId)
                && Objects.equals(assetCount, r.assetCount) && legs.equals(r.legs);
    }

    @Override
    public int hashCode() {
        return Objects.hash(journalSeq, logPosition, movementType, tradeId, userId, amount);
    }

    @Override
    public String toString() {
        return "{journalSeq=" + journalSeq + " logPosition=" + logPosition + " type=" + movementType
                + " clusterTimeUs=" + clusterTimeUs + " userId=" + userId + " assetId=" + assetId
                + " amount=" + amount + " balanceAfter=" + balanceAfter + " tradeId=" + tradeId
                + " marketId=" + marketId + " price=" + price + " quantity=" + quantity
                + " buyer=" + buyerUserId + " seller=" + sellerUserId + " takerIsBuy=" + takerIsBuy
                + " requestIdHigh=" + requestIdHigh + " requestIdLow=" + requestIdLow
                + " baseAssetId=" + baseAssetId + " quoteAssetId=" + quoteAssetId + " assetCount=" + assetCount
                + " legs=" + legs + "}";
    }
}
