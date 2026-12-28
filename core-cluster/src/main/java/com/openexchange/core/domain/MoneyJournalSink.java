// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

/**
 * Outbound port for the money journal: every APPLIED money movement (deposit, withdrawal, settle)
 * plus the opening-balance epoch and every market added to the catalog, in money terms (primitives only, zero allocation). The production
 * adapter ({@code MoneyJournal}) encodes these to SBE and hands them to the journal writer; tests
 * capture them directly. Invoked synchronously on the single deterministic engine thread, so the
 * journal stream is totally ordered and identical on every replica.
 *
 * <p>{@code journalSeq} is assigned by the engine: dense, starts at 1, one per emitted record (epoch
 * rows and added markets included). {@code balanceAfter} values are the post-event (available + locked) TOTAL for the
 * (user, asset): the journal carries no hold/release events, and holds do not change totals, so
 * totals are the only self-consistent balance representation. {@code clusterTimeUs} is the cluster's
 * deterministic log timestamp, never wall clock. A deposit or withdrawal carries the requestId of the command that
 * applied it, so a record found by (userId, requestId) proves the request was applied after the requestId table forgot it;
 * a record not found proves nothing (a dark journal, retention, a lagging reader). {@code logPosition} is the frame-end position of the log entry
 * being applied (the engine's stamped position), the same on every member; epoch rows carry the position of the
 * movement that engaged journaling.</p>
 */
public interface MoneyJournalSink {

    /** Dark default: journaling disabled costs a dead branch per apply, never a null check. */
    MoneyJournalSink NO_OP = new MoneyJournalSink() {
        @Override
        public void onOpeningBalance(long journalSeq, long userId, int assetId, long amount, long logPosition) {
        }

        @Override
        public void onDeposit(long journalSeq, long userId, int assetId, long amount,
                              long balanceAfter, long clusterTimeUs, long logPosition,
                              long requestIdHigh, long requestIdLow) {
        }

        @Override
        public void onWithdraw(long journalSeq, long userId, int assetId, long amount,
                               long balanceAfter, long clusterTimeUs, long logPosition,
                               long requestIdHigh, long requestIdLow) {
        }

        @Override
        public void onSettle(long journalSeq, long tradeId, int marketId, long price, long quantity,
                             long buyerUserId, long sellerUserId, boolean takerIsBuy,
                             long buyerBaseAfter, long buyerQuoteAfter,
                             long sellerBaseAfter, long sellerQuoteAfter, long clusterTimeUs, long logPosition) {
        }

        @Override
        public void onMarketAdded(long journalSeq, long clusterTimeUs, long logPosition, int marketId,
                                  int baseAssetId, int quoteAssetId, int assetCount) {
        }
    };

    /**
     * One opening-balance epoch row: the (available + locked) total for a (user, asset) at the
     * instant journaling first engaged on a non-empty ledger. Emitted in ascending (userId, assetId)
     * order before the first journaled movement.
     */
    void onOpeningBalance(long journalSeq, long userId, int assetId, long amount, long logPosition);

    /**
     * An applied deposit. {@code requestIdHigh}/{@code requestIdLow} are the applying command's requestId as it
     * carried it: 0/0 only for a command that carried none (an ADMIN or TOOL session, or the in-process trusted
     * dispatch, may omit it; a TREASURY session's 0/0 is refused before the engine; a GATEWAY session cannot send a
     * Deposit or Withdraw), never in place of a real one.
     */
    void onDeposit(long journalSeq, long userId, int assetId, long amount,
                   long balanceAfter, long clusterTimeUs, long logPosition, long requestIdHigh, long requestIdLow);

    /** An applied withdrawal; the requestId as on {@link #onDeposit}. */
    void onWithdraw(long journalSeq, long userId, int assetId, long amount,
                    long balanceAfter, long clusterTimeUs, long logPosition, long requestIdHigh, long requestIdLow);

    /**
     * An applied settle, one record per trade (the projector explodes it to per-leg rows). The four
     * {@code *After} totals are authoritative: on a faulted leg the moved amount can be less than
     * price * quantity, and the totals reflect what actually moved.
     */
    void onSettle(long journalSeq, long tradeId, int marketId, long price, long quantity,
                  long buyerUserId, long sellerUserId, boolean takerIsBuy,
                  long buyerBaseAfter, long buyerQuoteAfter,
                  long sellerBaseAfter, long sellerQuoteAfter, long clusterTimeUs, long logPosition);

    /**
     * A market added to the running core's catalog; it moves no money. {@code assetCount} is the number of assets after
     * it. The opening-balance rows come first when nothing was journaled before it, as before a first movement.
     */
    void onMarketAdded(long journalSeq, long clusterTimeUs, long logPosition, int marketId,
                       int baseAssetId, int quoteAssetId, int assetCount);
}
