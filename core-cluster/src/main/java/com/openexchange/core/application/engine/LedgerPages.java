// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine;

import com.openexchange.core.domain.Account;
import com.openexchange.core.domain.CoreEventSink;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.LedgerChanges;
import com.openexchange.core.infrastructure.generated.RequestLedgerPageDecoder;

/**
 * The answers to {@code RequestLedgerPage}: the ledger in pages, ascending by user, each page the state at one log
 * position. A page ends at the end of a user, so a user is never read half at one position and half at another.
 *
 * <p>The accounts come from {@link AccountOrder}, which is always in order, so a page finds its first user with two short
 * searches and never sorts anything.</p>
 *
 * <p>Service thread only; changes no state of the ledger.</p>
 */
final class LedgerPages {

    /**
     * The most rows one answer can hold: about 7.4 MB of frames, under half of what the egress queue of a session
     * holds before it closes the session. It is also the most rows one user can have and still be read.
     */
    static final int MAX_ROWS = 262_144;

    private final CoreEngine engine;
    private final LedgerChanges changes;
    private final AccountOrder order;

    LedgerPages(final CoreEngine engine, final AccountOrder order, final LedgerChanges changes) {
        this.engine = engine;
        this.order = order;
        this.changes = changes;
    }

    void answer(final CoreEventSink sink, final long correlationId, final long changedSince, final long afterUserId,
                final int maxRows) {
        if (changedSince < 0 || afterUserId < 0) {
            refuse(sink, correlationId, 0L, Math.min(changedSince, afterUserId));
            return;
        }
        if (maxRows < 1 || maxRows > MAX_ROWS) {
            refuse(sink, correlationId, 0L, maxRows);
            return;
        }
        changes.settleUnknown();
        int users = 0;
        int balances = 0;
        int holds = 0;
        long last = 0L;
        boolean more = false;
        final int first = order.blockOf(afterUserId);
        scan:
        for (int at = first; at < order.blocks(); at++) {
            final AccountOrder.Block b = order.block(at);
            for (int i = at == first ? AccountOrder.firstAbove(b, afterUserId) : 0; i < b.size; i++) {
                if (changedSince != 0 && changes.changedAt(b.slots[i]) <= changedSince) {
                    continue;
                }
                final Account a = b.accounts[i];
                final int userBalances = a.nonZeroBalanceCount();
                final int userHolds = a.holdCount();
                final long userRows = 1L + userBalances + userHolds;
                if (users > 0 && users + balances + holds + userRows > maxRows) {
                    more = true;
                    break scan;
                }
                if (userRows > MAX_ROWS) { // the first user of the page: nothing was sent yet
                    refuse(sink, correlationId, a.userId(), userRows);
                    return;
                }
                sink.onLedgerUser(correlationId, a, userBalances, userHolds);
                users++;
                balances += userBalances;
                holds += userHolds;
                last = a.userId();
            }
        }
        sink.onLedgerPageEnd(correlationId, users, balances, holds, more ? last : 0L, engine.getLogPosition(),
                changes.ledgerChangedAt(), engine.getConsumePosition(), engine.getLastAppliedTradeId(),
                engine.getJournalSeq());
    }

    private void refuse(final CoreEventSink sink, final long correlationId, final long userId, final long rows) {
        sink.onOrderReject(correlationId, 0L, 0L, userId, 0L, 0, RequestLedgerPageDecoder.TEMPLATE_ID,
                CoreRejectReason.INVALID, 255, rows, engine.getLastLogTime());
    }
}
