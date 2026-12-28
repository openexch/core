// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.core.infrastructure.generated.LedgerPageDecoder;
import com.openexchange.core.infrastructure.generated.LedgerPageEndDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderRejectDecoder;
import com.openexchange.core.infrastructure.generated.RequestLedgerPageDecoder;
import com.openexchange.core.infrastructure.generated.RequestLedgerPageEncoder;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.client.EgressListener;
import io.aeron.logbuffer.Header;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Reads every balance and hold of the core as they were at ONE log position, while money keeps moving.
 *
 * <p>The first round reads every user, a small page at a time, so no other command waits long behind one. Each page is
 * exact at its own position, the pages together are not. The next round asks for the users that changed after the first
 * page of the round before, with all they have now, and puts them in place of what was read. When such a round is ONE
 * answer, everything read is the ledger at the position of that answer: a user it does not name has not changed since
 * a page that was read after it. When it takes more than one, the next round has fewer users to ask for; from the third
 * on it may also take more rows in one answer.</p>
 *
 * <p>An answer that does not come, or comes with rows missing (a leader change loses what the old leader had not sent
 * yet), is asked for again: a page changes nothing in the core.</p>
 *
 * <p>For a client of its own: connect with a TOOL or ADMIN key that has {@code users=*}, hand every egress message to
 * {@link #onMessage} (or give this reader to the client as its listener), call {@link #read(AeronCluster, long)} once,
 * and after {@link Result#WHOLE} take the rows and the numbers. One reader is one read.</p>
 */
public final class LedgerRead implements EgressListener {

    /** How a read ended. Only after {@link #WHOLE} do the rows and the numbers belong together. */
    public enum Result {
        /** The ledger as it was at {@link LedgerRead#asOfLogPosition}. */
        WHOLE,
        /** The core gives this session no ledger, or a user has more rows than fit one answer: {@link LedgerRead#refusal}. */
        REFUSED,
        /** The time was over while money still moved faster than it could be read. */
        NOT_SETTLED,
        /** The time was over without one page. */
        NO_ANSWER
    }

    /** The rows of a whole ledger: users ascending, for each user the balances and then the holds. Fixed-point amounts. */
    public interface Visitor {
        void balance(long userId, int assetId, long available, long locked);

        void hold(long userId, long orderId, int assetId, long remaining);
    }

    /** Rows of a page of the first round. */
    static final int PAGE_ROWS = 4_096;
    /** Rows of an answer of the second round, the third, and so on; the last is the most the core gives. */
    private static final int[] CHANGED_ROWS = {65_536, 65_536, 131_072, 262_144};
    /** How long an answer may take before it is asked for again. */
    private static final long ANSWER_MS = 3_000;

    /** What one user has: {assetId, available, locked} and {orderId, assetId, remaining}. */
    private static final class User {
        private final int balanceCount;
        private final int holdCount;
        private final List<long[]> balances = new ArrayList<>();
        private final List<long[]> holds = new ArrayList<>();

        private User(final int balanceCount, final int holdCount) {
            this.balanceCount = balanceCount;
            this.holdCount = holdCount;
        }
    }

    private final long answerMs;
    private final int pageRows;
    private final int[] changedRows;
    private final MessageHeaderDecoder header = new MessageHeaderDecoder();
    private final LedgerPageDecoder page = new LedgerPageDecoder();
    private final LedgerPageEndDecoder end = new LedgerPageEndDecoder();
    private final OrderRejectDecoder reject = new OrderRejectDecoder();
    private final UnsafeBuffer out = new UnsafeBuffer(new byte[64]);

    private final TreeMap<Long, User> ledger = new TreeMap<>();

    // the page being received
    private long correlationId;
    private final Map<Long, User> received = new HashMap<>();
    private boolean ended;
    private String refusal;
    private Result result;

    // the last whole page
    private boolean anyPage;
    private long nextUserId;
    private long asOfLogPosition;
    private long ledgerChangedAt;
    private long consumePosition;
    private long lastAppliedTradeId;
    private long journalSeq;
    /** One request was sent. */
    private boolean asked;

    public LedgerRead() {
        this(ANSWER_MS, PAGE_ROWS, CHANGED_ROWS);
    }

    LedgerRead(final long answerMs, final int pageRows, final int[] changedRows) {
        this.answerMs = answerMs;
        this.pageRows = pageRows;
        this.changedRows = changedRows;
    }

    /**
     * Reads until the ledger is whole or {@code timeoutMs} passed. It sends on {@code cluster} and polls its egress.
     *
     * @throws IllegalStateException when this reader has read before, or no request could be sent in that time
     */
    public Result read(final AeronCluster cluster, final long timeoutMs) {
        return read(AdminSession.Link.of(cluster), System.currentTimeMillis() + timeoutMs);
    }

    Result read(final AdminSession.Link link, final long giveUpWallMs) {
        if (result != null) {
            throw new IllegalStateException("this reader has read before: " + result);
        }
        result = Result.NO_ANSWER; // also when a request cannot be sent
        result = readUntilWhole(link, giveUpWallMs);
        return result;
    }

    private Result readUntilWhole(final AdminSession.Link link, final long giveUpWallMs) {
        long changedSince = 0L;
        for (int round = 0; ; round++) {
            final int maxRows = round == 0 ? pageRows : changedRows[Math.min(round, changedRows.length) - 1];
            long after = 0L;
            long roundStart = 0L;
            int pages = 0;
            do {
                if (!ask(link, changedSince, after, maxRows, giveUpWallMs)) {
                    return refusal != null ? Result.REFUSED : anyPage ? Result.NOT_SETTLED : Result.NO_ANSWER;
                }
                received.forEach((userId, user) -> {
                    if (user.balances.isEmpty() && user.holds.isEmpty()) {
                        ledger.remove(userId);
                    } else {
                        ledger.put(userId, user);
                    }
                });
                if (pages++ == 0) {
                    roundStart = asOfLogPosition;
                }
                after = nextUserId;
            } while (after != 0L);
            if (pages == 1) {
                return Result.WHOLE;
            }
            changedSince = roundStart;
        }
    }

    /** One page, asked for until it is whole. False when the core refused it or the deadline passed. */
    private boolean ask(final AdminSession.Link link, final long changedSince, final long afterUserId, final int maxRows,
                        final long giveUpWallMs) {
        final IdleStrategy idle = new BackoffIdleStrategy();
        while (System.currentTimeMillis() <= giveUpWallMs) {
            correlationId = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);
            received.clear();
            ended = false;
            final int length = MessageHeaderEncoder.ENCODED_LENGTH + new RequestLedgerPageEncoder()
                    .wrapAndApplyHeader(out, 0, new MessageHeaderEncoder()).correlationId(correlationId)
                    .changedSince(changedSince).afterUserId(afterUserId).maxRows(maxRows).encodedLength();
            if (!asked) {
                AdminSession.offer(link, out, length, giveUpWallMs);
                asked = true;
            } else if (!AdminSession.offerUntil(link, out, length, giveUpWallMs)) {
                return false; // the time ran out between two requests
            }
            final long againAt = Math.min(giveUpWallMs, System.currentTimeMillis() + answerMs);
            while (!ended && refusal == null && System.currentTimeMillis() <= againAt) {
                idle.idle(link.poll());
            }
            if (refusal != null) {
                return false;
            }
            if (ended && whole()) {
                anyPage = true;
                return true;
            }
        }
        return false;
    }

    /** Every row the core counted is here. */
    private boolean whole() {
        int balances = 0;
        int holds = 0;
        for (final User u : received.values()) {
            if (u.balances.size() != u.balanceCount || u.holds.size() != u.holdCount) {
                return false;
            }
            balances += u.balanceCount;
            holds += u.holdCount;
        }
        return received.size() == end.users() && balances == end.balances() && holds == end.holds();
    }

    @Override
    public void onMessage(final long clusterSessionId, final long timestamp, final DirectBuffer buffer, final int offset,
                          final int length, final Header aeronHeader) {
        if (length < MessageHeaderDecoder.ENCODED_LENGTH) {
            return;
        }
        header.wrap(buffer, offset);
        switch (header.templateId()) {
            case LedgerPageDecoder.TEMPLATE_ID -> onPage(page.wrapAndApplyHeader(buffer, offset, header));
            case LedgerPageEndDecoder.TEMPLATE_ID -> {
                // the count fields are read again in whole(), before the next poll: the copy keeps them valid
                final byte[] copy = new byte[length];
                buffer.getBytes(offset, copy);
                final LedgerPageEndDecoder e = end.wrapAndApplyHeader(new UnsafeBuffer(copy), 0, header);
                if (e.correlationId() == correlationId) {
                    ended = true;
                    nextUserId = e.nextUserId();
                    asOfLogPosition = e.asOfLogPosition();
                    ledgerChangedAt = e.ledgerChangedAt();
                    consumePosition = e.consumePosition();
                    lastAppliedTradeId = e.lastAppliedTradeId();
                    journalSeq = e.journalSeq();
                }
            }
            case OrderRejectDecoder.TEMPLATE_ID -> {
                reject.wrapAndApplyHeader(buffer, offset, header);
                if (reject.correlationId() == correlationId
                        && reject.refTemplateId() == RequestLedgerPageDecoder.TEMPLATE_ID) {
                    refusal = reject.userId() != 0L
                            ? "user " + reject.userId() + " has " + reject.detail()
                                    + " balances and holds, more than the core gives in one answer"
                            : "the core refused the ledger page: reason " + reject.reason() + ", detail " + reject.detail()
                                    + " (the dump needs a TOOL or ADMIN key with users=*)";
                }
            }
            default -> { }
        }
    }

    private void onPage(final LedgerPageDecoder p) {
        if (p.correlationId() != correlationId) {
            return;
        }
        for (final LedgerPageDecoder.UsersDecoder u : p.users()) {
            received.put(u.userId(), new User(u.balances(), u.holds()));
        }
        // a row whose user is missing belongs to a lost frame: whole() then fails on the counts
        for (final LedgerPageDecoder.BalancesDecoder b : p.balances()) {
            final User u = received.get(b.userId());
            if (u != null) {
                u.balances.add(new long[]{b.assetId(), b.available(), b.locked()});
            }
        }
        for (final LedgerPageDecoder.HoldsDecoder h : p.holds()) {
            final User u = received.get(h.userId());
            if (u != null) {
                u.holds.add(new long[]{h.orderId(), h.assetId(), h.remaining()});
            }
        }
    }

    /** Every row of the ledger. */
    public void forEach(final Visitor visitor) {
        if (result != Result.WHOLE) {
            throw new IllegalStateException("no whole ledger was read: " + result);
        }
        ledger.forEach((userId, u) -> {
            for (final long[] b : u.balances) {
                visitor.balance(userId, (int) b[0], b[1], b[2]);
            }
            for (final long[] h : u.holds) {
                visitor.hold(userId, h[0], (int) h[1], h[2]);
            }
        });
    }

    /** Why the core refused, or null. */
    public String refusal() {
        return refusal;
    }

    /** The log position every row and number of this read is of. */
    public long asOfLogPosition() {
        return asOfLogPosition;
    }

    /** The last trade the core had applied there. */
    public long lastAppliedTradeId() {
        return lastAppliedTradeId;
    }

    /** The last money journal record there. */
    public long journalSeq() {
        return journalSeq;
    }

    String progress() {
        return "(users=" + ledger.size() + " asOfLogPosition=" + asOfLogPosition + ")";
    }

    /** The one line of {@code dump}, users ascending. */
    String toJson() {
        final StringBuilder balances = new StringBuilder(256);
        final StringBuilder holds = new StringBuilder(256);
        forEach(new Visitor() {
            @Override
            public void balance(final long userId, final int assetId, final long available, final long locked) {
                balances.append(balances.isEmpty() ? "" : ",").append("{\"userId\":").append(userId)
                        .append(",\"assetId\":").append(assetId).append(",\"available\":").append(available)
                        .append(",\"locked\":").append(locked).append('}');
            }

            @Override
            public void hold(final long userId, final long orderId, final int assetId, final long remaining) {
                holds.append(holds.isEmpty() ? "" : ",").append("{\"orderId\":").append(orderId).append(",\"userId\":")
                        .append(userId).append(",\"assetId\":").append(assetId).append(",\"remaining\":")
                        .append(remaining).append('}');
            }
        });
        return "{\"balances\":[" + balances + "],\"holds\":[" + holds + "],\"consumePosition\":" + consumePosition
                + ",\"lastAppliedTradeId\":" + lastAppliedTradeId + ",\"journalSeq\":" + journalSeq
                + ",\"asOfLogPosition\":" + asOfLogPosition + ",\"ledgerChangedAt\":" + ledgerChangedAt + '}';
    }
}
