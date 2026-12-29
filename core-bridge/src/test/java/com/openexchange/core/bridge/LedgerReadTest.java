// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.core.domain.Account;
import com.openexchange.core.infrastructure.generated.LedgerPageDecoder;
import com.openexchange.core.infrastructure.generated.LedgerPageEndDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.RequestLedgerPageEncoder;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * {@link LedgerRead} against real engines and real egress frames ({@link LedgerCore}) while deposits, withdrawals,
 * orders, fills and cancels are applied between any two frames: what it read is, byte for byte, what the engine held at
 * the position it names.
 */
public class LedgerReadTest {

    private static final int USERS = 300;
    private static final int PAGE = 64;
    /** Small enough that the first changed-since answers do not hold every changed user. */
    private static final int[] CHANGED = {128, 128, 512, 16_384};

    private static LedgerRead read(final LedgerCore core) {
        final LedgerRead r = new LedgerRead(200L, PAGE, CHANGED);
        core.listen(r);
        assertEquals(LedgerRead.Result.WHOLE, r.read(core, System.currentTimeMillis() + 60_000L));
        return r;
    }

    private static void assertExact(final LedgerCore core, final LedgerRead r) {
        final String json = r.toJson();
        assertEquals("the ledger at " + r.asOfLogPosition(), core.ledgerAt(r.asOfLogPosition()),
                json.substring(0, json.indexOf(",\"ledgerChangedAt\"")));
    }

    @Test
    public void whatItReadsIsTheLedgerAtOnePositionWhileMoneyMoves() {
        for (long seed = 1; seed <= 20; seed++) {
            final LedgerCore core = new LedgerCore(seed, USERS, 3);
            final LedgerRead r = read(core);
            assertExact(core, r);
            assertTrue(r.toJson().endsWith(",\"ledgerChangedAt\":" + core.ledgerChangedAt(r.asOfLogPosition()) + "}"));
            assertTrue("money moved: the pages alone were not enough", core.changedSinceRequests > 1);
            assertTrue("one changed-since answer was not enough either", core.unfinishedChangedSince > 0);
            assertTrue("fills ran", core.trades > 0);
        }
    }

    /** The control: the same pages without the changed-since rounds are not the ledger at any one position. */
    @Test
    public void withoutTheLastReadThePagesAreNotTheLedger() {
        for (long seed = 1; seed <= 20; seed++) {
            final LedgerCore core = new LedgerCore(seed, USERS, 3);
            final Pages pages = new Pages(core);
            assertNotEquals("seed " + seed, core.ledgerAt(pages.position), pages.json(core));
        }
    }

    @Test
    public void aQuietLedgerSmallerThanAPageIsOneRequest() {
        final LedgerCore core = new LedgerCore(1L, 5, 0);
        assertExact(core, read(core));
        assertEquals(1, core.requests);
    }

    /** The old leader's undelivered frames are lost; the new leader restored a snapshot after the read had begun. */
    @Test
    public void aLeaderChangeToARestoredMemberInTheMiddleOfTheRead() {
        for (final int at : new int[] {2, 7, 20, 30}) {
            final LedgerCore core = new LedgerCore(at, USERS, 3);
            final int[] requestsBefore = {0};
            core.beforePoll = n -> {
                if (n == Math.max(1, at - 5)) {
                    core.addRestoredMember();
                }
                if (n == at) {
                    core.changeLeader();
                    requestsBefore[0] = core.requests;
                }
            };
            final LedgerRead r = read(core);
            assertExact(core, r);
            assertTrue("the new leader answered, change at poll " + at, core.requests > requestsBefore[0] && requestsBefore[0] > 0);
        }
    }

    /** A restored member does not know when anyone changed: whoever asks for changes from before gets every user. */
    @Test
    public void aRestoredMemberNamesEveryUserAsChanged() {
        final LedgerCore core = new LedgerCore(3L, USERS, 0);
        core.addRestoredMember();
        final Pages before = new Pages(core); // the old leader's read; the restored member applies the requests too
        core.changeLeader();
        final Pages.Page p = before.page(core, 1L, 0L, 262_144);
        assertEquals(USERS, p.users);
        assertEquals("from its first page on it knows", 0, before.page(core, before.position, 0L, 262_144).users);
    }

    @Test
    public void aUserWithMoreRowsThanAPageIsReadAndOneWithMoreThanTheCoreGivesIsRefused() {
        final LedgerCore core = new LedgerCore(4L, USERS, 0);
        core.restore(e -> rows(e.getOrCreateAccount(150L), 10 * PAGE));
        assertExact(core, read(core));

        core.restore(e -> rows(e.getOrCreateAccount(200L), 262_144));
        final LedgerRead r = new LedgerRead(200L, PAGE, CHANGED);
        core.listen(r);
        assertEquals(LedgerRead.Result.REFUSED, r.read(core, System.currentTimeMillis() + 60_000L));
        assertTrue(r.refusal(), r.refusal().startsWith("user 200 has 262147 balances and holds"));
    }

    private static void rows(final Account a, final int holds) {
        for (int i = 0; i < holds; i++) {
            a.deposit(0, 1L);
            a.hold(9_000_000_000L + i, 0, 1L);
        }
    }

    @Test
    public void noAnswerAndNoSettlingHaveTheirOwnResults() {
        final LedgerCore silent = new LedgerCore(5L, 5, 0);
        silent.beforePoll = n -> silent.changeLeader(); // drops every frame
        final LedgerRead none = new LedgerRead(20L, PAGE, CHANGED);
        silent.listen(none);
        assertEquals(LedgerRead.Result.NO_ANSWER, none.read(silent, System.currentTimeMillis() + 100L));

        final LedgerCore busy = new LedgerCore(6L, USERS, 40);
        final LedgerRead never = new LedgerRead(200L, PAGE, new int[] {64});
        busy.listen(never);
        assertEquals(LedgerRead.Result.NOT_SETTLED, never.read(busy, System.currentTimeMillis() + 500L));
    }

    /** The time may run out while the next request waits to be sent: that is no lost core. */
    @Test
    public void aRequestThatFindsNoRoomAtTheEndLeavesTheResultOfTheReadSoFar() {
        final LedgerCore silent = new LedgerCore(5L, 5, 0);
        silent.beforePoll = n -> silent.changeLeader(); // drops every frame
        assertEquals(LedgerRead.Result.NO_ANSWER, readWithRoomFor(1, silent));

        assertEquals("one page came", LedgerRead.Result.NOT_SETTLED, readWithRoomFor(1, new LedgerCore(6L, USERS, 0)));

        assertThrows("nothing could be sent", IllegalStateException.class,
                () -> readWithRoomFor(0, new LedgerCore(6L, USERS, 0)));
    }

    private static LedgerRead.Result readWithRoomFor(final int requests, final LedgerCore core) {
        final LedgerRead r = new LedgerRead(20L, PAGE, CHANGED);
        core.listen(r);
        return r.read(new AdminSession.Link() {
            private int taken;

            @Override
            public boolean offer(final DirectBuffer buffer, final int length) {
                return taken < requests && ++taken > 0 && core.offer(buffer, length);
            }

            @Override
            public int poll() {
                return core.poll();
            }

            @Override
            public void keepAlive() {
                core.keepAlive();
            }
        }, System.currentTimeMillis() + 200L);
    }

    @Test
    public void theVisitorGetsEveryRowOnceAndOnlyOfAWholeRead() {
        final LedgerCore core = new LedgerCore(7L, USERS, 3);
        final LedgerRead unread = new LedgerRead(200L, PAGE, CHANGED);
        assertThrows(IllegalStateException.class, () -> unread.forEach(new Rows()));
        final LedgerRead r = read(core);
        final Rows rows = new Rows();
        r.forEach(rows);
        final String json = r.toJson();
        assertTrue(json, rows.balances > 0 && rows.holds > 0);
        assertEquals(rows.balances, json.split("\"available\":", -1).length - 1);
        assertEquals(rows.holds, json.split("\"remaining\":", -1).length - 1);
        assertThrows("one reader is one read", IllegalStateException.class,
                () -> r.read(core, System.currentTimeMillis() + 1_000L));
    }

    private static final class Rows implements LedgerRead.Visitor {
        private int balances;
        private int holds;
        private long user;

        @Override
        public void balance(final long userId, final int assetId, final long available, final long locked) {
            ascending(userId);
            balances++;
        }

        @Override
        public void hold(final long userId, final long orderId, final int assetId, final long remaining) {
            ascending(userId);
            holds++;
        }

        private void ascending(final long userId) {
            assertTrue(userId + " after " + user, userId >= user);
            user = userId;
        }
    }

    /** A reader that stops where {@link LedgerRead} goes on: every page once. */
    private static final class Pages {
        private final StringBuilder balanceRows = new StringBuilder();
        private final StringBuilder holdRows = new StringBuilder();
        private long position;

        private static final class Page {
            private int users;
            private long next = -1L;
        }

        Pages(final LedgerCore core) {
            long after = 0L;
            do {
                after = page(core, 0L, after, PAGE).next;
            } while (after != 0L);
        }

        Page page(final LedgerCore core, final long changedSince, final long after, final int maxRows) {
            final Page p = new Page();
            final MessageHeaderDecoder header = new MessageHeaderDecoder();
            core.listen((session, timestamp, buffer, offset, length, h) -> {
                if (header.wrap(buffer, offset).templateId() == LedgerPageEndDecoder.TEMPLATE_ID) {
                    final LedgerPageEndDecoder e = new LedgerPageEndDecoder().wrapAndApplyHeader(buffer, offset, header);
                    p.users = e.users();
                    p.next = e.nextUserId();
                    position = e.asOfLogPosition();
                    return;
                }
                final LedgerPageDecoder d = new LedgerPageDecoder().wrapAndApplyHeader(buffer, offset, header);
                d.users().forEach(u -> { });
                for (final LedgerPageDecoder.BalancesDecoder b : d.balances()) {
                    balanceRows.append(balanceRows.isEmpty() ? "" : ",").append("{\"userId\":").append(b.userId())
                            .append(",\"assetId\":").append(b.assetId()).append(",\"available\":").append(b.available())
                            .append(",\"locked\":").append(b.locked()).append('}');
                }
                for (final LedgerPageDecoder.HoldsDecoder o : d.holds()) {
                    holdRows.append(holdRows.isEmpty() ? "" : ",").append("{\"orderId\":").append(o.orderId())
                            .append(",\"userId\":").append(o.userId()).append(",\"assetId\":").append(o.assetId())
                            .append(",\"remaining\":").append(o.remaining()).append('}');
                }
            });
            final UnsafeBuffer out = new UnsafeBuffer(new byte[64]);
            final int length = MessageHeaderEncoder.ENCODED_LENGTH + new RequestLedgerPageEncoder()
                    .wrapAndApplyHeader(out, 0, new MessageHeaderEncoder()).correlationId(1L).changedSince(changedSince)
                    .afterUserId(after).maxRows(maxRows).encodedLength();
            core.offer(out, length);
            while (p.next < 0) {
                core.poll();
            }
            return p;
        }

        String json(final LedgerCore core) {
            final String at = core.ledgerAt(position);
            return "{\"balances\":[" + balanceRows + "],\"holds\":[" + holdRows + at.substring(at.indexOf("],\"consumePosition\""));
        }
    }
}
