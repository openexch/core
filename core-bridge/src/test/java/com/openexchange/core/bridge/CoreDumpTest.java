// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.core.infrastructure.generated.LedgerPageEncoder;
import com.openexchange.core.infrastructure.generated.LedgerPageEndEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.RequestLedgerPageDecoder;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.ArrayDeque;

import static org.junit.Assert.assertEquals;

/**
 * Pins the JSON line of {@code dump}, which the money check reads, and what the reader does with frames that are not
 * the answer it waits for. {@link LedgerReadTest} reads real engines.
 */
public class CoreDumpTest {

    /** Answers every request with the same page, after the frames {@code first} makes for it. */
    private abstract static class Scripted implements AdminSession.Link {
        final MessageHeaderEncoder header = new MessageHeaderEncoder();
        final ArrayDeque<byte[]> frames = new ArrayDeque<>();
        final LedgerRead reader = new LedgerRead(50L, 4_096, new int[] {65_536});
        int requests;

        abstract void answer(long correlationId, int request);

        void page(final long correlationId, final long available) {
            final UnsafeBuffer b = new UnsafeBuffer(new byte[1024]);
            final LedgerPageEncoder e = new LedgerPageEncoder().wrapAndApplyHeader(b, 0, header).correlationId(correlationId);
            e.usersCount(2).next().userId(900001L).balances(2).holds(1).next().userId(900002L).balances(1).holds(0);
            e.balancesCount(3).next().userId(900001L).assetId(0).available(available).locked(100L)
                    .next().userId(900001L).assetId(1).available(50L).locked(0L)
                    .next().userId(900002L).assetId(0).available(1000L).locked(0L);
            e.holdsCount(1).next().orderId(111L).userId(900001L).assetId(0).remaining(100L);
            add(b, e.encodedLength());
        }

        void end(final long correlationId, final int balances) {
            final UnsafeBuffer b = new UnsafeBuffer(new byte[128]);
            add(b, new LedgerPageEndEncoder().wrapAndApplyHeader(b, 0, header).correlationId(correlationId).users(2)
                    .balances(balances).holds(1).nextUserId(0L).asOfLogPosition(4_096L).ledgerChangedAt(4_032L)
                    .consumePosition(88231L).lastAppliedTradeId(45012L).journalSeq(17L).encodedLength());
        }

        private void add(final UnsafeBuffer b, final int length) {
            final byte[] f = new byte[MessageHeaderEncoder.ENCODED_LENGTH + length];
            b.getBytes(0, f);
            frames.add(f);
        }

        @Override
        public boolean offer(final DirectBuffer buffer, final int length) {
            answer(new RequestLedgerPageDecoder().wrapAndApplyHeader(buffer, 0, new MessageHeaderDecoder()).correlationId(),
                    ++requests);
            return true;
        }

        @Override
        public int poll() {
            final byte[] f = frames.poll();
            if (f != null) {
                reader.onMessage(0, 0, new UnsafeBuffer(f), 0, f.length, null);
            }
            return f == null ? 0 : 1;
        }

        @Override
        public void keepAlive() {
        }

        String json() {
            assertEquals(LedgerRead.Result.WHOLE, reader.read(this, System.currentTimeMillis() + 10_000L));
            return reader.toJson();
        }
    }

    private static final String LINE = "{\"balances\":["
            + "{\"userId\":900001,\"assetId\":0,\"available\":900,\"locked\":100},"
            + "{\"userId\":900001,\"assetId\":1,\"available\":50,\"locked\":0},"
            + "{\"userId\":900002,\"assetId\":0,\"available\":1000,\"locked\":0}],"
            + "\"holds\":[{\"orderId\":111,\"userId\":900001,\"assetId\":0,\"remaining\":100}],"
            + "\"consumePosition\":88231,\"lastAppliedTradeId\":45012,\"journalSeq\":17,\"asOfLogPosition\":4096,"
            + "\"ledgerChangedAt\":4032}";

    @Test
    public void theLineTheMoneyCheckReads() {
        assertEquals(LINE, new Scripted() {
            @Override
            void answer(final long correlationId, final int request) {
                page(correlationId, 900L);
                end(correlationId, 3);
            }
        }.json());
    }

    @Test
    public void framesOfAnotherRequestAreIgnored() {
        assertEquals(LINE, new Scripted() {
            @Override
            void answer(final long correlationId, final int request) {
                page(correlationId + 1, 1L);
                end(correlationId + 1, 3);
                page(correlationId, 900L);
                end(correlationId, 3);
            }
        }.json());
    }

    /** A page whose rows are not the ones its end counts is asked for again, never printed. */
    @Test
    public void aPageWithALostFrameIsAskedForAgain() {
        final Scripted core = new Scripted() {
            @Override
            void answer(final long correlationId, final int request) {
                if (request > 1) {
                    page(correlationId, 900L);
                }
                end(correlationId, request == 2 ? 4 : 3);
            }
        };
        assertEquals(LINE, core.json());
        assertEquals("no rows, then one row short, then whole", 3, core.requests);
    }
}
