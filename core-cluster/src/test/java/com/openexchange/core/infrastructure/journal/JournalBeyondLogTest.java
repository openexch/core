// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.cluster.journal.TailReadBudget;
import com.openexchange.core.infrastructure.archive.JournalRecordings;
import com.openexchange.core.infrastructure.journal.JournalBeyondLog.Found;
import com.openexchange.core.infrastructure.journal.generated.JournalDepositEncoder;
import com.openexchange.core.infrastructure.journal.generated.JournalMarketAddedEncoder;
import com.openexchange.core.infrastructure.journal.generated.JournalOpeningBalanceEncoder;
import com.openexchange.core.infrastructure.journal.generated.JournalSettleEncoder;
import com.openexchange.core.infrastructure.journal.generated.JournalWithdrawEncoder;
import com.openexchange.core.infrastructure.journal.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.orderjournal.generated.OrderJournalEventEncoder;
import org.agrona.concurrent.SystemNanoClock;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;

/** The first record from above the end of the log: found in any term, in every record type, only where it still counts. */
public class JournalBeyondLogTest {

    private static final int MONEY = 7101;
    private static final int ORDERS = 7102;
    private static final long GENESIS = 77;

    private JournalTailRig rig;

    @Before
    public void setUp() {
        rig = new JournalTailRig();
    }

    @After
    public void tearDown() {
        rig.close();
    }

    /** Record {@code seq}, made at the log position 100 * seq; the five record types in turn. */
    private static UnsafeBuffer money(final long seq) {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[160]);
        final MessageHeaderEncoder h = new MessageHeaderEncoder();
        final long p = 100 * seq;
        final int block;
        switch ((int)(seq % 5)) {
            case 0 -> {
                new JournalOpeningBalanceEncoder().wrapAndApplyHeader(b, 0, h).journalSeq(seq).logPosition(p);
                block = JournalOpeningBalanceEncoder.BLOCK_LENGTH;
            }
            case 1 -> {
                new JournalDepositEncoder().wrapAndApplyHeader(b, 0, h).journalSeq(seq).logPosition(p);
                block = JournalDepositEncoder.BLOCK_LENGTH;
            }
            case 2 -> {
                new JournalWithdrawEncoder().wrapAndApplyHeader(b, 0, h).journalSeq(seq).logPosition(p);
                block = JournalWithdrawEncoder.BLOCK_LENGTH;
            }
            case 3 -> {
                new JournalSettleEncoder().wrapAndApplyHeader(b, 0, h).journalSeq(seq).logPosition(p);
                block = JournalSettleEncoder.BLOCK_LENGTH;
            }
            default -> {
                new JournalMarketAddedEncoder().wrapAndApplyHeader(b, 0, h).journalSeq(seq).logPosition(p);
                block = JournalMarketAddedEncoder.BLOCK_LENGTH;
            }
        }
        return new UnsafeBuffer(b, 0, MessageHeaderEncoder.ENCODED_LENGTH + block);
    }

    private JournalTailRig.Writer money(final long first, final long last) {
        final JournalTailRig.Writer w = rig.writer(MONEY, JournalRecordings.MONEY, first, GENESIS);
        for (long seq = first; seq <= last; seq++) {
            w.append(money(seq));
        }
        return w;
    }

    private JournalBeyondLog journals() {
        return new JournalBeyondLog(rig.aeron(), rig.archive(), SystemNanoClock.INSTANCE, TailReadBudget.unbounded());
    }

    private Found found(final long logEnd, final long restored) {
        return journals().money("aeron:ipc", MONEY, logEnd, restored, JournalTailRig.TIMEOUT_NS);
    }

    @Test
    public void theFirstRecordAboveTheLogIsFoundInAnyTerm() {
        final JournalTailRig.Writer w = money(1, 2_000);
        w.stop();
        for (final long lastHeld : new long[] {0, 1, 2, 499, 500, 777, 1_203, 1_999}) {
            for (final long restored : new long[] {lastHeld + 1, 1_999, 5_000}) {
                if (restored > lastHeld) {
                    assertEquals("held " + lastHeld + " restored " + restored,
                            new Found(w.recordingId, lastHeld + 1, Math.min(2_000, restored), 100 * (lastHeld + 1)),
                            found(100 * lastHeld + 50, restored));
                }
            }
            assertNull("nothing at or below the state's number", found(100 * lastHeld, lastHeld));
        }
        assertNull("the log reaches every record", found(200_000, 5_000));
    }

    @Test
    public void whatANewerRecordingReplacedIsNotAsked() {
        money(1, 40).stop();
        final JournalTailRig.Writer again = money(21, 30); // the member had gone back to 20 and wrote these again
        again.stop();
        assertNull(found(3_000, 40));
        assertEquals(new Found(again.recordingId, 26, 30, 2_600), found(2_500, 40));
        assertEquals("over both", new Found(0, 11, 30, 1_100), found(1_050, 40));
        money(31, 30).stop();
        assertNull("an empty recording holds nothing", found(3_000, 40));
    }

    @Test
    public void anOrderRecordCarriesItsOwnPositionAndGenesis() {
        for (final long genesis : new long[] {GENESIS + 1, GENESIS}) {
            final JournalTailRig.Writer w = rig.writer(ORDERS, JournalRecordings.ORDER, 5, genesis);
            for (long seq = 5; seq <= 20; seq++) {
                final UnsafeBuffer b = new UnsafeBuffer(new byte[8 + OrderJournalEventEncoder.BLOCK_LENGTH]);
                new OrderJournalEventEncoder().wrapAndApplyHeader(b, 0,
                        new com.openexchange.core.infrastructure.orderjournal.generated.MessageHeaderEncoder())
                        .journalSeq(seq).epoch(genesis).logPosition(100 * seq);
                w.append(b);
            }
            w.stop();
            final Found found = journals().orders("aeron:ipc", ORDERS, GENESIS, 1_000, 15, JournalTailRig.TIMEOUT_NS);
            assertEquals(genesis == GENESIS ? new Found(w.recordingId, 11, 15, 1_100) : null, found);
        }
    }

    @Test
    public void aJournalThatCannotBeReadIsNotAnswered() {
        rig.writer(MONEY, "aeron:ipc?term-length=64k").append(money(1)).stop();
        assertThrows(IllegalStateException.class, () -> found(0, 5));
    }
}
