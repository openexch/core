// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.core.infrastructure.archive.JournalRecordings;
import com.openexchange.cluster.journal.JournalTail;
import com.openexchange.core.infrastructure.InfrastructureConstants;
import com.openexchange.core.infrastructure.journal.generated.JournalDepositEncoder;
import com.openexchange.core.infrastructure.journal.generated.JournalSettleEncoder;
import com.openexchange.core.infrastructure.journal.generated.MessageHeaderEncoder;
import com.openexchange.cluster.testkit.RecordedLogFixture;
import io.aeron.ExclusivePublication;
import io.aeron.archive.client.AeronArchive;
import org.agrona.concurrent.SystemNanoClock;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Unit driver: {@link MoneyJournalTail} answers the MAX journalSeq over every journal recording of this
 * archive (review N3: a newer, shorter recording must not hide an older high-water), reads a still ACTIVE recording to
 * its current position (C2), handles both journal frame sizes (96 and 160 aligned bytes), and answers NoJournal for an
 * archive without journal bytes.
 */
public class MoneyJournalTailTest {

    private static final String CHANNEL = "aeron:ipc?term-length=64k";
    private static final long TIMEOUT_NS = TimeUnit.SECONDS.toNanos(20);
    /** The largest journal message (a settle, 109 bytes): a 160-byte aligned frame. */
    private static final int SETTLE_LENGTH = MessageHeaderEncoder.ENCODED_LENGTH + JournalSettleEncoder.BLOCK_LENGTH;
    /** A deposit (76 bytes): a 128-byte aligned frame. */
    private static final int DEPOSIT_LENGTH = MessageHeaderEncoder.ENCODED_LENGTH + JournalDepositEncoder.BLOCK_LENGTH;

    private static String named(final long firstSeq) {
        return JournalRecordings.channel(CHANNEL, JournalRecordings.MONEY, new JournalRecordings.Name(firstSeq, 77));
    }

    /** A journal-shaped message: 8-byte SBE header, journalSeq at offset 8, then {@code length - 16} filler bytes. */
    private static void write(final ExclusivePublication pub, final long seq, final int length) {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[length]);
        b.putShort(0, (short)(length - 8));
        b.putLong(MoneyJournalTail.JOURNAL_SEQ_OFFSET, seq);
        for (int i = 16; i < length; i++) {
            b.putByte(i, (byte)(seq + i));
        }
        while (pub.offer(b, 0, length) < 0) {
            Thread.onSpinWait();
        }
    }

    private static void awaitRecorded(final AeronArchive archive, final ExclusivePublication pub) {
        final long deadline = System.nanoTime() + TIMEOUT_NS;
        long rec;
        while ((rec = archive.findLastMatchingRecording(0, "aeron:ipc", pub.streamId(), pub.sessionId())) < 0
                || archive.getRecordingPosition(rec) < pub.position()) {
            assertTrue("recording caught up", System.nanoTime() < deadline);
            Thread.onSpinWait();
        }
    }

    private static void awaitStopped(final AeronArchive archive, final int streamId, final int sessionId) {
        final long deadline = System.nanoTime() + TIMEOUT_NS;
        final long rec = archive.findLastMatchingRecording(0, "aeron:ipc", streamId, sessionId);
        while (archive.getStopPosition(rec) == AeronArchive.NULL_POSITION) {
            assertTrue("recording stopped", System.nanoTime() < deadline);
            Thread.onSpinWait();
        }
    }

    @Test
    public void maxOverWhatStillHoldsIncludingAnActiveOne() {
        try (RecordedLogFixture fx = new RecordedLogFixture()) {
            final MoneyJournalTail tail = new MoneyJournalTail(fx.aeron(), fx.archive(), SystemNanoClock.INSTANCE);
            final JournalTail.Result empty = tail.read(TIMEOUT_NS);
            assertTrue("no journal recording: " + empty, empty instanceof JournalTail.NoJournal);

            // A: seq 1..50, ends with a settle-sized message (109 B, a 160-byte frame); stopped
            final ExclusivePublication a = fx.archive().addRecordedExclusivePublication(named(1),
                    InfrastructureConstants.MONEY_JOURNAL_STREAM_ID);
            for (int s = 1; s <= 50; s++) {
                write(a, s, s % 2 == 0 ? SETTLE_LENGTH : DEPOSIT_LENGTH);
            }
            awaitRecorded(fx.archive(), a);
            final int aSession = a.sessionId();
            a.close();
            awaitStopped(fx.archive(), InfrastructureConstants.MONEY_JOURNAL_STREAM_ID, aSession);

            // B: a newer one that starts lower (seq 20..28: the member lost the end of its log), ends with a deposit-sized message (76 B, a 128-byte frame)
            final ExclusivePublication b = fx.archive().addRecordedExclusivePublication(named(20),
                    InfrastructureConstants.MONEY_JOURNAL_STREAM_ID);
            for (int s = 20; s <= 28; s++) {
                write(b, s, DEPOSIT_LENGTH);
            }
            awaitRecorded(fx.archive(), b);
            final int bSession = b.sessionId();
            b.close();
            awaitStopped(fx.archive(), InfrastructureConstants.MONEY_JOURNAL_STREAM_ID, bSession);

            final MoneyJournalTail.Result stopped = tail.read(TIMEOUT_NS);
            assertEquals("what A holds from 20 on never happened", new MoneyJournalTail.Known(28, 2, 0), stopped);
            assertEquals("and is no part of what is held", new MoneyJournalTail.Holes(1, 28, java.util.List.of()),
                    tail.holes(TIMEOUT_NS));

            // C: still recording (a writer not stopped yet), high-water 77
            final ExclusivePublication c = fx.archive().addRecordedExclusivePublication(named(70),
                    InfrastructureConstants.MONEY_JOURNAL_STREAM_ID);
            for (int s = 70; s <= 77; s++) {
                write(c, s, s == 77 ? SETTLE_LENGTH : DEPOSIT_LENGTH);
            }
            awaitRecorded(fx.archive(), c);
            final JournalTail.Result active = tail.read(TIMEOUT_NS);
            assertEquals("an ACTIVE recording is read to its current position (C2)", new JournalTail.Known(77, 3,
                    1), active);
            assertEquals(new MoneyJournalTail.Holes(1, 77, java.util.List.of(new MoneyJournalTail.Range(29, 69))),
                    tail.holes(TIMEOUT_NS));
            c.close();
            awaitStopped(fx.archive(), InfrastructureConstants.MONEY_JOURNAL_STREAM_ID, c.sessionId());

            // D: opened at 40 and still empty: from there on nothing older counts, what it lacks is lacking
            final ExclusivePublication d = fx.archive().addRecordedExclusivePublication(named(40),
                    InfrastructureConstants.MONEY_JOURNAL_STREAM_ID);
            final int dSession = d.sessionId();
            awaitRecorded(fx.archive(), d);
            d.close();
            awaitStopped(fx.archive(), InfrastructureConstants.MONEY_JOURNAL_STREAM_ID, dSession);
            assertEquals(new MoneyJournalTail.Known(28, 2, 0), tail.read(TIMEOUT_NS));

            // a recording that does not say where it starts
            final ExclusivePublication e = fx.archive().addRecordedExclusivePublication(CHANNEL,
                    InfrastructureConstants.MONEY_JOURNAL_STREAM_ID);
            awaitRecorded(fx.archive(), e); // closed before the archive saw it, it would leave no recording
            e.close();
            final MoneyJournalTail.Result unnamed = tail.read(TIMEOUT_NS);
            assertTrue(unnamed.toString(), unnamed instanceof MoneyJournalTail.Unknown u
                    && u.reason().contains("does not say where it starts"));
        }
    }
}
