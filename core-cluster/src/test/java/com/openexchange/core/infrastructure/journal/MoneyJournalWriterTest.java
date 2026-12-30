// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.cluster.shadow.ShadowReplay;
import com.openexchange.cluster.testkit.RecordedLogFixture;
import com.openexchange.core.infrastructure.InfrastructureConstants;
import com.openexchange.core.infrastructure.archive.JournalRecordings;
import io.aeron.ExclusivePublication;
import io.aeron.archive.client.AeronArchive;
import org.agrona.concurrent.SystemNanoClock;
import org.junit.Test;

import java.lang.reflect.Field;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The money journal's writer against a real archive, driven the way its runner drives it (an exception goes to the
 * error handler, the loop goes on): a publication that turns unusable under load loses no record, and a graceful
 * close leaves none in the ring.
 */
public class MoneyJournalWriterTest {

    private static final int STREAM = InfrastructureConstants.MONEY_JOURNAL_STREAM_ID;

    private static MoneyJournalWriterAgent agent(final RecordedLogFixture fx, final MoneyJournal j, final String channel) {
        j.startsAt(1, 77);
        return new MoneyJournalWriterAgent(j, () -> new AeronArchive.Context().aeronDirectoryName(fx.aeronDirectoryName())
                .controlRequestChannel("aeron:ipc").controlResponseChannel("aeron:ipc"), channel, STREAM);
    }

    private static ExclusivePublication publication(final MoneyJournalWriterAgent a) throws Exception {
        for (Class<?> c = a.getClass(); ; c = c.getSuperclass()) {
            for (final Field f : c.getDeclaredFields()) {
                if (f.getType() == ExclusivePublication.class) {
                    f.setAccessible(true);
                    return (ExclusivePublication) f.get(a);
                }
            }
        }
    }

    /** Every journalSeq the archive holds, recording after recording, in the order it was recorded. */
    private static List<Long> recorded(final RecordedLogFixture fx) {
        final AeronArchive archive = fx.archive();
        final List<long[]> recs = new ArrayList<>();
        archive.listRecordingsForUri(0, 1_000, "aeron:ipc", STREAM,
                (c, k, recordingId, st, sp, startPosition, stopPosition, i, t, se, m, sid, str, ch, oc, src) ->
                        recs.add(new long[] {recordingId, startPosition, stopPosition}));
        final List<Long> seqs = new ArrayList<>();
        final ShadowReplay replay = new ShadowReplay(fx.aeron(), archive, SystemNanoClock.INSTANCE);
        for (final long[] r : recs) {
            long stop = r[2] == AeronArchive.NULL_POSITION ? archive.getRecordingPosition(r[0]) : r[2];
            if (stop == AeronArchive.NULL_POSITION) {
                stop = archive.getStopPosition(r[0]); // it ended after the listing
            }
            if (stop > r[1]) {
                replay.readAll(r[0], r[1], stop, (buffer, offset, length, h) ->
                        seqs.add(buffer.getLong(offset + 8, ByteOrder.LITTLE_ENDIAN)),
                        System.nanoTime() + TimeUnit.SECONDS.toNanos(20));
            }
        }
        return seqs;
    }

    private static void assertDense(final RecordedLogFixture fx, final long to, final String text) {
        final List<Long> seqs = recorded(fx);
        for (int i = 0; i < to; i++) {
            if (i >= seqs.size() || seqs.get(i) != i + 1) {
                throw new AssertionError(text + ": the archive holds " + seqs.size() + " of " + to + " records, record "
                        + (i + 1) + " is " + (i < seqs.size() ? seqs.get(i) : "missing"));
            }
        }
        assertEquals(text + ": nothing twice", to, seqs.size());
    }

    private static void deposit(final MoneyJournal j, final long seq) {
        j.onDeposit(seq, 1, 0, 5, 5 * seq, 1_000, seq * 64, 0, seq);
    }

    /** A service thread appends {@code records}, some of them added markets; the writer runs until it wrote the last, {@code each} cycle first. */
    private static List<Throwable> underLoad(final MoneyJournal j, final MoneyJournalWriterAgent a, final long records,
                                             final CheckedRunnable each) throws Exception {
        final Thread service = new Thread(() -> {
            for (long seq = 1; seq <= records; seq++) {
                if (seq % 7 == 0) {
                    j.onMarketAdded(seq, 1_000, seq * 64, 4, 3, 0, 4); // another length and type, the same way out
                } else {
                    deposit(j, seq);
                }
            }
        }, "service");
        service.setDaemon(true);
        service.start();
        final List<Throwable> errors = new ArrayList<>();
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
        while (a.lastJournalSeq() < records && errors.size() < 10_000 && System.nanoTime() < deadline) {
            each.run();
            try {
                if (a.doWork() == 0) {
                    Thread.onSpinWait();
                }
            } catch (final RuntimeException e) {
                errors.add(e);
            }
        }
        return errors;
    }

    private interface CheckedRunnable {
        void run() throws Exception;
    }

    @Test(timeout = 90_000)
    public void aPublicationThatClosesUnderLoadLosesNoRecord() throws Exception {
        try (RecordedLogFixture fx = new RecordedLogFixture()) {
            final MoneyJournal j = new MoneyJournal(1 << 16);
            final MoneyJournalWriterAgent a = agent(fx, j, "aeron:ipc?term-length=64k");
            final long records = 30_000;
            final long[] closeAt = {5_000};
            final int[] closed = {0};
            final List<Throwable> errors = underLoad(j, a, records, () -> {
                final ExclusivePublication p = publication(a);
                if (a.lastJournalSeq() >= closeAt[0] && closed[0] < 3 && p != null) {
                    p.close();
                    closed[0]++;
                    closeAt[0] += 8_000;
                }
            });
            a.onClose();
            assertDense(fx, records, "money journal record lost on a closed publication (" + errors.size() + " errors)");
            assertEquals("the writer never throws: " + errors, 0, errors.size());
            assertEquals("the publication closed under load", 3, closed[0]);
            assertTrue("the service thread met a full ring", j.backpressureEvents() > 0);
        }
    }

    /** A publication two terms below its last possible position, again after every reconnect. */
    @Test(timeout = 90_000)
    public void aPublicationAtItsLastPositionLosesNoRecord() throws Exception {
        try (RecordedLogFixture fx = new RecordedLogFixture()) {
            final MoneyJournal j = new MoneyJournal(1 << 16);
            final MoneyJournalWriterAgent a = agent(fx, j,
                    "aeron:ipc?term-length=64k|init-term-id=0|term-id=" + (Integer.MAX_VALUE - 1) + "|term-offset=0");
            final long records = 3_000; // about 1000 fill what is left of one publication
            final List<Throwable> errors = underLoad(j, a, records, () -> { });
            a.onClose();
            assertDense(fx, records, "money journal record lost at the last position (" + errors.size() + " errors)");
            assertEquals("the writer never throws: " + errors, 0, errors.size());
        }
    }

    @Test(timeout = 60_000)
    public void aGracefulCloseDrainsTheRing() throws Exception {
        try (RecordedLogFixture fx = new RecordedLogFixture()) {
            final MoneyJournal j = new MoneyJournal(1 << 20);
            final MoneyJournalWriterAgent a = agent(fx, j, InfrastructureConstants.MONEY_JOURNAL_CHANNEL);
            deposit(j, 1);
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (a.lastJournalSeq() < 1 && System.nanoTime() < deadline) {
                a.doWork();
                Thread.sleep(1);
            }
            for (long seq = 2; seq <= 5_000; seq++) {
                deposit(j, seq);
            }
            a.onClose(); // the runner closes with the ring still holding the records
            assertDense(fx, 5_000, "a graceful close left money records in the ring");
        }
    }

    // ------------------------------------------------------------------ a snapshot after a lost publication

    /**
     * The publication took {@code 2..200} and is lost before the archive confirmed them; the next one goes on with 201.
     * Returns the recording of the lost one.
     */
    private static long loseUnconfirmed(final RecordedLogFixture fx, final MoneyJournal j,
                                        final MoneyJournalWriterAgent a) throws Exception {
        deposit(j, 1);
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (a.unconfirmedBytes() != 0 || a.lastJournalSeq() < 1) {
            assertTrue("the first record is recorded", System.nanoTime() < deadline);
            a.doWork();
        }
        for (long seq = 2; seq <= 200; seq++) {
            deposit(j, seq);
        }
        while (a.lastJournalSeq() < 200) {
            a.doWork();
        }
        final ExclusivePublication lost = publication(a);
        lost.close();
        assertTrue("the last duty cycle offered after it had read the confirmed position", a.unconfirmedBytes() > 0);
        drop(a);
        deposit(j, 201);
        final long recordingId = fx.archive().findLastMatchingRecording(0, "aeron:ipc", STREAM, lost.sessionId());
        while (fx.archive().getStopPosition(recordingId) == AeronArchive.NULL_POSITION) {
            assertTrue("the lost publication's recording stops", System.nanoTime() < deadline);
            Thread.sleep(1);
        }
        return recordingId;
    }

    /**
     * What a duty cycle does when an offer finds the publication closed. A duty cycle would first read the confirmed
     * position once more, and a quick archive has all of it by then: nothing would be lost.
     */
    private static void drop(final MoneyJournalWriterAgent a) throws Exception {
        final Field reason = JournalWriterAgent.class.getDeclaredField("lostReason");
        reason.setAccessible(true);
        reason.set(a, "closed");
        final java.lang.reflect.Method m = JournalWriterAgent.class.getDeclaredMethod("dropPublication");
        m.setAccessible(true);
        m.invoke(a);
    }

    /** The writer runs until the snapshot's wait returned; what it threw, or null. */
    private static Throwable snapshot(final MoneyJournal j, final MoneyJournalWriterAgent a) throws Exception {
        final java.util.concurrent.atomic.AtomicReference<Throwable> left = new java.util.concurrent.atomic.AtomicReference<>();
        final Thread service = new Thread(() -> {
            try {
                j.awaitRecorded(201);
            } catch (final Throwable t) {
                left.set(t);
            }
        }, "service");
        service.setDaemon(true);
        service.start();
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (service.isAlive()) {
            assertTrue("the snapshot's wait ends", System.nanoTime() < deadline);
            a.doWork();
        }
        return left.get();
    }

    @Test(timeout = 60_000)
    public void aSnapshotAfterALostPublicationGoesOnOnceItsRecordingHoldsEverything() throws Exception {
        try (RecordedLogFixture fx = new RecordedLogFixture()) {
            final MoneyJournal j = new MoneyJournal(1 << 20);
            final MoneyJournalWriterAgent a = agent(fx, j, InfrastructureConstants.MONEY_JOURNAL_CHANNEL);
            loseUnconfirmed(fx, j, a);
            assertEquals("the snapshot goes on", null, snapshot(j, a));
            assertDense(fx, 201, "at the moment the snapshot goes on, before the writer closes");
            a.onClose();
        }
    }

    /** The lost publication's recording does not hold what it took (here: it is gone): later records do not hide it. */
    @Test(timeout = 60_000)
    public void aSnapshotAfterALostPublicationWhoseRecordingIsShortEndsTheMember() throws Exception {
        try (RecordedLogFixture fx = new RecordedLogFixture()) {
            final MoneyJournal j = new MoneyJournal(1 << 20);
            final List<String> exits = new java.util.concurrent.CopyOnWriteArrayList<>();
            j.onStuck(exits::add);
            final MoneyJournalWriterAgent a = agent(fx, j, InfrastructureConstants.MONEY_JOURNAL_CHANNEL);
            fx.archive().purgeRecording(loseUnconfirmed(fx, j, a));
            final Throwable left = snapshot(j, a);
            assertTrue("no snapshot: " + left, left instanceof org.agrona.concurrent.AgentTerminationException);
            assertEquals("one exit: " + exits, 1, exits.size());
            assertTrue(exits.get(0), exits.get(0).startsWith("MONEY JOURNAL INCOMPLETE AT A SNAPSHOT"));
            a.onClose();
        }
    }

    /**
     * The archive ended the writer's session while a lost publication's recording is still to be asked for: the session
     * is replaced, and the publication in use goes on in its one recording.
     */
    @Test(timeout = 60_000)
    public void anEndedArchiveSessionIsReplacedWithoutANewRecording() throws Exception {
        try (RecordedLogFixture fx = new RecordedLogFixture()) {
            final MoneyJournal j = new MoneyJournal(1 << 20);
            final MoneyJournalWriterAgent a = agent(fx, j, InfrastructureConstants.MONEY_JOURNAL_CHANNEL);
            try {
                replacesTheSession(fx, j, a);
            } finally {
                a.onClose(); // its client ends the process when the driver goes first
            }
            assertDense(fx, 202, "all of it");
        }
    }

    private static void replacesTheSession(final RecordedLogFixture fx, final MoneyJournal j,
                                           final MoneyJournalWriterAgent a) throws Exception {
        loseUnconfirmed(fx, j, a);
        until(a, () -> publicationOf(a) != null); // the cycle that connects asks nothing yet
        final ExclusivePublication second = publication(a);
        final Field client = JournalWriterAgent.class.getDeclaredField("archive");
        client.setAccessible(true);
        final AeronArchive session = (AeronArchive)client.get(a);
        assertTrue(session.archiveProxy().closeSession(session.controlSessionId()));
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (session.controlResponsePoller().subscription().isConnected()) {
            assertTrue("the archive ends the session", System.nanoTime() < deadline);
            Thread.sleep(1);
        }

        assertEquals("the snapshot goes on", null, snapshot(j, a));
        assertTrue("the same publication", second == publication(a) && !second.isClosed());
        assertTrue("another session", session != client.get(a));
        deposit(j, 202);
        until(a, () -> a.lastJournalSeq() == 202 && a.unconfirmedBytes() == 0);
        assertEquals("no recording but the lost one and the one after it", List.of("1.g77", "201.g77"), names(fx));
    }

    private static ExclusivePublication publicationOf(final MoneyJournalWriterAgent a) {
        try {
            return publication(a);
        } catch (final Exception e) {
            throw new AssertionError(e);
        }
    }

    // ------------------------------------------------------------------ whether the recording is listed

    private static long tail(final RecordedLogFixture fx) {
        return new MoneyJournalTail(fx.aeron(), fx.archive(), SystemNanoClock.INSTANCE).read(TimeUnit.SECONDS.toNanos(20))
                instanceof MoneyJournalTail.Known k ? k.seq() : -1;
    }

    /**
     * The older recording holds 1 to 50 and the member goes on at 20: 50 is the archive's answer until the new recording
     * is there. The writer says so only once it is, each time it opens one.
     */
    @Test(timeout = 90_000)
    public void theRecordingIsCalledListedOnlyOnceTheTailGoesByIt() throws Exception {
        for (int round = 0; round < 12; round++) {
            try (RecordedLogFixture fx = new RecordedLogFixture()) {
                final MoneyJournal before = new MoneyJournal(1 << 20);
                final MoneyJournalWriterAgent older = agent(fx, before, InfrastructureConstants.MONEY_JOURNAL_CHANNEL);
                for (long seq = 1; seq <= 50; seq++) {
                    deposit(before, seq);
                }
                until(older, () -> older.lastJournalSeq() == 50 && older.unconfirmedBytes() == 0);
                assertTrue(before.writerRecording().generation() > 0);
                older.onClose();
                assertTrue("closed", before.writerRecording().generation() <= 0);

                final MoneyJournal j = new MoneyJournal(1 << 20);
                final MoneyJournalWriterAgent a = bare(fx, j);
                a.doWork();
                assertEquals("the state is not loaded", 50, tail(fx));
                assertTrue("not listed before the state is loaded", j.writerRecording().generation() <= 0);
                j.startsAt(20, 77);
                assertTrue("not listed before it is opened", j.writerRecording().generation() <= 0);
                until(a, () -> j.writerRecording().generation() > 0);
                assertEquals("listed: the older one counts below 20", 19, tail(fx));

                final long first = j.writerRecording().generation();
                deposit(j, 20);
                until(a, () -> a.lastJournalSeq() == 20 && a.unconfirmedBytes() == 0);
                publication(a).close();
                drop(a);
                assertTrue("lost while running", j.writerRecording().generation() <= 0);
                until(a, () -> j.writerRecording().generation() > 0);
                assertTrue("another recording, another number", j.writerRecording().generation() != first);
                assertEquals(20, tail(fx));
                a.onClose();
            }
        }
    }

    /** Records the lost publication took are not in the archive: the numbers after them would hide it, so none counts. */
    @Test(timeout = 60_000)
    public void afterMissingRecordsNoRecordingIsCalledListed() throws Exception {
        for (final boolean missing : new boolean[] {false, true}) {
            try (RecordedLogFixture fx = new RecordedLogFixture()) {
                final MoneyJournal j = new MoneyJournal(1 << 20);
                j.onStuck(exit -> { });
                final MoneyJournalWriterAgent a = agent(fx, j, InfrastructureConstants.MONEY_JOURNAL_CHANNEL);
                final long lost = loseUnconfirmed(fx, j, a);
                if (missing) {
                    fx.archive().purgeRecording(lost);
                }
                until(a, () -> a.lastJournalSeq() == 201 && a.unconfirmedBytes() == 0);
                final long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(500);
                while (System.nanoTime() - end < 0) {
                    a.doWork();
                }
                assertEquals("missing " + missing, !missing, j.writerRecording().generation() > 0);
                a.onClose();
            }
        }
    }

    // ------------------------------------------------------------------ the names

    /** {@code <first>.g<genesis>} of every recording, oldest first. */
    private static List<String> names(final RecordedLogFixture fx) {
        final List<String> out = new ArrayList<>();
        JournalRecordings.list(fx.archive(), "aeron:ipc", STREAM).forEach(r -> {
            final JournalRecordings.Name n = JournalRecordings.name(JournalRecordings.MONEY, r.originalChannel());
            out.add(n.firstSeq() + ".g" + n.genesisId());
        });
        return out;
    }

    private static MoneyJournalWriterAgent bare(final RecordedLogFixture fx, final MoneyJournal j) {
        return new MoneyJournalWriterAgent(j, () -> new AeronArchive.Context().aeronDirectoryName(fx.aeronDirectoryName())
                .controlRequestChannel("aeron:ipc").controlResponseChannel("aeron:ipc"),
                InfrastructureConstants.MONEY_JOURNAL_CHANNEL, STREAM);
    }

    private static void until(final MoneyJournalWriterAgent a, final java.util.function.BooleanSupplier done)
            throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!done.getAsBoolean()) {
            assertTrue("in time", System.nanoTime() < deadline);
            a.doWork();
            Thread.sleep(1);
        }
    }

    /** No recording before the state is loaded; then one at once, empty and named; the next one after a loss too. */
    @Test(timeout = 60_000)
    public void everyRecordingSaysWhereItStarts() throws Exception {
        try (RecordedLogFixture fx = new RecordedLogFixture()) {
            final MoneyJournal j = new MoneyJournal(1 << 20);
            j.genesis(() -> 77);
            final MoneyJournalWriterAgent a = bare(fx, j);
            for (int i = 0; i < 20; i++) {
                a.doWork();
            }
            assertEquals("nobody knows the first number yet", List.of(), names(fx));
            j.startsAt(1, 0);
            until(a, j::writerConnected);
            assertEquals(List.of("1.g0"), names(fx));
            assertEquals("empty", List.of(), recorded(fx));

            deposit(j, 1);
            deposit(j, 2);
            until(a, () -> a.lastJournalSeq() == 2);
            publication(a).close();
            deposit(j, 3);
            until(a, () -> a.lastJournalSeq() == 3);
            assertEquals("after the last record the lost one took, with the genesis known since", List.of("1.g0", "3.g77"),
                    names(fx));
            a.onClose();
            assertDense(fx, 3, "all of it");
        }
    }

    @Test(timeout = 60_000)
    public void aRecordThatDoesNotFitTheNameIsNotWrittenAndEndsTheMember() throws Exception {
        try (RecordedLogFixture fx = new RecordedLogFixture()) {
            final MoneyJournal j = new MoneyJournal(1 << 20);
            final List<String> exits = new java.util.concurrent.CopyOnWriteArrayList<>();
            j.onStuck(exits::add);
            j.startsAt(5, 77);
            final MoneyJournalWriterAgent a = bare(fx, j);
            deposit(j, 6);
            until(a, () -> !exits.isEmpty());
            for (int i = 0; i < 20; i++) {
                a.doWork();
            }
            assertEquals("once: " + exits, 1, exits.size());
            assertTrue(exits.get(0), exits.get(0).startsWith("MONEY JOURNAL NUMBER MISMATCH")
                    && exits.get(0).contains("named from 5") && exits.get(0).contains("first record is 6"));
            assertEquals("nothing is written", List.of(), recorded(fx));
            a.onClose();
        }
    }
}
