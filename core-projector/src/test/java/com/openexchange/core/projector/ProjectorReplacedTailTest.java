// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.openexchange.core.infrastructure.archive.JournalRecordings;
import org.junit.After;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/**
 * A member that lost the end of its log writes the numbers from there on again, into a new recording; its older one
 * still holds records that never happened. The projector stores what the newest recording that starts at or below a
 * number says. Real archives, a real Postgres.
 */
public class ProjectorReplacedTailTest {

    private final ProjectorProcesses procs = new ProjectorProcesses();

    @After
    public void cleanUp() throws Exception {
        procs.close();
    }

    /** What the lost end of the log had at {@code seq}: a deposit of a user that is nowhere else. */
    private static byte[] lost(final long seq) {
        return JournalRecords.deposit(seq, 666, 0, 13L, 13L, 1_700_000_000_000L + seq, 4_096L * seq, 9L, seq);
    }

    private static void awaitRows(final InProcessProjector p, final long rows) throws Exception {
        InProcessProjector.await(() -> p.state.halted || p.hasRows(rows), 90_000, () -> "not projected: " + p.state.render());
        assertFalse(p.state.render(), p.state.halted);
    }

    private static void assertNothingLostIsStored(final InProcessProjector p, final long last) throws Exception {
        assertEquals("1|" + last + "|" + last, p.scalar("SELECT MIN(journal_seq) FROM money_journal") + "|"
                + p.scalar("SELECT MAX(journal_seq) FROM money_journal") + "|"
                + p.scalar("SELECT COUNT(DISTINCT journal_seq) FROM money_journal"));
        assertEquals("no record of the lost log", 0L,
                p.scalar("SELECT COUNT(*) FROM money_journal WHERE user_id = 666"));
        assertEquals(0, p.state.payloadConflicts);
    }

    @Test
    public void whatTheLostEndOfTheLogHadIsNeverStored() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource member = new InProcessJournalSource(procs)) {
            member.newRecording().publish(JournalRecords.range(1, 4)).publish(lost(5), lost(6), lost(7), lost(8), lost(9));
            member.newRecording().publish(JournalRecords.range(5, 7)); // shorter than what the older one still holds
            try (InProcessProjector p = new InProcessProjector(procs, "core", List.of(member.endpoint())).start()) {
                awaitRows(p, 7);
                Thread.sleep(500);
                assertNothingLostIsStored(p, 7);
                member.publish(JournalRecords.range(8, 12));
                awaitRows(p, 12);
                assertNothingLostIsStored(p, 12);
            }
        }
    }

    /** The new recording is there and says where it starts before it holds a record. */
    @Test
    public void aQuietRestartedMemberGivesWhatStillHolds() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource member = new InProcessJournalSource(procs)) {
            member.newRecording().publish(JournalRecords.range(1, 4)).publish(lost(5), lost(6));
            member.newRecording();
            try (InProcessProjector p = new InProcessProjector(procs, "core", List.of(member.endpoint())).start()) {
                InProcessProjector.await(() -> p.state.sourceWait.contains("newest one and stopped"), 60_000,
                        () -> "read a member that has not opened its recording: " + p.state.render());
                assertEquals("nobody knows yet which of them hold", 0, p.rows());
                member.newRecording(5);
                awaitRows(p, 4);
                Thread.sleep(500);
                assertNothingLostIsStored(p, 4);
                assertEquals("it is read, and has nothing to write", "", p.state.sourceWait);
                member.publish(JournalRecords.range(5, 6));
                awaitRows(p, 6);
                assertNothingLostIsStored(p, 6);
            }
        }
    }

    /** Retention removes the recording that holds the lost records, after the projector stored what still held of it. */
    @Test
    public void aPurgeInBetweenChangesNothing() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource member = new InProcessJournalSource(procs)) {
            member.newRecording().publish(JournalRecords.range(1, 4)).publish(lost(5), lost(6), lost(7));
            member.newRecording().publish(JournalRecords.range(5, 6)).publish(lost(7), lost(8), lost(9));
            member.newRecording(7);
            try (InProcessProjector p = new InProcessProjector(procs, "core", List.of(member.endpoint())).start()) {
                awaitRows(p, 6);
                assertNothingLostIsStored(p, 6);
            }
            member.purgeOldest();
            member.publish(JournalRecords.range(7, 8));
            try (InProcessProjector p = new InProcessProjector(procs, "core", List.of(member.endpoint())).start()) {
                awaitRows(p, 8);
                Thread.sleep(500);
                assertNothingLostIsStored(p, 8);
            }
        }
    }

    /** One member cannot be read: the projector goes on from the other, and says why. */
    @Test
    public void aRecordingWithoutANameIsNotRead() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource unnamed = new InProcessJournalSource(procs);
             InProcessJournalSource wrong = new InProcessJournalSource(procs);
             InProcessJournalSource member = new InProcessJournalSource(procs)) {
            unnamed.openRecording(InProcessJournalSource.CHANNEL).publish(JournalRecords.range(1, 3)).publish(lost(4));
            wrong.newRecording(2).publish(JournalRecords.range(1, 3)).publish(lost(4));
            member.newRecording().publish(JournalRecords.range(1, 6));
            try (InProcessProjector p = new InProcessProjector(procs, "core", List.of(unnamed.endpoint(), wrong.endpoint()))
                    .start()) {
                InProcessProjector.await(() -> p.state.sourceStalls > 1, 60_000, () -> p.state.render());
                assertEquals(0, p.rows());
                assertTrue(p.state.render(), p.state.render().contains("waits=["));
            }
            try (InProcessProjector p = new InProcessProjector(procs, "core",
                    List.of(unnamed.endpoint(), wrong.endpoint(), member.endpoint())).start()) {
                awaitRows(p, 6);
                assertNothingLostIsStored(p, 6);
                assertEquals(member.endpoint(), p.state.journalSource);
            }
        }
    }

    /** A member of another exchange, or one from before a new genesis: its records are not this history's. */
    @Test
    public void aJournalOfAnotherGenesisIsNotRead() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource other = new InProcessJournalSource(procs);
             InProcessJournalSource member = new InProcessJournalSource(procs)) {
            other.openRecording(JournalRecordings.channel(InProcessJournalSource.CHANNEL, JournalRecordings.MONEY,
                    new JournalRecordings.Name(1, InProcessJournalSource.GENESIS + 1)))
                    .publish(lost(1), lost(2), lost(3));
            member.newRecording().publish(JournalRecords.range(1, 6));
            try (InProcessProjector p = new InProcessProjector(procs, "core", List.of(other.endpoint()))) {
                p.state.genesisId = InProcessJournalSource.GENESIS;
                p.start();
                InProcessProjector.await(() -> p.state.halted || p.hasRows(3) || !p.state.sourceWait.isEmpty(), 60_000,
                        p.state::render);
                assertTrue(p.state.render(), p.state.sourceWait.contains("genesis 78")
                        && p.state.sourceWait.contains("genesis 77"));
                assertEquals(0, p.rows());
                assertFalse(p.state.render(), p.state.halted);
            }
            try (InProcessProjector p = new InProcessProjector(procs, "core",
                    List.of(other.endpoint(), member.endpoint()))) {
                p.state.genesisId = InProcessJournalSource.GENESIS;
                p.start();
                awaitRows(p, 6);
                assertNothingLostIsStored(p, 6);
                assertEquals(member.endpoint(), p.state.journalSource);
            }
        }
    }
}
