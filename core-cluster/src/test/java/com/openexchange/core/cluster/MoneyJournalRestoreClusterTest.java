// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.testkit.RecordedLog;
import com.openexchange.core.infrastructure.InfrastructureConstants;
import com.openexchange.core.infrastructure.archive.JournalRecordings;
import com.openexchange.core.infrastructure.journal.MoneyJournal;
import com.openexchange.core.infrastructure.journal.MoneyJournalTail;
import com.openexchange.core.infrastructure.journal.MoneyJournalWriterAgent;
import com.openexchange.core.infrastructure.journal.OrderJournal;
import com.openexchange.core.infrastructure.journal.OrderJournalSettings;
import com.openexchange.core.infrastructure.journal.OrderJournalWriterAgent;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.RecordingLog;
import org.agrona.CloseHelper;
import org.agrona.concurrent.AgentRunner;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.SystemNanoClock;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * The money journal against the state a member restores, in a real single-member core with the production ring and
 * writer. What a power loss at file sync level 0 leaves (a snapshot on the disk, journal records from before it not) is
 * made here with a stopped writer and a snapshot that does not wait for it: those records die with the kill.
 */
public class MoneyJournalRestoreClusterTest {

    /** The production rings and writer agents, rebuilt on every boot; and the exits with 78. */
    static final class Wiring implements AutoCloseable {
        final List<String> refusals = new CopyOnWriteArrayList<>();
        /** Whether the member's Aeron client was open still, each time it ended with 1. */
        final List<Boolean> clientOpen = new CopyOnWriteArrayList<>();
        final MoneyJournal[] journal = new MoneyJournal[1];
        /** Null: the member writes no order journal. */
        private final OrderJournalSettings orderSettings;
        private OrderJournal orders;
        AgentRunner writer;
        private AgentRunner orderWriter;
        /** False: the next starts get no writer of the money journal. */
        boolean runs = true;
        /** False: the next starts have no money journal at all. */
        boolean journals = true;
        /** False: the next starts get no writer of the order journal. */
        boolean ordersRun = true;
        /** What brings the catalog to the disk at the next starts; null: the product's. */
        java.util.concurrent.Callable<Void> catalogForce;

        Wiring(final StubStory s) {
            this(s, false);
        }

        Wiring(final StubStory s, final boolean bothJournals) {
            orderSettings = bothJournals ? OrderJournalSettings.defaults() : null;
            ServiceProbe.snapshotIgnoresJournals(true);
            s.m.beforeLaunch = svc -> {
                if (journals) {
                    journal[0] = new MoneyJournal(1024 * 1024);
                    svc.setMoneyJournal(journal[0]);
                }
                if (orderSettings != null) {
                    orders = new OrderJournal(orderSettings);
                    svc.setOrderJournal(orders, orderSettings);
                }
                ServiceProbe.swapFailFastIncompatible(svc, () -> refusals.add("78"));
                ServiceProbe.swapFailFast(svc, () -> {
                    clientOpen.add(ServiceProbe.clientOpen(svc));
                    s.m.halts.add("failFast at " + System.currentTimeMillis());
                });
                ServiceProbe.catalogForce(svc, catalogForce);
            };
            s.m.beforeContainer = m -> {
                if (runs && journals) {
                    openWriter(m);
                }
                if (orderSettings != null && ordersRun) {
                    orderWriter = new AgentRunner(new BackoffIdleStrategy(), Throwable::printStackTrace, null,
                            new OrderJournalWriterAgent(orders, m.cfg.aeronArchiveContext().clone()::clone,
                                    InfrastructureConstants.ORDER_JOURNAL_STREAM_ID, orderSettings));
                    AgentRunner.startOnThread(orderWriter);
                }
            };
        }

        void openWriter(final ShadowClusterRig.Member m) {
            writer = new AgentRunner(new BackoffIdleStrategy(), Throwable::printStackTrace, null,
                    new MoneyJournalWriterAgent(journal[0], m.cfg.aeronArchiveContext().clone()::clone,
                            InfrastructureConstants.MONEY_JOURNAL_CHANNEL,
                            InfrastructureConstants.MONEY_JOURNAL_STREAM_ID));
            AgentRunner.startOnThread(writer);
        }

        void stopWriter() {
            CloseHelper.quietClose(writer);
            CloseHelper.quietClose(orderWriter);
        }

        @Override
        public void close() {
            stopWriter();
            ServiceProbe.snapshotIgnoresJournals(false);
        }
    }

    static long journalSeq(final StubStory s) {
        return s.m.service.engine().getJournalSeq();
    }

    static MoneyJournalTail.Result tail(final StubStory s) {
        return new MoneyJournalTail(s.rig.aeron(s.m), s.rig.archive(s.m), SystemNanoClock.INSTANCE)
                .read(TimeUnit.SECONDS.toNanos(20));
    }

    static void awaitRecorded(final StubStory s) {
        s.rig.await(() -> tail(s) instanceof MoneyJournalTail.Known k && k.seq() == journalSeq(s), 60_000,
                () -> "the archive never held journalSeq " + journalSeq(s) + ": " + tail(s));
    }

    /** The member is ready before its archive shows the writer's recording as running. */
    private static void awaitActive(final StubStory s) {
        s.rig.await(() -> tail(s) instanceof MoneyJournalTail.Known k && k.active() > 0, 60_000,
                () -> "no money journal recording runs: " + tail(s));
    }

    /** Every number in this member's money journal. */
    private static TreeSet<Long> numbers(final StubStory s) {
        final AeronArchive archive = s.rig.archive(s.m);
        final List<long[]> recordings = new ArrayList<>();
        archive.listRecordingsForUri(0, 1_000, "aeron:ipc", InfrastructureConstants.MONEY_JOURNAL_STREAM_ID,
                (c, k, recordingId, st, sp, startPosition, stopPosition, i, t, se, m, sid, str, ch, oc, src) ->
                        recordings.add(new long[] {recordingId, startPosition, stopPosition}));
        final TreeSet<Long> numbers = new TreeSet<>();
        final com.openexchange.cluster.shadow.ShadowReplay replay = new com.openexchange.cluster.shadow.ShadowReplay(
                s.rig.aeron(s.m), archive, SystemNanoClock.INSTANCE);
        for (final long[] r : recordings) {
            final long stop = r[2] == AeronArchive.NULL_POSITION ? archive.getRecordingPosition(r[0]) : r[2];
            if (stop > r[1]) {
                replay.readAll(r[0], r[1], stop, (buffer, offset, length, h) -> numbers.add(
                        buffer.getLong(offset + MoneyJournalTail.JOURNAL_SEQ_OFFSET, java.nio.ByteOrder.LITTLE_ENDIAN)),
                        System.nanoTime() + 30_000_000_000L);
            }
        }
        return numbers;
    }

    static void start(final StubStory s) throws InterruptedException {
        s.start(true);
        s.rig.armMoneyJournal(s.admin);
        s.deposits(50);
    }

    /** The member lost (D, S]: it stops with 78 and says what to do, and what it says heals it. */
    private static void aHoleIsRefused(final int port) throws Exception {
        try (StubStory s = new StubStory(port, "money-journal-hole", StubStory.off()); Wiring w = new Wiring(s)) {
            start(s);
            awaitRecorded(s);
            final long d = journalSeq(s);
            w.stopWriter();
            s.deposits(20);
            final long restored = journalSeq(s);
            assertTrue(restored > d);
            s.snapshot();
            s.rig.forgetAll();
            s.kill();
            s.restart();
            s.rig.await(() -> !w.refusals.isEmpty() || !s.rig.tee.all("path=FULL").isEmpty(),
                    120_000, () -> "neither a refusal nor a restore: " + s.rig.errTee.lines);
            assertEquals("the member that lost (" + d + ", " + restored + "] does not run", List.of("78"), w.refusals);
            assertEquals("not the exit that is restarted", List.of(), s.m.halts);
            final String line = StubStory.line(s.rig.errTee.lines, "FATAL MONEY JOURNAL HOLE");
            assertNotNull("it says why", line);
            assertTrue(line, line.contains("(" + d + ", " + restored + "]") && line.contains("What to do")
                    && line.contains("possible here") && line.contains("replays the whole log"));

            // the first way of the message: the log still reaches back
            w.stopWriter();
            s.kill();
            try (RecordingLog recordingLog = new RecordingLog(s.m.clusterDir(), false)) {
                assertTrue(recordingLog.invalidateLatestSnapshot());
            }
            w.refusals.clear();
            s.restart();
            s.awaitReady();
            assertEquals(List.of(), w.refusals);
            awaitRecorded(s);
            final TreeSet<Long> numbers = numbers(s);
            assertEquals("every record is there again", restored, (long) numbers.size());
            assertEquals(1L, (long) numbers.first());
            assertEquals(restored, (long) numbers.last());
        }
    }

    @Test(timeout = 300_000)
    public void aFullImageAboveTheMoneyJournalIsRefusedAndTheOlderStateHealsIt() throws Exception {
        aHoleIsRefused(30100);
    }

    @Test(timeout = 300_000)
    public void anEqualShadowAboveTheMoneyJournalGivesWayToTheLog() throws Exception {
        try (StubStory s = new StubStory(30200, "money-journal-hole-equal", StubStory.shadow()); Wiring w = new Wiring(s)) {
            start(s);
            awaitRecorded(s);
            w.stopWriter();
            s.deposits(20);
            final long restored = journalSeq(s);
            final long pCm = s.snapshot();
            s.produce(s.log(), pCm);
            s.rig.forgetAll();
            s.kill();
            s.restart();
            s.awaitReady();
            assertEquals(List.of(), w.refusals);
            assertTrue(s.pathLine(), s.pathLine().contains("path=VIRTUAL_GENESIS"));
            awaitRecorded(s);
            assertEquals("every record", restored, (long) numbers(s).size());
        }
    }

    /** A record as a reader gets it, and where it ends in its recording. */
    record Read(long recordingId, long endPosition, String bytes) {
    }

    /** What a reader of this running member gets for each number; more than one entry: it would get it twice. */
    static java.util.TreeMap<Long, List<Read>> records(final StubStory s) {
        return records(s.rig, s.m);
    }

    static java.util.TreeMap<Long, List<Read>> records(final ShadowClusterRig rig, final ShadowClusterRig.Member m) {
        final AeronArchive archive = rig.archive(m);
        final JournalRecordings.Chain chain = JournalRecordings.readable(JournalRecordings.list(archive, "aeron:ipc",
                InfrastructureConstants.MONEY_JOURNAL_STREAM_ID), JournalRecordings.MONEY);
        assertEquals(null, chain.refused());
        final java.util.TreeMap<Long, List<Read>> records = new java.util.TreeMap<>();
        final com.openexchange.cluster.shadow.ShadowReplay replay = new com.openexchange.cluster.shadow.ShadowReplay(
                rig.aeron(m), archive, SystemNanoClock.INSTANCE);
        for (final JournalRecordings.Part part : chain.parts()) {
            final long id = part.recording().recordingId();
            final long from = part.recording().startPosition();
            final long to = part.recording().isActive() ? archive.getRecordingPosition(id)
                    : part.recording().stopPosition();
            if (to > from) {
                replay.readAll(id, from, to, (buffer, offset, length, header) -> {
                    final long seq = buffer.getLong(offset + MoneyJournalTail.JOURNAL_SEQ_OFFSET,
                            java.nio.ByteOrder.LITTLE_ENDIAN);
                    if (seq < part.endSeq()) {
                        final byte[] bytes = new byte[length];
                        buffer.getBytes(offset, bytes);
                        records.computeIfAbsent(seq, k -> new ArrayList<>()).add(new Read(id, header.position(),
                                java.util.HexFormat.of().formatHex(bytes)));
                    }
                }, System.nanoTime() + 30_000_000_000L);
            }
        }
        return records;
    }

    /**
     * An image at 100, a snapshot at 150, a journal that a power loss left at 120. The restore replays the log from the
     * image (or from its start), before the member runs, and that replay writes the journal too: 101 to 150 (or all)
     * are there again with the bytes they had, and a reader gets each number once.
     */
    private static void theReplayWritesTheJournal(final int port, final boolean image) throws Exception {
        try (StubStory s = new StubStory(port, "journal-replay-writes-" + image, StubStory.shadow());
             Wiring w = new Wiring(s)) {
            start(s);
            s.deposits(50);
            final long atImage = journalSeq(s);
            if (image) {
                final var log = s.log();
                s.produce(log, log.positions()[log.positions().length - 1]);
            }
            s.deposits(20);
            final long kept = journalSeq(s);
            s.deposits(30);
            final long atSnapshot = journalSeq(s);
            awaitRecorded(s);
            final java.util.TreeMap<Long, List<Read>> before = records(s);
            assertEquals(atSnapshot, before.size());
            w.stopWriter();
            final Read last = before.get(kept).get(0);
            s.rig.await(() -> s.rig.archive(s.m).getStopPosition(last.recordingId()) != AeronArchive.NULL_POSITION, 20_000,
                    () -> "the journal's recording never stopped");
            s.rig.archive(s.m).truncateRecording(last.recordingId(), last.endPosition());
            assertEquals("the power loss left it there", kept, ((MoneyJournalTail.Known) tail(s)).seq());
            s.snapshot();
            s.rig.forgetAll();
            s.kill();
            s.restart();
            s.awaitReady();
            assertEquals(List.of(), w.refusals);
            assertTrue(s.pathLine(), s.pathLine().contains(image ? "path=TAIL" : "path=VIRTUAL_GENESIS"));
            awaitRecorded(s);
            final java.util.TreeMap<Long, List<Read>> after = records(s);
            assertEquals("every number", before.keySet(), after.keySet());
            for (final long seq : after.keySet()) {
                assertEquals("record " + seq + " once", 1, after.get(seq).size());
                assertEquals("record " + seq, before.get(seq).get(0).bytes(), after.get(seq).get(0).bytes());
                assertEquals("record " + seq + (image ? " is written again above " + atImage : " is written again"),
                        !image || seq > atImage, after.get(seq).get(0).recordingId() != last.recordingId());
            }
            System.out.println("[replay writes] " + s.pathLine().split(" P_s")[0] + ": image " + (image ? atImage : 0)
                    + ", journal left at " + kept + ", snapshot " + atSnapshot + ": every number once, equal bytes");
        }
    }

    @Test(timeout = 300_000)
    public void theReplayFromAnOlderImageWritesTheJournalAgain() throws Exception {
        theReplayWritesTheJournal(27400, true);
    }

    @Test(timeout = 300_000)
    public void theReplayOfTheWholeLogWritesTheJournalAgain() throws Exception {
        theReplayWritesTheJournal(27500, false);
    }

    /** What a log replay leaves that was cut off after {@code kept} records: its own recording, named from its start. */
    static void cutReplay(final StubStory s, final String channel, final int stream, final String prefix,
                          final JournalRecordings.Name name, final List<byte[]> kept) {
        final AeronArchive archive = s.rig.archive(s.m);
        final io.aeron.ExclusivePublication journal = archive.addRecordedExclusivePublication(
                JournalRecordings.channel(channel, prefix, name), stream);
        s.rig.await(journal::isConnected, 20_000, () -> "the recording never began");
        for (final byte[] record : kept) {
            s.rig.await(() -> journal.offer(new org.agrona.concurrent.UnsafeBuffer(record)) > 0, 20_000,
                    () -> "a record was not taken");
        }
        final var recordings = JournalRecordings.list(archive, "aeron:ipc", stream);
        final long id = recordings.get(recordings.size() - 1).recordingId();
        s.rig.await(() -> archive.getRecordingPosition(id) == journal.position(), 20_000, () -> "not recorded");
        archive.stopRecording(journal);
        journal.close();
        s.rig.await(() -> archive.getStopPosition(id) != AeronArchive.NULL_POSITION, 20_000, () -> "never stopped");
    }

    /**
     * A start replayed the log and was cut off; the next one finds an image at the snapshot. The replay is taken again and
     * every record is there. {@code olderImage}: the cut one went from that image, else from the start of the log.
     */
    private static void aCutReplayIsTakenAgain(final int port, final int kept, final boolean olderImage) throws Exception {
        try (StubStory s = new StubStory(port, "journal-cut-replay-" + kept + "-" + olderImage, StubStory.shadow());
             Wiring w = new Wiring(s)) {
            start(s);
            final long from = olderImage ? journalSeq(s) + 1 : 1;
            if (olderImage) {
                final var log = s.log();
                s.produce(log, log.positions()[log.positions().length - 1]);
            }
            s.deposits(50);
            awaitRecorded(s);
            final long restored = journalSeq(s);
            final java.util.TreeMap<Long, List<Read>> before = records(s);
            w.stopWriter();
            final long pCm = s.snapshot();
            s.produce(s.log(), pCm);
            final List<byte[]> records = new ArrayList<>();
            for (long seq = from; seq < from + kept; seq++) {
                records.add(java.util.HexFormat.of().parseHex(before.get(seq).get(0).bytes()));
            }
            cutReplay(s, InfrastructureConstants.MONEY_JOURNAL_CHANNEL, InfrastructureConstants.MONEY_JOURNAL_STREAM_ID,
                    JournalRecordings.MONEY, new JournalRecordings.Name(from, olderImage ? ShadowClusterRig.GENESIS : 0),
                    records);
            s.rig.forgetAll();
            s.kill();
            s.restart();
            s.rig.await(() -> !w.refusals.isEmpty() || s.pathLine() != null, 120_000,
                    () -> "neither a refusal nor a restore: " + s.rig.errTee.lines);
            assertEquals("the log holds everything: no operator is needed", List.of(), w.refusals);
            assertTrue(s.pathLine(), s.pathLine().contains(olderImage ? "path=TAIL" : "path=VIRTUAL_GENESIS"));
            s.awaitReady();
            awaitRecorded(s);
            final java.util.TreeMap<Long, List<Read>> after = records(s);
            assertEquals("every number to " + restored, before.keySet(), after.keySet());
            for (final long seq : after.keySet()) {
                assertEquals("record " + seq + " once", 1, after.get(seq).size());
                assertEquals("record " + seq, before.get(seq).get(0).bytes(), after.get(seq).get(0).bytes());
            }
        }
    }

    @Test(timeout = 300_000)
    public void aReplayOfTheWholeLogThatWroteNothingIsTakenAgain() throws Exception {
        aCutReplayIsTakenAgain(27600, 0, false);
    }

    @Test(timeout = 300_000)
    public void aReplayOfTheWholeLogThatWroteTenRecordsIsTakenAgain() throws Exception {
        aCutReplayIsTakenAgain(27700, 10, false);
    }

    @Test(timeout = 300_000)
    public void aReplayFromAnImageThatWroteNothingIsTakenAgain() throws Exception {
        aCutReplayIsTakenAgain(27800, 0, true);
    }

    /** The same with a log that no longer starts at 0: nothing writes the records again, and the member says so. */
    @Test(timeout = 300_000)
    public void aCutReplayWithoutTheLogIsRefused() throws Exception {
        try (StubStory s = new StubStory(27900, "journal-cut-replay-no-log", StubStory.shadow()); Wiring w = new Wiring(s)) {
            start(s);
            s.deposits(900);
            awaitRecorded(s);
            final long restored = journalSeq(s);
            w.stopWriter();
            final long p = s.snapshot();
            s.produce(s.log(), p);
            cutReplay(s, InfrastructureConstants.MONEY_JOURNAL_CHANNEL, InfrastructureConstants.MONEY_JOURNAL_STREAM_ID,
                    JournalRecordings.MONEY, new JournalRecordings.Name(1, 0), List.of());
            assertTrue(s.rig.purgeLogTo(s.m, p / StubStory.SEGMENT * StubStory.SEGMENT) > 0);
            s.rig.forgetAll();
            s.kill();
            s.restart();
            s.rig.await(() -> !w.refusals.isEmpty() || s.pathLine() != null, 120_000,
                    () -> "neither a refusal nor a restore: " + s.rig.errTee.lines);
            assertEquals("not a member that never wrote a journal", List.of("78"), w.refusals);
            final String line = StubStory.line(s.rig.errTee.lines, "FATAL MONEY JOURNAL HOLE");
            assertTrue(line, line.contains("(0, " + restored + "]") && line.contains("empty") && line.contains("Reseed"));
        }
    }

    /** {@code <first>-<last it may speak for>} of the recordings a reader of this running member uses. */
    private static String readable(final StubStory s) {
        final JournalRecordings.Chain chain = JournalRecordings.readable(JournalRecordings.list(s.rig.archive(s.m),
                "aeron:ipc", InfrastructureConstants.MONEY_JOURNAL_STREAM_ID), JournalRecordings.MONEY);
        if (chain.refused() != null) {
            return chain.refused();
        }
        final StringBuilder b = new StringBuilder();
        for (final JournalRecordings.Part p : chain.parts()) {
            b.append(p.name().firstSeq()).append('-').append(p.endSeq() == JournalRecordings.NO_END ? "" : p.endSeq() - 1)
                    .append(p.name().genesisId() == 0 ? " " : "g ");
        }
        return b.toString().trim();
    }

    private static void awaitReadable(final StubStory s, final String expected) {
        s.rig.await(() -> expected.equals(readable(s)), 60_000, () -> "not " + expected + ": " + readable(s));
    }

    /** A restart opens a recording at once and says where it starts, with a snapshot and without one, quiet or not. */
    @Test(timeout = 300_000)
    public void aQuietRestartedMemberSaysWhereItsNewRecordingStarts() throws Exception {
        try (StubStory s = new StubStory(30700, "money-journal-names", StubStory.off()); Wiring w = new Wiring(s)) {
            start(s);
            awaitRecorded(s);
            final long d = journalSeq(s);
            assertEquals("a member that starts from nothing", "1-", readable(s));
            s.snapshot();
            for (int restart = 0; restart < 2; restart++) {
                w.stopWriter();
                s.rig.forgetAll();
                s.kill();
                s.restart();
                s.awaitReady();
                awaitReadable(s, "1-" + d + " " + (d + 1) + "-g");
                awaitActive(s);
                assertEquals("nothing was written since", new MoneyJournalTail.Known(d, 1, 1), tail(s));
            }
            s.connect(false);
            s.rig.passStartCheck(s.m); // it came from its own disk, and no projector answers
            s.deposits(20);
            awaitRecorded(s);
            final TreeSet<Long> numbers = numbers(s);
            assertEquals(d + 20, (long) numbers.last());
            assertEquals("dense", d + 20, (long) numbers.size());

            // back to the start of the log: every record is written again, and only those count
            w.stopWriter();
            s.rig.forgetAll();
            s.kill();
            try (RecordingLog recordingLog = new RecordingLog(s.m.clusterDir(), false)) {
                assertTrue(recordingLog.invalidateLatestSnapshot());
            }
            s.restart();
            s.awaitReady();
            awaitReadable(s, "1-");
            awaitRecorded(s);
            assertEquals(List.of(), w.refusals);
        }
    }

    /** Three members that all lost (50, 70], as one power loss of the server they share does. */
    static final class Three implements AutoCloseable {
        final ShadowClusterRig rig;
        final List<List<String>> refusals = new ArrayList<>();
        final AgentRunner[] writers = new AgentRunner[3];
        final ShadowClusterRig.Client admin;
        final long held;
        final long restored;
        String accept;

        Three(final int port, final boolean olderSnapshot) throws InterruptedException {
            this(port, olderSnapshot, true);
        }

        /** @param hole the journals end at the older snapshot; false: they are complete */
        Three(final int port, final boolean olderSnapshot, final boolean hole) throws InterruptedException {
            rig = new ShadowClusterRig(port, "money-journal-three", 3, "64k", StubStory.SEGMENT);
            ServiceProbe.snapshotIgnoresJournals(true);
            for (final ShadowClusterRig.Member m : rig.members) {
                m.settings = StubStory.off();
                final List<String> refused = new CopyOnWriteArrayList<>();
                refusals.add(refused);
                final MoneyJournal[] journal = new MoneyJournal[1];
                m.beforeLaunch = svc -> {
                    journal[0] = new MoneyJournal(1024 * 1024);
                    svc.setMoneyJournal(journal[0]);
                    ServiceProbe.acceptMoneyJournalHole(svc, accept);
                    ServiceProbe.swapFailFastIncompatible(svc, () -> refused.add("78"));
                };
                m.beforeContainer = member -> {
                    writers[m.id] = new AgentRunner(new BackoffIdleStrategy(), Throwable::printStackTrace, null,
                            new MoneyJournalWriterAgent(journal[0], member.cfg.aeronArchiveContext().clone()::clone,
                                    InfrastructureConstants.MONEY_JOURNAL_CHANNEL,
                                    InfrastructureConstants.MONEY_JOURNAL_STREAM_ID));
                    AgentRunner.startOnThread(writers[m.id]);
                };
            }
            rig.bootAll();
            final ShadowClusterRig.Member leader = rig.awaitLeader(null);
            admin = rig.connect(com.openexchange.core.infrastructure.generated.SessionClass.ADMIN, leader);
            rig.adopt(admin);
            rig.armMoneyJournal(admin);
            deposits(50);
            held = allRecorded();
            if (olderSnapshot) {
                rig.snapshotAll();
            }
            if (hole) {
                for (final AgentRunner writer : writers) {
                    CloseHelper.quietClose(writer);
                }
            }
            deposits(20);
            restored = seq(leader);
            rig.snapshotAll();
        }

        /** Passes an open start check first: a leader that came from its own disk waits for a projector. */
        void deposits(final int n) throws InterruptedException {
            final ShadowClusterRig.Member leader = rig.awaitLeader(null);
            rig.passStartCheck(leader);
            rig.connect(com.openexchange.core.infrastructure.generated.SessionClass.TOOL, leader).deposits(n);
        }

        static long seq(final ShadowClusterRig.Member m) {
            return m.service.engine().getJournalSeq();
        }

        long allRecorded() {
            final long seq = seq(rig.awaitLeader(null));
            for (final ShadowClusterRig.Member m : rig.members) {
                rig.await(() -> new MoneyJournalTail(rig.aeron(m), rig.archive(m), SystemNanoClock.INSTANCE)
                        .read(TimeUnit.SECONDS.toNanos(20)) instanceof MoneyJournalTail.Known k && k.seq() == seq, 60_000,
                        () -> "member " + m.id + " never recorded " + seq);
            }
            return seq;
        }

        void stop() {
            rig.forgetAll();
            for (final ShadowClusterRig.Member m : rig.members) {
                CloseHelper.quietClose(writers[m.id]);
                rig.kill(m);
            }
        }

        void start(final String setting) {
            accept = setting;
            refusals.forEach(List::clear);
            rig.tee.clear();
            rig.errTee.clear();
            rig.members.forEach(rig::restart);
        }

        /** Every member stops with 78; the line of each. */
        void allRefuse(final String fragment) {
            rig.await(() -> refusals.stream().allMatch(r -> r.contains("78"))
                            && rig.errTee.lines.stream().filter(l -> l.startsWith("FATAL MONEY JOURNAL HOLE")).count() >= 3,
                    120_000, () -> "not refused: " + refusals + " " + rig.errTee.lines);
            for (final String line : rig.errTee.lines) {
                assertTrue(line, !line.startsWith("FATAL MONEY JOURNAL HOLE") || line.contains(fragment));
            }
        }

        void allRun(final long holeRecords) {
            for (final ShadowClusterRig.Member m : rig.members) {
                rig.awaitReady(m, 120_000);
                assertEquals("member " + m.id, holeRecords, ServiceProbe.moneyJournalHoleRecords(m.service));
            }
            assertTrue(refusals.toString(), refusals.stream().allMatch(List::isEmpty));
        }

        MoneyJournalTail.Holes holes(final ShadowClusterRig.Member m) {
            return new MoneyJournalTail(rig.aeron(m), rig.archive(m), SystemNanoClock.INSTANCE)
                    .holes(TimeUnit.SECONDS.toNanos(20));
        }

        @Override
        public void close() {
            for (final AgentRunner writer : writers) {
                CloseHelper.quietClose(writer);
            }
            rig.close();
            ServiceProbe.snapshotIgnoresJournals(false);
        }
    }

    /** The way that loses nothing: every member goes back to its older snapshot and writes the records again. */
    @Test(timeout = 400_000)
    public void aHoleOnAllThreeMembersIsHealedByTheOlderSnapshot() throws Exception {
        try (Three c = new Three(30500, true)) {
            c.stop();
            c.start(null);
            c.allRefuse("possible here: its log is [0, ");
            assertNotNull(StubStory.line(c.rig.errTee.lines, "older snapshots at ["));
            c.stop();
            for (final ShadowClusterRig.Member m : c.rig.members) {
                try (RecordingLog recordingLog = new RecordingLog(m.clusterDir(), false)) {
                    assertTrue(recordingLog.invalidateLatestSnapshot());
                }
            }
            c.start(null);
            c.allRun(0);
            assertEquals(c.restored, c.allRecorded());
            for (final ShadowClusterRig.Member m : c.rig.members) {
                assertEquals(new MoneyJournalTail.Holes(1, c.restored, List.of()), c.holes(m));
            }
            c.rig.snapshotAll();
            c.stop();
            c.start((c.held + 1) + "-" + c.restored);
            c.allRefuse("NOT FOUND"); // a setting left behind names a hole that is healed
        }
    }

    /** The last way: the exact hole is accepted, said at every start, and nothing else is. */
    @Test(timeout = 400_000)
    public void aHoleOnAllThreeMembersRunsOnlyWhenItIsNamed() throws Exception {
        try (Three c = new Three(30600, false)) {
            final MoneyJournalTail.Range hole = new MoneyJournalTail.Range(c.held + 1, c.restored);
            c.stop();
            c.start(c.held + "-" + c.restored);
            c.allRefuse("MONEY_JOURNAL_ACCEPT_HOLE=" + hole + " on this member");
            c.stop();
            c.start(hole.toString());
            c.allRun(hole.count());
            assertNotNull(StubStory.line(c.rig.errTee.lines, hole + " are missing (" + hole.count() + "), accepted"));
            c.deposits(10);
            final long newest = c.allRecorded();
            assertEquals(c.restored + 10, newest);
            for (final ShadowClusterRig.Member m : c.rig.members) {
                assertEquals(new MoneyJournalTail.Holes(1, newest, List.of(hole)), c.holes(m));
            }
            // it lies in the middle now, below another snapshot: said with the setting and without it
            c.rig.snapshotAll();
            for (final String setting : new String[] {hole.toString(), null}) {
                c.stop();
                c.start(setting);
                c.allRun(hole.count());
                assertNotNull(StubStory.line(c.rig.errTee.lines, hole + " are missing (" + hole.count() + "), "
                        + (setting == null ? "not named" : "accepted")));
            }
        }
    }

    /** The newest frame of the log so far, with an image of the state behind it. */
    private static long imageNow(final StubStory s) {
        final RecordedLog log = s.log();
        final long p = log.positions()[log.positions().length - 1];
        s.produce(log, p);
        return p;
    }

    private static void killAndRestart(final StubStory s, final Wiring w, final String... faults) {
        s.rig.forgetAll();
        w.stopWriter();
        s.kill();
        s.restart(faults);
    }

    /** The member came up over {@code path} and its journal holds every record of the log again. */
    private static void isWhole(final StubStory s, final Wiring w, final String path, final long last) {
        s.awaitReady();
        assertEquals(List.of(), w.refusals);
        assertTrue(String.valueOf(s.pathLine()), String.valueOf(s.pathLine()).contains("path=" + path + " "));
        awaitRecorded(s);
        final TreeSet<Long> numbers = numbers(s);
        assertEquals(last, journalSeq(s));
        assertEquals("every record is there", last, (long) numbers.size());
        assertEquals(1L, (long) numbers.first());
        assertEquals(last, (long) numbers.last());
    }

    private static void isRefused(final StubStory s, final Wiring w, final String path, final long held, final long state) {
        s.rig.await(() -> !w.refusals.isEmpty() || s.pathLine() != null, 120_000,
                () -> "neither a refusal nor a restore: " + s.rig.errTee.lines);
        assertEquals("the member that lost (" + held + ", " + state + "] does not run", List.of("78"), w.refusals);
        assertEquals("not the exit that is restarted", List.of(), s.m.halts);
        final String line = StubStory.line(s.rig.errTee.lines, "FATAL MONEY JOURNAL HOLE");
        assertTrue(line, line.contains("(shadow " + path + ")") && line.contains("(" + held + ", " + state + "]"));
    }

    /** An older image and the log behind it: what is missing above the image is written by the replay. */
    @Test(timeout = 300_000)
    public void aTailWritesTheRecordsAboveItsImageAgain() throws Exception {
        try (StubStory s = new StubStory(27600, "money-journal-tail", StubStory.shadow()); Wiring w = new Wiring(s)) {
            start(s);
            imageNow(s);
            s.deposits(20);
            awaitRecorded(s);
            w.stopWriter();
            s.deposits(30);
            final long last = journalSeq(s);
            s.snapshot();
            killAndRestart(s, w);
            isWhole(s, w, "TAIL", last);
        }
    }

    /** What is missing below the image is not: the whole log is replayed instead, which writes it again. */
    @Test(timeout = 300_000)
    public void aTailOverAnImageAboveTheJournalGivesWayToTheWholeLog() throws Exception {
        try (StubStory s = new StubStory(28100, "money-journal-tail-whole", StubStory.shadow());
             Wiring w = new Wiring(s)) {
            start(s);
            awaitRecorded(s);
            w.stopWriter();
            s.deposits(20);
            imageNow(s);
            s.deposits(10);
            final long last = journalSeq(s);
            s.snapshot();
            killAndRestart(s, w);
            isWhole(s, w, "VIRTUAL_GENESIS", last);
        }
    }

    /** Without the start of the log nobody writes the records again that the state counts. */
    @Test(timeout = 300_000)
    public void aTailOverAnImageAboveTheJournalIsRefused() throws Exception {
        try (StubStory s = new StubStory(27700, "money-journal-tail-hole", StubStory.shadow());
             Wiring w = new Wiring(s)) {
            start(s);
            s.deposits(900);
            awaitRecorded(s);
            final long held = journalSeq(s);
            w.stopWriter();
            s.deposits(20);
            final long image = journalSeq(s);
            final long p = imageNow(s);
            s.deposits(10);
            s.snapshot();
            assertTrue(s.rig.purgeLogTo(s.m, p / StubStory.SEGMENT * StubStory.SEGMENT) > 0);
            killAndRestart(s, w);
            isRefused(s, w, "TAIL", held, image);
        }
    }

    @Test(timeout = 300_000)
    public void theWholeLogWritesEveryRecordAgain() throws Exception {
        try (StubStory s = new StubStory(27800, "money-journal-genesis", StubStory.shadow());
             Wiring w = new Wiring(s)) {
            start(s);
            awaitRecorded(s);
            w.stopWriter();
            s.deposits(30);
            final long last = journalSeq(s);
            s.snapshot();
            killAndRestart(s, w);
            isWhole(s, w, "VIRTUAL_GENESIS", last);
        }
    }

    /**
     * An image above the snapshot, and a journal that ends between the two. The rule of the skip refuses it and the log
     * writes the records again; with that rule off the comparison after the restore is what stops the member.
     */
    @Test(timeout = 300_000)
    public void aSkipOverAHoleIsNeverRun() throws Exception {
        try (StubStory s = new StubStory(27900, "money-journal-skip", StubStory.shadow()); Wiring w = new Wiring(s)) {
            start(s);
            s.snapshot();
            s.deposits(20);
            awaitRecorded(s);
            final long held = journalSeq(s);
            w.stopWriter();
            s.deposits(30);
            final long image = journalSeq(s);
            imageNow(s);
            killAndRestart(s, w, "skipSafeOff");
            isRefused(s, w, "SKIP", held, image);

            w.refusals.clear();
            killAndRestart(s, w);
            isWhole(s, w, "VIRTUAL_GENESIS", image);
        }
    }

    /** No record at all, as a member seeded with another one's snapshot: it runs, and its journal starts at S+1. */
    @Test(timeout = 300_000)
    public void aMemberThatNeverJournaledRunsAndStartsAboveTheImage() throws Exception {
        neverJournaled(30300, false);
    }

    @Test(timeout = 300_000)
    public void aMemberThatNeverJournaledRunsAndStartsAboveAShadow() throws Exception {
        neverJournaled(30900, true);
    }

    private static void neverJournaled(final int port, final boolean equalShadow) throws Exception {
        try (StubStory s = new StubStory(port, "money-journal-none-" + equalShadow,
                equalShadow ? StubStory.shadow() : StubStory.off()); Wiring w = new Wiring(s)) {
            w.journals = false; // with one, a member whose writer opens no recording ends in its start
            start(s);
            final long restored = journalSeq(s);
            assertTrue("the state counts its records", restored > 0);
            final long p = s.snapshot();
            if (equalShadow) {
                s.produce(s.log(), p);
            }
            s.rig.forgetAll();
            s.kill();
            w.journals = true;
            s.restart();
            s.awaitReady();
            assertEquals(List.of(), w.refusals);
            assertNotNull(StubStory.line(s.rig.errTee.lines, "money journal on this member starts at " + (restored + 1)));
            s.connect(false);
            s.rig.passStartCheck(s.m); // it came from its own disk, and no projector answers
            s.deposits(5);
            awaitRecorded(s);
            assertEquals(restored + 1, (long) numbers(s).first());
            assertEquals(5, numbers(s).size());
        }
    }

    /** The ordinary restart: the records after the snapshot are written twice, none is missing, nothing is refused. */
    @Test(timeout = 300_000)
    public void aCompleteJournalIsNeverRefused() throws Exception {
        completeJournal(30400, false);
    }

    @Test(timeout = 300_000)
    public void aCompleteJournalIsNeverRefusedOverAShadow() throws Exception {
        completeJournal(31000, true);
    }

    private static void completeJournal(final int port, final boolean equalShadow) throws Exception {
        try (StubStory s = new StubStory(port, "money-journal-complete-" + equalShadow,
                equalShadow ? StubStory.shadow() : StubStory.off()); Wiring w = new Wiring(s)) {
            start(s);
            awaitRecorded(s);
            final long p = s.snapshot();
            if (equalShadow) {
                s.produce(s.log(), p);
            }
            s.deposits(20);
            awaitRecorded(s);
            final long last = journalSeq(s);
            s.rig.forgetAll();
            w.stopWriter();
            s.kill();
            s.restart();
            s.awaitReady();
            assertEquals(List.of(), w.refusals);
            assertNotNull(StubStory.line(s.rig.tee.lines, "[money journal] after the "
                    + (equalShadow ? "shadow EQUAL" : "full image") + " restore"));
            assertEquals(last, numbers(s).size());
        }
    }

    // ------------------------------------------------------------------ a state above the member's own log

    /** The member's log ends at {@code position} now, as when it lost what came after. */
    static void cutLog(final ShadowClusterRig.Member m, final long position) {
        cutLog(m.clusterDir(), m.archiveDir(), m.driverDir + "-cut", StubStory.SEGMENT, position);
    }

    static void cutLog(final java.io.File clusterDir, final java.io.File archiveDir, final String dir, final int segment,
                       final long position) {
        final long recordingId;
        try (RecordingLog recordingLog = new RecordingLog(clusterDir, false)) {
            recordingId = recordingLog.findLastTermRecordingId();
        }
        try (io.aeron.archive.ArchivingMediaDriver driver = io.aeron.archive.ArchivingMediaDriver.launch(
                new io.aeron.driver.MediaDriver.Context().aeronDirectoryName(dir)
                        .threadingMode(io.aeron.driver.ThreadingMode.SHARED).dirDeleteOnStart(true)
                        .dirDeleteOnShutdown(true),
                new io.aeron.archive.Archive.Context().aeronDirectoryName(dir).archiveDir(archiveDir)
                        .segmentFileLength(segment).controlChannelEnabled(false).recordingEventsEnabled(false)
                        .archiveClientContext(new AeronArchive.Context().controlResponseChannel("aeron:ipc"))
                        .replicationChannel("aeron:udp?endpoint=localhost:0")
                        .threadingMode(io.aeron.archive.ArchiveThreadingMode.SHARED));
             AeronArchive archive = AeronArchive.connect(new AeronArchive.Context().aeronDirectoryName(dir)
                     .controlRequestChannel("aeron:ipc").controlResponseChannel("aeron:ipc"))) {
            final long end = archive.getStopPosition(recordingId);
            assertTrue(position + " < " + end, position < end);
            archive.truncateRecording(recordingId, position);
            assertEquals(position, archive.getStopPosition(recordingId));
        }
    }

    static long logEnd(final StubStory s) {
        final long[] positions = s.log().positions();
        return positions[positions.length - 1];
    }

    /** How far the member's journal reaches against the state's last record. */
    private enum Head { BELOW, AT, ABOVE }

    /**
     * The log lost what follows {@code end}; the snapshot above it and the journal are there. With one member nobody else
     * holds a newer log, so the older snapshot is a true way back.
     */
    private static void aSnapshotAboveTheLog(final int port, final Head head) throws Exception {
        try (StubStory s = new StubStory(port, "journal-beyond-log-" + head, StubStory.off()); Wiring w = new Wiring(s)) {
            start(s);
            awaitRecorded(s);
            final long older = s.snapshot();
            final long held = journalSeq(s);
            final long end = logEnd(s);
            s.deposits(10);
            awaitRecorded(s);
            if (head == Head.BELOW) {
                w.stopWriter();
            }
            s.deposits(10);
            final long restored = journalSeq(s);
            final long p = s.snapshot();
            if (head == Head.ABOVE) {
                s.deposits(10);
            }
            if (head != Head.BELOW) {
                awaitRecorded(s);
            }
            final long journal = head == Head.BELOW ? restored - 10 : journalSeq(s);
            s.rig.forgetAll();
            w.stopWriter();
            s.kill();
            cutLog(s.m, end);
            s.restart();
            s.rig.await(() -> !w.refusals.isEmpty() || !s.rig.tee.all("path=FULL").isEmpty(), 120_000,
                    () -> "neither a refusal nor a restore: " + s.rig.errTee.lines);
            assertEquals(List.of("78"), w.refusals);
            assertEquals("not the exit that is restarted", List.of(), s.m.halts);
            final String line = StubStory.line(s.rig.errTee.lines, "FATAL JOURNAL OF ANOTHER HISTORY");
            assertNotNull("it says why", line);
            for (final String part : List.of("log position " + p, "ends at " + end, s.m.archiveDir().getPath(),
                    "money journal's records " + (held + 1) + " to " + Math.min(journal, restored),
                    "possible here (at [" + older + "])", "Reseed")) {
                assertTrue(part + ": " + line, line.contains(part));
            }

            // the first way: the records are written again, into a recording that replaces the ones from the lost log
            w.stopWriter();
            s.kill();
            try (RecordingLog recordingLog = new RecordingLog(s.m.clusterDir(), false)) {
                assertTrue(recordingLog.invalidateLatestSnapshot());
            }
            w.refusals.clear();
            s.restart();
            s.awaitReady();
            assertEquals(List.of(), w.refusals);
            s.connect(false);
            s.rig.passStartCheck(s.m); // it came from its own disk, and no projector answers
            s.deposits(3);
            awaitRecorded(s);
            assertEquals(held + 3, journalSeq(s));
            awaitReadable(s, "1-" + held + " " + (held + 1) + "-g");
        }
    }

    @Test(timeout = 300_000)
    public void aJournalFromAboveTheLogThatReachesTheSnapshotIsRefused() throws Exception {
        aSnapshotAboveTheLog(30800, Head.AT);
    }

    @Test(timeout = 300_000)
    public void aJournalFromAboveTheLogThatGoesPastTheSnapshotIsRefused() throws Exception {
        aSnapshotAboveTheLog(30900, Head.ABOVE);
    }

    @Test(timeout = 300_000)
    public void aJournalFromAboveTheLogThatEndsBelowTheSnapshotIsRefused() throws Exception {
        aSnapshotAboveTheLog(31000, Head.BELOW);
    }

    /** What Aeron does with a snapshot above the log when the journals are not asked: whether a setting could let it run. */
    @Test(timeout = 300_000)
    public void controlAMemberWhoseLogEndsBelowItsSnapshotDoesNotRunAnyway() throws Exception {
        ServiceProbe.journalsBeyondLogAccepted(true);
        try (StubStory s = new StubStory(31100, "journal-beyond-log-off", StubStory.off()); Wiring w = new Wiring(s)) {
            start(s);
            awaitRecorded(s);
            final long end = logEnd(s);
            s.deposits(20);
            awaitRecorded(s);
            s.snapshot();
            s.rig.forgetAll();
            w.stopWriter();
            s.kill();
            cutLog(s.m, end);
            s.restart();
            s.rig.await(() -> StubStory.line(s.rig.errTee.lines, "Cluster log must be contiguous") != null, 60_000,
                    () -> "Aeron joined the log below the state: ready " + ServiceProbe.ready(s.m.service) + " halts "
                            + s.m.halts + " " + s.rig.errTee.lines);
            assertTrue("not ready", !ServiceProbe.ready(s.m.service));
        } finally {
            ServiceProbe.journalsBeyondLogAccepted(false);
        }
    }

    /**
     * Shadow mode, a newer shadow above the member's own log, whose number the journal of the lost log reaches.
     *
     * @param accepted the control: the SKIP is taken, and what the lost log wrote stays in the journal for good
     */
    private static void aShadowAboveTheLog(final int port, final boolean accepted) throws Exception {
        ServiceProbe.journalsBeyondLogAccepted(accepted);
        try (StubStory s = new StubStory(port, "journal-beyond-log-skip-" + accepted, StubStory.shadow());
             Wiring w = new Wiring(s)) {
            start(s);
            final long q = logEnd(s);
            s.produce(s.log(), q);
            s.deposits(10);
            s.snapshot();
            final long held = journalSeq(s);
            final long end = logEnd(s);
            s.deposits(20);
            awaitRecorded(s);
            final long above = logEnd(s);
            s.produce(s.log(), above);
            s.rig.forgetAll();
            w.stopWriter();
            s.kill();
            cutLog(s.m, end);
            s.restart();
            s.awaitReady();
            assertEquals(List.of(), w.refusals);
            if (accepted) {
                assertTrue(s.pathLine(), s.pathLine().contains("restored path=SKIP P_s=" + above + " "));
                awaitActive(s);
                assertEquals("the lost log's records count", new MoneyJournalTail.Known(held + 20, 1, 1), tail(s));
                return;
            }
            assertTrue(s.pathLine(), s.pathLine().contains("restored path=TAIL P_s=" + q + " "));
            assertEquals(1, s.counter("core_skip_refused_by_journals_total"));
            assertNotNull(StubStory.line(s.rig.tee.lines, "money journal's records " + (held + 1) + " to " + (held + 20)));
            s.connect(false);
            s.rig.passStartCheck(s.m); // it came from its own disk, and no projector answers
            s.deposits(3);
            awaitRecorded(s);
            assertEquals(held + 3, journalSeq(s));
            assertTrue(readable(s), readable(s).matches("1-[0-9]+ [0-9]+-g"));
            assertEquals(new MoneyJournalTail.Holes(1, held + 3, List.of()), new MoneyJournalTail(s.rig.aeron(s.m),
                    s.rig.archive(s.m), SystemNanoClock.INSTANCE).holes(TimeUnit.SECONDS.toNanos(20)));
        } finally {
            ServiceProbe.journalsBeyondLogAccepted(false);
        }
    }

    @Test(timeout = 300_000)
    public void aShadowAboveTheLogIsLeftForTheMembersOwnLog() throws Exception {
        aShadowAboveTheLog(31200, false);
    }

    @Test(timeout = 300_000)
    public void controlAShadowAboveTheLogWouldKeepTheRecordsOfTheLostLog() throws Exception {
        aShadowAboveTheLog(31300, true);
    }

    /** No older image and a log that no longer starts at 0: nothing writes the records again. */
    @Test(timeout = 300_000)
    public void aShadowAboveTheLogIsRefusedWhenItIsTheOnlyState() throws Exception {
        try (StubStory s = new StubStory(31400, "journal-beyond-log-only", StubStory.shadow()); Wiring w = new Wiring(s)) {
            start(s);
            s.deposits(900); // past the first log segment
            final long cm = s.snapshot();
            final long held = journalSeq(s);
            final long end = logEnd(s);
            s.deposits(20);
            awaitRecorded(s);
            final RecordedLog log = s.log(); // read once: a tick of the leader can follow at any time
            s.produce(log, log.positions()[log.positions().length - 1]);
            assertTrue(s.rig.purgeLogTo(s.m, cm / StubStory.SEGMENT * StubStory.SEGMENT) > 0);
            s.rig.forgetAll();
            w.stopWriter();
            s.kill();
            cutLog(s.m, end);
            s.restart();
            s.rig.await(() -> !w.refusals.isEmpty() || !s.m.halts.isEmpty() || s.pathLine() != null, 120_000,
                    () -> "neither a refusal nor a restore: " + s.rig.errTee.lines);
            assertEquals(List.of("78"), w.refusals);
            assertEquals(List.of(), s.m.halts);
            assertNotNull(StubStory.line(s.rig.errTee.lines, "money journal's records " + (held + 1) + " to "
                    + (held + 20)));
        }
    }

    /**
     * The log lost its end and the member went on from there with other entries, up to a shadow whose number the journal
     * of the lost entries reaches. Its own writer opened its recording and recorded none of the new records. The next
     * start must not take that shadow over its journal: a reader would get the lost entries' records under the new
     * numbers. A writer that opened nothing: {@link JournalStartClusterTest}.
     *
     * @param purged the log below the snapshot and the older shadow are gone, so no other path is left
     */
    private static void aJournalOfLostEntriesUnderANewerShadow(final int port, final boolean purged) throws Exception {
        try (StubStory s = new StubStory(port, "journal-lost-entries-" + purged, StubStory.shadow());
             Wiring w = new Wiring(s)) {
            start(s);
            s.deposits(900); // past the first log segment
            final RecordedLog first = s.log();
            final var older = s.produce(first, first.positions()[first.positions().length - 1]);
            s.deposits(3);
            final long cm = s.snapshot();
            final long held = journalSeq(s);
            final long end = logEnd(s);
            s.deposits(30);
            awaitRecorded(s);
            final java.util.TreeMap<Long, List<Read>> lost = records(s);
            assertEquals(held + 30, (long) lost.lastKey());
            s.rig.forgetAll();
            w.stopWriter();
            s.kill();
            cutLog(s.m, end);

            s.restart();
            s.awaitReady();
            assertEquals(List.of(), w.refusals);
            assertEquals(held, journalSeq(s));
            assertEquals(held, ((MoneyJournalTail.Known) tail(s)).seq());
            w.stopWriter();
            s.connect(false);
            s.rig.passStartCheck(s.m);
            s.deposits(1);
            s.deposits(11); // another user for every number than in the lost entries
            assertEquals(held + 12, journalSeq(s));
            final RecordedLog log = s.log();
            final long above = log.positions()[log.positions().length - 1];
            s.produce(log, above);
            System.out.println("[lost entries] purged=" + purged + ": state at the log's end " + held
                    + ", lost up to " + lost.lastKey() + ", shadow at " + (held + 12) + ", tail " + tail(s));
            if (purged) {
                assertTrue(s.rig.purgeLogTo(s.m, cm / StubStory.SEGMENT * StubStory.SEGMENT) > 0);
                s.rig.archive(s.m).purgeRecording(older.recordingId());
            }
            s.rig.forgetAll();
            s.kill();

            s.restart();
            s.rig.await(() -> !w.refusals.isEmpty() || !s.m.halts.isEmpty() || s.pathLine() != null, 120_000,
                    () -> "neither a refusal nor a restore: " + s.rig.errTee.lines);
            System.out.println("[lost entries] purged=" + purged + ": next start " + s.pathLine()
                    + " refusals " + w.refusals + " halts " + s.m.halts + " " + StubStory.line(s.rig.errTee.lines, "FATAL"));
            if (s.pathLine() != null) {
                s.awaitReady();
                awaitRecorded(s);
                final java.util.TreeMap<Long, List<Read>> now = records(s);
                final List<Long> wrong = new ArrayList<>();
                for (long seq = held + 1; seq <= held + 12; seq++) {
                    if (now.containsKey(seq) && now.get(seq).get(0).bytes().equals(lost.get(seq).get(0).bytes())) {
                        wrong.add(seq);
                    }
                }
                assertEquals("numbers a reader gets with the lost entries' records (" + s.pathLine() + ")", List.of(), wrong);
                assertTrue(s.pathLine(), !purged && s.pathLine().contains("path=TAIL"));
                assertEquals("each number once, no gap", journalSeq(s), (long) now.size());
                return;
            }
            assertTrue("a start with no way back stops: " + s.rig.errTee.lines, purged);
            assertNotNull("it says why: " + s.rig.errTee.lines, StubStory.line(s.rig.errTee.lines, "FATAL"));
        }
    }

    @Test(timeout = 300_000)
    public void aJournalOfLostEntriesIsLeftForTheLogWhenTheNewRecordingIsListed() throws Exception {
        aJournalOfLostEntriesUnderANewerShadow(29500, false);
    }

    @Test(timeout = 300_000)
    public void aJournalOfLostEntriesIsRefusedWhenTheNewRecordingIsListedAndTheLogIsGone() throws Exception {
        aJournalOfLostEntriesUnderANewerShadow(29600, true);
    }

    /**
     * One member, a power loss: the snapshot is below the end of the log, the journal some records past it. The member
     * starts by itself; the records past the log's end are replaced by what it writes now.
     */
    private static void aJournalPastTheLogsEnd(final int port, final boolean shadow) throws Exception {
        try (StubStory s = new StubStory(port, "journal-past-log-" + shadow, shadow ? StubStory.shadow() : StubStory.off());
             Wiring w = new Wiring(s)) {
            start(s);
            final long p = s.snapshot();
            if (shadow) {
                s.produce(s.log(), p);
            }
            s.deposits(10);
            final long kept = journalSeq(s);
            final long end = logEnd(s);
            s.deposits(15);
            awaitRecorded(s);
            final long past = journalSeq(s);
            assertTrue("snapshot " + p + " < log end " + end, p < end && kept < past);
            s.rig.forgetAll();
            w.stopWriter();
            s.kill();
            cutLog(s.m, end);
            s.restart();
            s.awaitReady();
            assertEquals(List.of(), w.refusals);
            assertEquals(List.of(), s.m.halts);
            s.connect(false);
            s.rig.passStartCheck(s.m); // it came from its own disk, and no projector answers
            s.deposits(4);
            awaitRecorded(s);
            assertEquals("what the log kept, and the new ones", kept + 4, journalSeq(s));
            assertEquals("the records past the log's end count no more", new MoneyJournalTail.Holes(1, kept + 4, List.of()),
                    new MoneyJournalTail(s.rig.aeron(s.m), s.rig.archive(s.m), SystemNanoClock.INSTANCE)
                            .holes(TimeUnit.SECONDS.toNanos(20)));
        }
    }

    @Test(timeout = 300_000)
    public void aJournalPastTheLogsEndStartsByItselfWithFullImages() throws Exception {
        aJournalPastTheLogsEnd(31700, false);
    }

    @Test(timeout = 300_000)
    public void aJournalPastTheLogsEndStartsByItselfInShadowMode() throws Exception {
        aJournalPastTheLogsEnd(29900, true);
    }

    /** The newest valid snapshot's position. */
    static long newestSnapshot(final ShadowClusterRig.Member m) {
        try (RecordingLog recordingLog = new RecordingLog(m.clusterDir(), false)) {
            return recordingLog.getLatestSnapshot(0).logPosition;
        }
    }

    /**
     * One of three members lost its log's end: with the two others up, the older snapshot brings it back with the leader's
     * records. When all three lost it, none starts, and nothing is written.
     */
    @Test(timeout = 400_000)
    public void aMemberOfThreeWhoseLogEndsBelowItsSnapshotIsRefusedAndHealed() throws Exception {
        try (Three c = new Three(31600, true, false)) {
            c.allRecorded();
            final ShadowClusterRig.Member m = c.rig.followerOtherThan(c.rig.awaitLeader(null), null);
            c.rig.forgetAll();
            CloseHelper.quietClose(c.writers[m.id]);
            c.rig.kill(m);
            final long older;
            try (RecordingLog recordingLog = new RecordingLog(m.clusterDir(), false)) {
                older = recordingLog.entries().stream().filter(e -> e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT)
                        .mapToLong(e -> e.logPosition).min().orElseThrow();
            }
            cutLog(m, older);
            c.rig.restart(m);
            c.rig.await(() -> c.refusals.get(m.id).contains("78"), 120_000, () -> "not refused: " + c.rig.errTee.lines);
            assertNotNull(StubStory.line(c.rig.errTee.lines, "possible here (at [" + older + "])"));

            CloseHelper.quietClose(c.writers[m.id]);
            c.rig.kill(m);
            try (RecordingLog recordingLog = new RecordingLog(m.clusterDir(), false)) {
                assertTrue(recordingLog.invalidateLatestSnapshot());
            }
            assertEquals(older, newestSnapshot(m));
            c.refusals.get(m.id).clear();
            c.rig.restart(m);
            c.rig.awaitReady(m, 120_000);
            c.deposits(30);
            final long all = c.allRecorded();
            assertEquals(c.restored + 30, all);
            assertEquals(List.of(), c.refusals.get(m.id));
            final var want = MoneyJournalReplicationClusterTest.journal(c.rig, c.rig.awaitLeader(null));
            final var got = MoneyJournalReplicationClusterTest.journal(c.rig, m);
            assertEquals(all, got.size());
            got.forEach((seq, bytes) -> assertTrue("record " + seq, java.util.Arrays.equals(want.get(seq), bytes)));

            c.rig.snapshotAll();
            c.stop();
            for (final ShadowClusterRig.Member each : c.rig.members) {
                cutLog(each, older);
            }
            c.start(null);
            c.rig.await(() -> c.refusals.stream().allMatch(r -> r.contains("78")), 120_000,
                    () -> "not refused: " + c.refusals + " " + c.rig.errTee.lines);
            assertTrue("none runs", c.rig.members.stream().noneMatch(each -> ServiceProbe.ready(each.service)));
        }
    }

    /** Killed, far behind, and caught up from a leader that has snapshots above this member's log: never refused. */
    @Test(timeout = 400_000)
    public void aMemberThatIsFarBehindIsNeverRefused() throws Exception {
        try (Three c = new Three(31500, true)) {
            c.stop();
            c.start((c.held + 1) + "-" + c.restored); // Three lost these: here only the way to three running members
            c.allRun(c.restored - c.held);
            final ShadowClusterRig.Member behind = c.rig.followerOtherThan(c.rig.awaitLeader(null), null);
            for (int round = 0; round < 2; round++) {
                CloseHelper.quietClose(c.writers[behind.id]);
                c.rig.forgetAll();
                c.rig.kill(behind);
                c.deposits(300);
                c.rig.restart(behind);
                c.rig.awaitReady(behind, 120_000);
                c.rig.await(() -> Three.seq(behind) == Three.seq(c.rig.awaitLeader(null)), 60_000, "caught up");
            }
            assertEquals(List.of(), c.refusals.get(behind.id));
            c.allRecorded();
        }
    }
}
