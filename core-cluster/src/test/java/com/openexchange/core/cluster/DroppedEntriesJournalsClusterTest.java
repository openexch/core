// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.ArchiveBoot;
import com.openexchange.cluster.ArchiveDurability;
import com.openexchange.cluster.BuildInfo;
import com.openexchange.cluster.shadow.ShadowReplay;
import com.openexchange.core.cluster.OrderJournalRestoreClusterTest.Orders;
import com.openexchange.core.infrastructure.InfrastructureConstants;
import com.openexchange.core.infrastructure.archive.ArchiveJournalSource;
import com.openexchange.core.infrastructure.archive.JournalRecordings;
import com.openexchange.core.infrastructure.journal.MoneyJournal;
import com.openexchange.core.infrastructure.journal.MoneyJournalTail;
import com.openexchange.core.infrastructure.journal.MoneyJournalWriterAgent;
import com.openexchange.core.infrastructure.journal.OrderJournal;
import com.openexchange.core.infrastructure.journal.OrderJournalSettings;
import com.openexchange.core.infrastructure.journal.OrderJournalWriterAgent;
import com.openexchange.core.infrastructure.persistence.CoreArchiveBoot;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.RecordingLog;
import org.agrona.CloseHelper;
import org.agrona.concurrent.Agent;
import org.agrona.concurrent.AgentRunner;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.SystemNanoClock;
import org.junit.Test;

import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * A member held entries that the cluster dropped: its log is cut to the base of the later term, the mark is there, and
 * the start sets the newer snapshot aside. Its two journals still reach above the snapshot it starts from, up to the
 * dropped entries. The replay writes the numbers above that snapshot again; a reader gets each number once, without a
 * gap, with the bytes it had up to the base and only new records above it. One real member with the production boot of
 * its archive, rings and writers.
 */
public class DroppedEntriesJournalsClusterTest {

    /** What the member starts from: its own full image, a stub with an image beside it, a stub and the whole log. */
    private enum From { FULL, EQUAL, WHOLE_LOG }

    /** One of the two journals: its stream, its recordings' names, and where a record has its number. */
    enum Journal {
        MONEY(InfrastructureConstants.MONEY_JOURNAL_STREAM_ID, JournalRecordings.MONEY, MoneyJournalTail.JOURNAL_SEQ_OFFSET),
        ORDER(InfrastructureConstants.ORDER_JOURNAL_STREAM_ID, JournalRecordings.ORDER, 8);

        final int stream;
        final String prefix;
        final int seqOffset;

        Journal(final int stream, final String prefix, final int seqOffset) {
            this.stream = stream;
            this.prefix = prefix;
            this.seqOffset = seqOffset;
        }

        String channel() {
            return this == MONEY ? InfrastructureConstants.MONEY_JOURNAL_CHANNEL : OrderJournalSettings.defaults().channel();
        }

        long seq(final StubStory s) {
            return this == MONEY ? s.m.service.engine().getJournalSeq() : s.m.service.engine().getEventSeq();
        }

        /** What a reader of this running member gets for each number: {@code <recording>:<bytes>}, one entry a copy. */
        TreeMap<Long, List<String>> read(final StubStory s) {
            final AeronArchive archive = s.rig.archive(s.m);
            final TreeMap<Long, List<String>> records = new TreeMap<>();
            final JournalRecordings.Chain chain = JournalRecordings.readable(
                    JournalRecordings.list(archive, "aeron:ipc", stream), prefix);
            if (chain.refused() != null) {
                return records;
            }
            final ShadowReplay replay = new ShadowReplay(s.rig.aeron(s.m), archive, SystemNanoClock.INSTANCE);
            for (final JournalRecordings.Part part : chain.parts()) {
                final long id = part.recording().recordingId();
                final long from = part.recording().startPosition();
                final long to = part.recording().isActive() ? archive.getRecordingPosition(id)
                        : part.recording().stopPosition();
                if (to > from) {
                    replay.readAll(id, from, to, (buffer, offset, length, header) -> {
                        final long seq = buffer.getLong(offset + seqOffset, ByteOrder.LITTLE_ENDIAN);
                        if (seq < part.endSeq()) {
                            final byte[] bytes = new byte[length];
                            buffer.getBytes(offset, bytes);
                            records.computeIfAbsent(seq, k -> new ArrayList<>()).add(id + ":"
                                    + HexFormat.of().formatHex(bytes));
                        }
                    }, System.nanoTime() + 30_000_000_000L);
                }
            }
            return records;
        }

        /** Until a recording after {@code recordingId} holds the state's last record. */
        void awaitRecorded(final StubStory s, final long recordingId) {
            s.rig.await(() -> read(s).getOrDefault(seq(s), List.of()).stream()
                            .anyMatch(record -> Long.parseLong(recording(record)) > recordingId), 60_000,
                    () -> this + ": no recording after " + recordingId + " ever held " + seq(s));
        }

        long newestRecording(final StubStory s) {
            return JournalRecordings.list(s.rig.archive(s.m), "aeron:ipc", stream).stream()
                    .mapToLong(ArchiveJournalSource.Recording::recordingId).max().orElseThrow();
        }
    }

    private static final class Wiring implements AutoCloseable {
        final List<String> refusals = new CopyOnWriteArrayList<>();
        final List<String> boot = new CopyOnWriteArrayList<>();
        final List<AgentRunner> writers = new ArrayList<>();
        CoreArchiveBoot archiveBoot;

        Wiring(final StubStory s) {
            final MoneyJournal[] money = {null};
            final OrderJournal[] orders = {null};
            final OrderJournalSettings settings = OrderJournalSettings.defaults();
            s.m.beforeLaunch = svc -> {
                money[0] = new MoneyJournal(1024 * 1024);
                svc.setMoneyJournal(money[0]);
                orders[0] = new OrderJournal(settings);
                svc.setOrderJournal(orders[0], settings);
                ServiceProbe.swapFailFastIncompatible(svc, () -> refusals.add("78"));
            };
            s.m.afterConfig = m -> {
                CloseHelper.close(archiveBoot);
                archiveBoot = null;
                archiveBoot = CoreArchiveBoot.prepare(m.cfg, ArchiveDurability.fromEnv(), BuildInfo.unknown(), boot::add,
                        null);
            };
            s.m.beforeContainer = m -> {
                writers.clear();
                run(new MoneyJournalWriterAgent(money[0], m.cfg.aeronArchiveContext().clone()::clone,
                        Journal.MONEY.channel(), Journal.MONEY.stream));
                run(new OrderJournalWriterAgent(orders[0], m.cfg.aeronArchiveContext().clone()::clone,
                        Journal.ORDER.channel(), Journal.ORDER.stream, 1_000_000L));
            };
        }

        private void run(final Agent writer) {
            final AgentRunner runner = new AgentRunner(new BackoffIdleStrategy(), Throwable::printStackTrace, null, writer);
            writers.add(runner);
            AgentRunner.startOnThread(runner);
        }

        void stopWriters() {
            CloseHelper.quietCloseAll(writers);
        }

        @Override
        public void close() {
            stopWriters();
            CloseHelper.quietClose(archiveBoot);
        }
    }

    private static long newestSnapshot(final StubStory s) {
        try (RecordingLog recordingLog = new RecordingLog(s.m.clusterDir(), false)) {
            return recordingLog.getLatestSnapshot(ConsensusModule.Configuration.SERVICE_ID).logPosition;
        }
    }

    /** @param cut the first start from the older snapshot was cut off after a few records of each journal */
    private static void theReplayWritesTheSameNumbers(final int port, final From from, final boolean cut) throws Exception {
        try (StubStory s = new StubStory(port, "dropped-journals-" + from + "-" + cut, from == From.FULL ? StubStory.off()
                : StubStory.shadow()); Wiring w = new Wiring(s)) {
            s.start(true);
            s.rig.armMoneyJournal(s.admin);
            final Orders orders = new Orders(s);
            orders.open();
            orders.place(5);
            final long older = s.snapshot();
            final long[] atOlder = {Journal.MONEY.seq(s), Journal.ORDER.seq(s)};
            if (from == From.EQUAL) {
                s.produce(s.log(), older);
            }
            s.deposits(10);
            orders.place(5);
            final long[] positions = s.log().positions();
            final long base = positions[positions.length - 1];
            final long[] atBase = {Journal.MONEY.seq(s), Journal.ORDER.seq(s)};
            s.deposits(15);
            orders.place(5);
            final long dropped = s.snapshot();
            if (from != From.FULL) {
                s.produce(s.log(), dropped);
            }
            final List<TreeMap<Long, List<String>>> before = new ArrayList<>();
            for (final Journal j : Journal.values()) {
                final int i = j.ordinal();
                j.awaitRecorded(s, -1);
                before.add(j.read(s));
                assertTrue(j + " reaches above the base, which is above the older snapshot: " + before.get(i).lastKey() + " > "
                        + atBase[i] + " > " + atOlder[i], before.get(i).lastKey() > atBase[i] && atBase[i] > atOlder[i]);
            }
            w.stopWriters();
            if (cut) {
                for (final Journal j : Journal.values()) {
                    final long first = from == From.WHOLE_LOG ? 1 : atOlder[j.ordinal()] + 1;
                    final List<byte[]> kept = new ArrayList<>();
                    for (long seq = first; seq < first + 3; seq++) {
                        kept.add(bytes(before.get(j.ordinal()).get(seq).get(0)));
                    }
                    MoneyJournalRestoreClusterTest.cutReplay(s, j.channel(), j.stream, j.prefix, new JournalRecordings.Name(
                            first, first == 1 ? 0 : ShadowClusterRig.GENESIS), kept);
                }
            }
            final long[] newest = {Journal.MONEY.newestRecording(s), Journal.ORDER.newestRecording(s)};
            final long term;
            try (RecordingLog recordingLog = new RecordingLog(s.m.clusterDir(), false)) {
                term = recordingLog.findLastTerm().leadershipTermId;
            }
            s.rig.forgetAll();
            s.kill();
            MoneyJournalRestoreClusterTest.cutLog(s.m, base);
            // without the mark the archive's boot takes the cut for a loss
            final ArchiveBoot.Refused refused = assertThrows(ArchiveBoot.Refused.class, s::restart);
            assertTrue(refused.getMessage(), refused.getMessage().contains("LOG_DATA_MISSING"));
            Files.writeString(s.m.clusterDir().toPath().resolve("dropped-entries.mark"), "dropped/1 term=" + term
                    + " applied=" + dropped + " later_term=" + (term + 1) + " base=" + base + "\n");

            s.restart();
            s.rig.await(() -> !w.refusals.isEmpty() || !s.m.halts.isEmpty() || s.pathLine() != null, 120_000,
                    () -> "neither a refusal nor a restore: " + s.rig.errTee.lines);
            assertEquals(s.rig.errTee.lines.toString(), List.of(), w.refusals);
            assertEquals(List.of(), s.m.halts);
            s.awaitReady();
            assertEquals("the newer snapshot is set aside", older, newestSnapshot(s));
            assertTrue(s.pathLine(), s.pathLine().contains("path=" + (from == From.WHOLE_LOG ? "VIRTUAL_GENESIS" : from)));
            for (final Journal j : Journal.values()) {
                assertEquals(j + ": the state is the one at the base", atBase[j.ordinal()], j.seq(s));
                j.awaitRecorded(s, newest[j.ordinal()]);
            }
            s.connect(false);
            orders.connect();
            s.deposits(4);
            orders.place(3);
            for (final Journal j : Journal.values()) {
                final int i = j.ordinal();
                j.awaitRecorded(s, newest[j.ordinal()]);
                final TreeMap<Long, List<String>> after = j.read(s);
                long expected = 1;
                for (final var record : after.entrySet()) {
                    final long seq = record.getKey();
                    assertEquals(j + ": no gap", expected++, seq);
                    assertEquals(j + ": record " + seq + " once", 1, record.getValue().size());
                    final String was = before.get(i).containsKey(seq) ? before.get(i).get(seq).get(0) : null;
                    final String is = record.getValue().get(0);
                    if (seq <= atBase[i]) {
                        assertEquals(j + ": record " + seq, HexFormat.of().formatHex(bytes(was)),
                                HexFormat.of().formatHex(bytes(is)));
                    }
                    assertEquals(j + ": record " + seq + " is written again", seq > atOlder[i] || from == From.WHOLE_LOG,
                            was == null || !recording(was).equals(recording(is)));
                }
                assertEquals(j + ": up to the state", j.seq(s), (long)after.lastKey());
                assertTrue(j + ": new records above the base", after.lastKey() > atBase[i]);
                System.out.println("[dropped journals] " + from + (cut ? " after a cut replay" : "") + " " + j + ": snapshot "
                        + atOlder[i] + ", base " + atBase[i] + ", journal had " + before.get(i).lastKey() + ", now 1.."
                        + after.lastKey() + " each once");
            }
        }
    }

    private static String recording(final String record) {
        return record.substring(0, record.indexOf(':'));
    }

    private static byte[] bytes(final String record) {
        return HexFormat.of().parseHex(record.substring(record.indexOf(':') + 1));
    }

    @Test(timeout = 300_000)
    public void fromAFullImage() throws Exception {
        theReplayWritesTheSameNumbers(28300, From.FULL, false);
    }

    @Test(timeout = 300_000)
    public void fromAFullImageAfterACutReplay() throws Exception {
        theReplayWritesTheSameNumbers(28400, From.FULL, true);
    }

    @Test(timeout = 300_000)
    public void fromAStubAndItsImage() throws Exception {
        theReplayWritesTheSameNumbers(28500, From.EQUAL, false);
    }

    @Test(timeout = 300_000)
    public void fromAStubAndItsImageAfterACutReplay() throws Exception {
        theReplayWritesTheSameNumbers(28600, From.EQUAL, true);
    }

    @Test(timeout = 300_000)
    public void fromTheWholeLog() throws Exception {
        theReplayWritesTheSameNumbers(28800, From.WHOLE_LOG, false);
    }

    @Test(timeout = 300_000)
    public void fromTheWholeLogAfterACutReplay() throws Exception {
        theReplayWritesTheSameNumbers(28900, From.WHOLE_LOG, true);
    }
}
