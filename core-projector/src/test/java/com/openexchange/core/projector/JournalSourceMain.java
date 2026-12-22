// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.openexchange.core.infrastructure.journal.generated.JournalDepositEncoder;
import com.openexchange.core.infrastructure.journal.generated.MessageHeaderEncoder;
import io.aeron.AeronCounters;
import io.aeron.ExclusivePublication;
import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.ArchivingMediaDriver;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.codecs.SourceLocation;
import io.aeron.archive.status.RecordingPos;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.CountersReader;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

/**
 * Test child: a stand-in for the core's money journal. An archiving media driver of its own (the core side) with
 * its control endpoint on UDP {@code localhost:<port>}, recording {@code aeron:ipc} stream 4101 as the core does
 * ({@code InfrastructureConstants.MONEY_JOURNAL_CHANNEL}), publishing dense JournalDeposit records from journalSeq 1,
 * each a pure function of its journalSeq (so a restarted source re-records the same bytes, as a core member's log
 * replay does). Each stdin line {@code publish <n>} appends n more; after each batch it prints
 * {@code [SOURCE] recorded <lastSeq>} once the archive has recorded it. The line {@code replays} prints
 * {@code [SOURCE] replays <n>}: the replay sessions this archive runs (its replay session count counter).
 * Args: {@code <aeronDir> <archiveDir> <controlPort> <initialCount> [fresh|keep] [<clusterDir> <genesisId>]};
 * {@code keep} opens the archive left by a killed source instead of deleting it (a member restart). With a cluster
 * directory and a genesis id the source runs cluster-kit's journal retention thread on its own archive, as a core
 * member does (its settings from the {@code journal.retention.*} properties), and the line {@code start} prints
 * {@code [SOURCE] start <position>}: the recording's start position as the archive has it.
 */
public final class JournalSourceMain {

    private static final String CHANNEL = "aeron:ipc?term-length=64k";

    public static void main(final String[] args) throws Exception {
        final String aeronDir = args[0];
        final File archiveDir = new File(args[1]);
        final String control = "aeron:udp?endpoint=localhost:" + args[2];
        final int initial = Integer.parseInt(args[3]);
        final boolean keep = args.length > 4 && "keep".equals(args[4]);

        try (ArchivingMediaDriver driver = ArchivingMediaDriver.launch(
                new MediaDriver.Context().aeronDirectoryName(aeronDir).threadingMode(ThreadingMode.SHARED)
                        .dirDeleteOnStart(true).dirDeleteOnShutdown(true),
                new Archive.Context().aeronDirectoryName(aeronDir).archiveDir(archiveDir).deleteArchiveOnStart(!keep)
                        .threadingMode(ArchiveThreadingMode.SHARED).controlChannel(control)
                        .replicationChannel("aeron:udp?endpoint=localhost:0").recordingEventsEnabled(false)
                        .segmentFileLength(1024 * 1024));
             AeronArchive archive = AeronArchive.connect(new AeronArchive.Context().aeronDirectoryName(aeronDir)
                     .controlRequestChannel(control).controlResponseChannel("aeron:udp?endpoint=localhost:0"))) {
            archive.startRecording(CHANNEL, ProjectorConfig.MONEY_JOURNAL_STREAM_ID, SourceLocation.LOCAL);
            final ExclusivePublication pub = archive.context().aeron()
                    .addExclusivePublication(CHANNEL, ProjectorConfig.MONEY_JOURNAL_STREAM_ID);
            final CountersReader counters = archive.context().aeron().countersReader();
            int counterId;
            while ((counterId = RecordingPos.findCounterIdBySession(counters, pub.sessionId(),
                    archive.archiveId())) == CountersReader.NULL_COUNTER_ID) {
                Thread.sleep(10);
            }
            final long recordingId = RecordingPos.getRecordingId(counters, counterId);
            System.out.println("[SOURCE] archive at " + control + ", recording " + recordingId);
            if (args.length > 6) {
                // the member purges itself: the kit's thread, its own archive session, the reader files of this dir
                new com.openexchange.cluster.journal.JournalRetentionAgent(new File(args[5]),
                        new AeronArchive.Context().aeronDirectoryName(aeronDir).controlRequestChannel(control)
                                .controlResponseChannel("aeron:udp?endpoint=localhost:0"),
                        com.openexchange.cluster.journal.JournalReaders.ENGINE_CORE, 0, () -> Long.parseLong(args[6]),
                        com.openexchange.cluster.journal.JournalRetention.Settings.fromEnv("money")
                                .releaseForbidden("money", java.util.Set.of("money-projector")),
                        java.util.List.of(new com.openexchange.cluster.journal.JournalProfile("money",
                                ProjectorConfig.MONEY_JOURNAL_STREAM_ID, "aeron:ipc",
                                com.openexchange.core.infrastructure.journal.generated.JournalDepositDecoder.SCHEMA_ID,
                                MessageHeaderEncoder.ENCODED_LENGTH,
                                com.openexchange.cluster.journal.JournalProfile.NO_EPOCH,
                                java.util.Map.of(com.openexchange.core.infrastructure.journal.generated
                                        .JournalDepositDecoder.TEMPLATE_ID, MessageHeaderEncoder.ENCODED_LENGTH
                                        + com.openexchange.core.infrastructure.journal.generated.JournalDepositDecoder
                                        .logPositionEncodingOffset()), 2, 160))).start();
            }
            long seq = 0;
            seq = publish(pub, counters, counterId, seq, initial);
            final BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
            String line;
            while ((line = in.readLine()) != null) {
                if (line.startsWith("publish ")) {
                    seq = publish(pub, counters, counterId, seq, Integer.parseInt(line.substring(8).trim()));
                } else if ("replays".equals(line.trim())) {
                    System.out.println("[SOURCE] replays " + replays(counters));
                } else if ("start".equals(line.trim())) {
                    System.out.println("[SOURCE] start " + archive.getStartPosition(recordingId));
                }
            }
            // stdin closed: keep the source up until the test kills it
            Thread.currentThread().join();
        }
    }

    /**
     * The replay sessions this archive runs now (its replay session count counter): the resource the archive's replay
     * cap counts. A stopped replay leaves it at once; a replay whose subscriber died leaves it when the archive notices
     * its publication lost the connection.
     */
    static int replays(final CountersReader counters) {
        final long[] n = {0};
        counters.forEach((counterId, typeId, keyBuffer, label) -> {
            if (typeId == AeronCounters.ARCHIVE_REPLAY_SESSION_COUNT_TYPE_ID) {
                n[0] += counters.getCounterValue(counterId);
            }
        });
        return (int) n[0];
    }

    private static long publish(final ExclusivePublication pub, final CountersReader counters, final int counterId,
                                final long fromSeq, final int count) throws InterruptedException {
        final UnsafeBuffer buffer = new UnsafeBuffer(new byte[256]);
        final MessageHeaderEncoder header = new MessageHeaderEncoder();
        final JournalDepositEncoder deposit = new JournalDepositEncoder();
        long seq = fromSeq;
        for (int i = 0; i < count; i++) {
            seq++;
            deposit.wrapAndApplyHeader(buffer, 0, header).journalSeq(seq).userId(1000 + seq).assetId(1)
                    .amount(100_000_000L).balanceAfter(100_000_000L * seq).clusterTimeUs(1_700_000_000_000L + seq)
                    .logPosition(4_096L * seq).requestIdHigh(0x5EEDL).requestIdLow(seq);
            final int length = MessageHeaderEncoder.ENCODED_LENGTH + deposit.encodedLength();
            while (pub.offer(buffer, 0, length) < 0) {
                Thread.sleep(1);
            }
        }
        while (counters.getCounterValue(counterId) < pub.position()) {
            Thread.sleep(5);
        }
        System.out.println("[SOURCE] recorded " + seq);
        return seq;
    }

    private JournalSourceMain() {
    }
}
