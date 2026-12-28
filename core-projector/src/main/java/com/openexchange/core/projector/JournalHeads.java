// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.openexchange.core.infrastructure.archive.ArchiveJournalSource;
import com.openexchange.core.infrastructure.archive.JournalRecordings;
import com.openexchange.core.infrastructure.journal.generated.JournalDepositDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalMarketAddedDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalOpeningBalanceDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalSettleDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalWithdrawDecoder;
import com.openexchange.core.infrastructure.journal.generated.MessageHeaderDecoder;
import io.aeron.Subscription;
import org.agrona.DirectBuffer;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Where the unbroken end of each member's money journal begins, read from the member's archive. A recording's name says
 * where it started, not what retention left of it, so the records are read. A recording that retention cut leaves a
 * hole between its first record and the older recording before it: what the older one still holds is then of no use to
 * a history that has to be without a gap.
 */
final class JournalHeads {

    /** A member that delivers nothing for this long did not answer. */
    private static final long SILENCE_MS = 15_000;

    /**
     * What one member holds.
     *
     * @param firstSeq    the record from which on it holds every one, 0 when its journal holds none
     * @param firstTimeUs that record's cluster time, or the next one's that has a time; 0 when none has
     */
    record Head(String endpoint, long firstSeq, long firstTimeUs) {
    }

    /** A member that cannot be asked, or whose journal cannot be read: nothing is known about what it holds. */
    static final class Unread extends RuntimeException {
        Unread(final String endpoint, final String why, final Throwable cause) {
            super("the money journal of " + endpoint + " could not be read: " + why, cause);
        }
    }

    private long firstSeq;
    private long firstTimeUs;
    private boolean partBegun;
    private boolean partOver;
    private String refused;

    private JournalHeads() {
    }

    /** Every configured member's head, in the configured order. Throws {@link Unread} on the first one that has none to tell. */
    static List<Head> read(final ProjectorConfig config, final long genesisId, final String aeronDirectoryName) {
        final List<Head> out = new ArrayList<>();
        for (final String configured : config.journalArchiveEndpoints) {
            final String endpoint = configured.trim();
            try (ArchiveJournalSource source = ArchiveJournalSource.connectFirstHealthy(List.of(endpoint),
                    config.archiveControlStreamId, ProjectorConfig.MONEY_JOURNAL_STREAM_ID,
                    ProjectorConfig.MONEY_JOURNAL_CHANNEL, ProjectorConfig.REPLAY_STREAM_ID, aeronDirectoryName,
                    config.localHost, null, null, config.archiveReader)) {
                out.add(new JournalHeads().head(source, endpoint, genesisId));
            } catch (final Unread e) {
                throw e;
            } catch (final RuntimeException e) {
                throw new Unread(endpoint, String.valueOf(e.getMessage()), e);
            }
        }
        return List.copyOf(out);
    }

    private Head head(final ArchiveJournalSource source, final String endpoint, final long genesisId) {
        final JournalRecordings.Chain chain = JournalRecordings.readable(source.recordings(), JournalRecordings.MONEY,
                genesisId);
        if (chain.refused() != null) {
            throw new Unread(endpoint, chain.refused(), null);
        }
        for (final JournalRecordings.Part part : chain.parts()) {
            final ArchiveJournalSource.Recording recording = part.recording();
            final long recorded = recording.isActive() ? source.recordingPosition(recording.recordingId())
                    : recording.stopPosition();
            if (recorded < 0) {
                throw new Unread(endpoint, "recording " + recording.recordingId() + " stopped while it was read", null);
            }
            if (recorded == recording.startPosition()) {
                continue; // empty
            }
            partBegun = false;
            partOver = false;
            read(source, endpoint, part, recorded);
        }
        return new Head(endpoint, firstSeq, firstTimeUs);
    }

    private void read(final ArchiveJournalSource source, final String endpoint, final JournalRecordings.Part part,
                      final long recorded) {
        long lastProgressNs = System.nanoTime();
        try (Subscription replay = source.openReplay(part.recording())) {
            while (!partOver && !(partBegun && firstTimeUs > 0)) {
                final int fragments = source.poll(replay, (buffer, offset, length, header) ->
                        onRecord(buffer, offset, length, part), 32);
                if (refused != null) {
                    throw new Unread(endpoint, refused, null);
                }
                if (fragments > 0) {
                    lastProgressNs = System.nanoTime();
                    continue;
                }
                if (replay.imageCount() > 0 && replay.imageAtIndex(0).position() >= recorded) {
                    return; // everything recorded when this began
                }
                if (System.nanoTime() - lastProgressNs > TimeUnit.MILLISECONDS.toNanos(SILENCE_MS)) {
                    throw new Unread(endpoint, "recording " + part.recording().recordingId() + " delivered nothing for "
                            + SILENCE_MS + " ms", null);
                }
                Thread.onSpinWait();
            }
        }
    }

    private void onRecord(final DirectBuffer buffer, final int offset, final int length,
                          final JournalRecordings.Part part) {
        if (partOver || refused != null || partBegun && firstTimeUs > 0) {
            return;
        }
        final MessageHeaderDecoder header = new MessageHeaderDecoder();
        final int h = MessageHeaderDecoder.ENCODED_LENGTH;
        if (length < h) {
            refused = "a fragment of " + length + " bytes";
            return;
        }
        header.wrap(buffer, offset);
        final int template = header.templateId();
        if (header.schemaId() != JournalDepositDecoder.SCHEMA_ID || header.version() < ProjectorAgent.OLDEST_JOURNAL_VERSION
                || header.version() > ProjectorAgent.JOURNAL_VERSION || template < 1
                || template >= ProjectorAgent.BLOCK_LENGTHS.length
                || header.blockLength() != ProjectorAgent.BLOCK_LENGTHS[template]
                || length != h + ProjectorAgent.BLOCK_LENGTHS[template]) {
            refused = "a record of schema " + header.schemaId() + " version " + header.version() + " template " + template
                    + " with " + length + " bytes, which this build does not read";
            return;
        }
        final long seq;
        final long timeUs;
        switch (template) {
            case JournalOpeningBalanceDecoder.TEMPLATE_ID -> {
                seq = new JournalOpeningBalanceDecoder().wrapAndApplyHeader(buffer, offset, header).journalSeq();
                timeUs = 0; // it carries none
            }
            case JournalDepositDecoder.TEMPLATE_ID -> {
                final JournalDepositDecoder d = new JournalDepositDecoder().wrapAndApplyHeader(buffer, offset, header);
                seq = d.journalSeq();
                timeUs = d.clusterTimeUs();
            }
            case JournalWithdrawDecoder.TEMPLATE_ID -> {
                final JournalWithdrawDecoder d = new JournalWithdrawDecoder().wrapAndApplyHeader(buffer, offset, header);
                seq = d.journalSeq();
                timeUs = d.clusterTimeUs();
            }
            case JournalSettleDecoder.TEMPLATE_ID -> {
                final JournalSettleDecoder d = new JournalSettleDecoder().wrapAndApplyHeader(buffer, offset, header);
                seq = d.journalSeq();
                timeUs = d.clusterTimeUs();
            }
            default -> {
                final JournalMarketAddedDecoder d =
                        new JournalMarketAddedDecoder().wrapAndApplyHeader(buffer, offset, header);
                seq = d.journalSeq();
                timeUs = d.clusterTimeUs();
            }
        }
        if (seq >= part.endSeq()) {
            partOver = true; // the member's next recording speaks for it
            return;
        }
        refused = part.misfit(!partBegun, seq);
        if (refused != null) {
            return;
        }
        if (!partBegun && (firstSeq == 0 || seq != part.name().firstSeq())) {
            firstSeq = seq; // the oldest record, or the first one after a hole
            firstTimeUs = 0;
        }
        partBegun = true;
        if (firstTimeUs == 0) {
            firstTimeUs = timeUs;
        }
    }
}
