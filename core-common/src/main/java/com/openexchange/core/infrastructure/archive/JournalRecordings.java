// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.archive;

import io.aeron.ChannelUri;
import io.aeron.CommonContext;
import io.aeron.archive.client.AeronArchive;
import com.openexchange.core.infrastructure.archive.ArchiveJournalSource.Recording;
import com.openexchange.core.infrastructure.archive.ArchiveJournalSource.RecordingIncarnation;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Which recording of one member's journal may speak for which number. The writer and every reader of the money journal
 * and the order journal use this one implementation.
 *
 * <p>Each start of a member opens a new recording. A member that lost the end of its log goes on from an earlier state
 * and writes numbers again that an older recording of its own already holds, with other content. What the older
 * recording holds from there on never happened. So for every number the newest recording that starts at or below it is
 * the only one asked, also when that one lacks the number.</p>
 *
 * <p>For that a recording says where it starts from the moment it exists, also while it is empty: its channel carries
 * the alias {@code <prefix>s<number of its first record>.g<genesisId>}, which the archive keeps in the recording's
 * original channel. The genesisId is 0 only while the writer knew none, and then the start is 1. A purge moves a
 * recording's start position, never its name. There is no other form: a recording without a name is not read.</p>
 */
public final class JournalRecordings {

    /** The name of a money journal recording begins with this. */
    public static final String MONEY = "cmj.v1.";
    /** The name of an order journal recording begins with this. */
    public static final String ORDER = "coj.v1.";
    /** {@link Part#endSeq} of the newest recording. */
    public static final long NO_END = Long.MAX_VALUE;

    private static final Pattern START_AND_GENESIS = Pattern.compile("s([1-9][0-9]{0,18})\\.g(0|[1-9][0-9]{0,18})");
    private static final int LIST_PAGE = 100;

    /** Where a recording starts, and the genesis of its records (0: none was known). */
    public record Name(long firstSeq, long genesisId) {
        public Name {
            if (firstSeq < 1 || genesisId < 0 || genesisId == 0 && firstSeq != 1) {
                throw new IllegalArgumentException("a journal recording cannot start at " + firstSeq + " of genesis "
                        + genesisId);
            }
        }
    }

    /** A recording and the numbers it speaks for: from its name's first one, below {@code endSeq}. */
    public record Part(Recording recording, Name name, long endSeq) {
        /** Why a record of this recording does not fit its name; null when it does. */
        public String misfit(final boolean firstOfRecording, final long seq) {
            final boolean fits = firstOfRecording && recording.startPosition() == 0 ? seq == name.firstSeq()
                    : seq >= name.firstSeq();
            return fits ? null : "recording " + recording.recordingId() + " is named from " + name.firstSeq()
                    + " and holds " + (firstOfRecording ? "first " : "") + "record " + seq;
        }
    }

    /**
     * @param refused why this archive answers for no number now; null: {@code parts} do
     * @param parts   oldest first, their starts rise strictly; empty without a recording, and when refused
     */
    public record Chain(String refused, List<Part> parts) {
    }

    private JournalRecordings() {
    }

    /** The channel a writer records on: {@code channel}, which has no alias, with the name of the new recording. */
    public static String channel(final String channel, final String prefix, final Name name) {
        final ChannelUri uri = ChannelUri.parse(channel);
        if (uri.containsKey(CommonContext.ALIAS_PARAM_NAME)) {
            throw new IllegalArgumentException("the journal channel " + channel + " has an alias; its writer names the"
                    + " recordings there");
        }
        uri.put(CommonContext.ALIAS_PARAM_NAME, prefix + "s" + name.firstSeq() + ".g" + name.genesisId());
        return uri.toString();
    }

    /**
     * The name in a recording's original channel.
     *
     * @throws IllegalArgumentException when there is none, or one of any other form
     */
    public static Name name(final String prefix, final String originalChannel) {
        final String alias = originalChannel == null ? null
                : ChannelUri.parse(originalChannel).get(CommonContext.ALIAS_PARAM_NAME);
        if (alias == null) {
            throw new IllegalArgumentException("does not say where it starts (" + originalChannel + ")");
        }
        final Matcher m = START_AND_GENESIS.matcher(alias.startsWith(prefix) ? alias.substring(prefix.length()) : "");
        if (m.matches()) {
            try {
                return new Name(Long.parseLong(m.group(1)), Long.parseLong(m.group(2)));
            } catch (final IllegalArgumentException outOfRange) {
                // the same refusal as any other text
            }
        }
        throw new IllegalArgumentException("has the name " + alias + ", not " + prefix + "s<first>.g<genesisId>");
    }

    /** Every recording of the stream, by recording id. */
    public static List<Recording> list(final AeronArchive archive, final String channelFragment, final int streamId) {
        final List<Recording> out = new ArrayList<>();
        long from = 0;
        while (true) {
            final int before = out.size();
            archive.listRecordingsForUri(from, LIST_PAGE, channelFragment, streamId,
                    (controlSessionId, correlationId, recordingId, startTimestamp, stopTimestamp, startPosition,
                     stopPosition, initialTermId, segmentFileLength, termBufferLength, mtuLength, sessionId, stream,
                     strippedChannel, originalChannel, sourceIdentity) -> out.add(new Recording(recordingId,
                             startPosition, stopPosition, new RecordingIncarnation(startTimestamp, initialTermId,
                             sessionId, termBufferLength, mtuLength, stream), originalChannel)));
            if (out.size() - before < LIST_PAGE) {
                return out;
            }
            from = out.get(out.size() - 1).recordingId() + 1;
        }
    }

    /**
     * What a reader of a running member may read. It waits while the newest recording is stopped: the member then has
     * not opened its next one, and nobody knows where that will start. It waits as well while an older one still runs.
     *
     * @param recordings {@link #list}
     */
    public static Chain readable(final List<Recording> recordings, final String prefix) {
        return readable(recordings, prefix, 0L);
    }

    /**
     * As above, for a reader that knows the genesis it reads: an archive whose recordings name another one does not
     * answer. 0 = the reader knows none.
     */
    public static Chain readable(final List<Recording> recordings, final String prefix, final long genesisId) {
        return chain(recordings, prefix, true, genesisId);
    }

    /** What the member's own archive holds, for the member itself: also before its writer runs. */
    public static Chain held(final List<Recording> recordings, final String prefix) {
        return chain(recordings, prefix, false, 0L);
    }

    private static Chain chain(final List<Recording> recordings, final String prefix, final boolean memberRuns,
                               final long readersGenesisId) {
        final List<Part> parts = new ArrayList<>();
        long end = NO_END;
        long genesisId = 0;
        for (int i = recordings.size() - 1; i >= 0 && end > 1; i--) {
            final Recording r = recordings.get(i);
            final boolean newest = i == recordings.size() - 1;
            if (memberRuns && newest && !r.isActive()) {
                return refused(r, "is the newest one and stopped: the member has not opened its next one");
            }
            final Name name;
            try {
                name = name(prefix, r.originalChannel());
            } catch (final IllegalArgumentException unnamed) {
                return refused(r, unnamed.getMessage());
            }
            if (name.firstSeq() >= end) {
                continue; // a newer one starts at or before it: nothing is left to it
            }
            if (memberRuns && !newest && r.isActive()) {
                return refused(r, "still runs beside a newer one");
            }
            if (readersGenesisId != 0 && name.genesisId() != 0 && name.genesisId() != readersGenesisId) {
                return refused(r, "is of genesis " + name.genesisId() + ", this reader reads genesis " + readersGenesisId);
            }
            if (genesisId != 0 && name.genesisId() != 0 && name.genesisId() != genesisId) {
                return refused(r, "is of genesis " + name.genesisId() + ", a newer one of genesis " + genesisId);
            }
            genesisId = genesisId != 0 ? genesisId : name.genesisId();
            parts.add(new Part(r, name, end));
            end = name.firstSeq();
        }
        Collections.reverse(parts);
        return new Chain(null, List.copyOf(parts));
    }

    private static Chain refused(final Recording r, final String why) {
        return new Chain("journal recording " + r.recordingId() + " " + why, List.of());
    }
}
