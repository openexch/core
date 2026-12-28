// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.archive;

import com.openexchange.core.infrastructure.archive.ArchiveJournalSource.Recording;
import com.openexchange.core.infrastructure.archive.JournalRecordings.Chain;
import com.openexchange.core.infrastructure.archive.JournalRecordings.Name;
import com.openexchange.core.infrastructure.archive.JournalRecordings.Part;
import io.aeron.archive.client.AeronArchive;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** The name of a journal recording, and which recording of one member may speak for which number. */
public class JournalRecordingsTest {

    private static final String CHANNEL = "aeron:ipc?term-length=4m";
    private static final long RUNS = AeronArchive.NULL_POSITION;

    private static String named(final long firstSeq, final long genesisId) {
        return JournalRecordings.channel(CHANNEL, JournalRecordings.MONEY, new Name(firstSeq, genesisId));
    }

    /** Recordings 0, 1, ... with these channels; every one is stopped but the last. */
    private static List<Recording> member(final String... channels) {
        final List<Recording> out = new ArrayList<>();
        for (final String c : channels) {
            out.add(new Recording(out.size(), 0, out.size() == channels.length - 1 ? RUNS : 640, null, c));
        }
        return out;
    }

    /** {@code id:first-last} of every part. */
    private static String parts(final Chain chain) {
        assertNull(chain.refused());
        final StringBuilder b = new StringBuilder();
        for (final Part p : chain.parts()) {
            b.append(p.recording().recordingId()).append(':').append(p.name().firstSeq()).append('-')
                    .append(p.endSeq() == JournalRecordings.NO_END ? "" : p.endSeq() - 1).append(' ');
        }
        return b.toString().trim();
    }

    private static Chain readable(final String... channels) {
        return JournalRecordings.readable(member(channels), JournalRecordings.MONEY);
    }

    @Test
    public void aNameReadsBackAsItWasWritten() {
        for (final String prefix : List.of(JournalRecordings.MONEY, JournalRecordings.ORDER)) {
            for (final Name name : List.of(new Name(1, 0), new Name(1, 7), new Name(120_001, 7),
                    new Name(Long.MAX_VALUE, Long.MAX_VALUE))) {
                assertEquals(name, JournalRecordings.name(prefix, JournalRecordings.channel(CHANNEL, prefix, name)));
            }
        }
        final String channel = JournalRecordings.channel(CHANNEL, JournalRecordings.ORDER, new Name(42, 9));
        assertTrue(channel, channel.contains("alias=coj.v1.s42.g9") && channel.contains("term-length=4m"));
        assertEquals("the archive may give the parameters back in any order", new Name(42, 9), JournalRecordings.name(
                JournalRecordings.MONEY, "aeron:ipc?alias=cmj.v1.s42.g9|session-id=-5|term-length=4m"));
    }

    @Test
    public void nothingElseIsAName() {
        for (final String alias : List.of("", "cmj.v1.", "cmj.v1.s5", "cmj.v1.s5.g", "cmj.v1.s05.g7", "cmj.v1.s5.g07",
                "cmj.v1.s0.g7", "cmj.v1.s-5.g7", "cmj.v1.s+5.g7", "cmj.v1.s5.g0", "cmj.v1.s5.g7x", "xcmj.v1.s5.g7",
                "cmj.v1.s5.g7.", "cmj.v2.s5.g7", "coj.v1.s5.g7", "mej.v1.s5.g7", "cmj.v1.s9223372036854775808.g7",
                "money-journal")) {
            assertThrows(alias, IllegalArgumentException.class, () -> JournalRecordings.name(JournalRecordings.MONEY,
                    CHANNEL + "|alias=" + alias));
        }
        assertThrows(IllegalArgumentException.class, () -> JournalRecordings.name(JournalRecordings.MONEY, CHANNEL));
        assertThrows(IllegalArgumentException.class, () -> new Name(2, 0));
        assertThrows("the writer owns the alias", IllegalArgumentException.class, () -> JournalRecordings.channel(
                CHANNEL + "|alias=mine", JournalRecordings.MONEY, new Name(1, 0)));
    }

    @Test
    public void anOlderRecordingCountsUpToTheStartOfTheNewerOne() {
        assertEquals("0:1-120 1:121-", parts(readable(named(1, 0), named(121, 7))));
        assertEquals("the end of the log was lost: 101 on is written again", "0:1-100 1:101-",
                parts(readable(named(1, 7), named(101, 7))));
        assertEquals("a recording that starts at or above a newer one is left with nothing", "0:1-50 3:51-",
                parts(readable(named(1, 7), named(51, 7), named(116, 7), named(51, 7))));
        assertEquals("whatever lies behind a newer first record does not matter", "1:1-",
                parts(readable("aeron:ipc", named(1, 0))));
        assertEquals("", parts(readable()));
    }

    @Test
    public void aReaderWaitsWhereNobodyKnows() {
        final List<Recording> down = List.of(new Recording(0, 0, 640, null, named(1, 7)));
        final Chain stopped = JournalRecordings.readable(down, JournalRecordings.MONEY);
        assertTrue(stopped.refused(), stopped.refused().contains("newest one and stopped"));
        assertTrue(stopped.parts().isEmpty());
        assertEquals("the member itself knows that it is down", "0:1-",
                parts(JournalRecordings.held(down, JournalRecordings.MONEY)));

        final List<Recording> two = List.of(new Recording(0, 0, RUNS, null, named(1, 7)),
                new Recording(1, 0, RUNS, null, named(5, 7)));
        assertNotNull(JournalRecordings.readable(two, JournalRecordings.MONEY).refused());
        assertNotNull("no name on the newest", readable(named(1, 7), CHANNEL).refused());
        assertNotNull("no name on one that counts", readable(CHANNEL, named(5, 7)).refused());
        assertNotNull("another genesis below", readable(named(1, 6), named(5, 7)).refused());
        assertEquals("a genesis that was not known yet", "0:1-4 1:5-", parts(readable(named(1, 0), named(5, 7))));
    }

    /** A reader that knows its genesis takes no recording that names another one, and nothing below it. */
    @Test
    public void aReaderOfOneGenesisReadsNoOther() {
        final List<Recording> of7 = member(named(1, 7), named(5, 7));
        assertEquals("0:1-4 1:5-", parts(JournalRecordings.readable(of7, JournalRecordings.MONEY, 7)));
        assertEquals("0 = the reader knows none", "0:1-4 1:5-", parts(JournalRecordings.readable(of7,
                JournalRecordings.MONEY, 0)));
        final Chain other = JournalRecordings.readable(of7, JournalRecordings.MONEY, 6);
        assertTrue(other.refused(), other.refused().contains("genesis 7") && other.refused().contains("genesis 6"));
        assertTrue(other.parts().isEmpty());
        assertEquals("the writer knew none", "0:1-", parts(JournalRecordings.readable(member(named(1, 0)),
                JournalRecordings.MONEY, 6)));
        assertEquals("nothing is left to the other one", "1:1-", parts(JournalRecordings.readable(
                member(named(1, 7), named(1, 6)), JournalRecordings.MONEY, 6)));
    }

    @Test
    public void aRecordThatDoesNotFitTheName() {
        final Part whole = readable(named(5, 7)).parts().get(0);
        assertNull(whole.misfit(true, 5));
        assertNotNull(whole.misfit(true, 6));
        assertNotNull(whole.misfit(false, 4));
        final Part purged = JournalRecordings.readable(List.of(new Recording(0, 640, RUNS, null, named(5, 7))),
                JournalRecordings.MONEY).parts().get(0);
        assertNull("a purge moves the start, never the name", purged.misfit(true, 900));
        assertNotNull(purged.misfit(true, 4));
    }
}
