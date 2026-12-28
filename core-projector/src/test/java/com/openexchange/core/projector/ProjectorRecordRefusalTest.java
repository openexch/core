// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import org.agrona.BitUtil;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.After;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/**
 * A record of the money journal that is not one of the five this projector writes, in exactly their layout, halts the
 * projector naming the stream position the record ends at; nothing past it is projected. The money journal carries
 * templates 1 to 5 only, the fifth from version 3 on (all written by {@code MoneyJournal}); no template is known and ignored. Covered: a foreign
 * schema id, an unknown template, a byte after the record's block, and a record shorter than its header.
 */
public class ProjectorRecordRefusalTest {

    /** Aeron's data frame header, and the frame alignment of a recorded message. */
    private static final int FRAME_HEADER = 32;
    private static final int FRAME_ALIGNMENT = 32;

    private final ProjectorProcesses procs = new ProjectorProcesses();

    @After
    public void cleanUp() throws Exception {
        procs.close();
    }

    private static long recordedLength(final byte[]... records) {
        long sum = 0;
        for (final byte[] r : records) {
            sum += BitUtil.align(FRAME_HEADER + r.length, FRAME_ALIGNMENT);
        }
        return sum;
    }

    private void refused(final byte[] bad, final String what) throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        final byte[][] before = JournalRecords.range(1, 3);
        final long end = recordedLength(before) + recordedLength(bad);
        final PrintStream err = System.err;
        final ByteArrayOutputStream captured = new ByteArrayOutputStream();
        System.setErr(new PrintStream(captured, true));
        try (InProcessJournalSource source = new InProcessJournalSource(procs);
             InProcessProjector p = new InProcessProjector(procs, "core", List.of(source.endpoint())).start()) {
            source.newRecording().publish(before);
            source.publish(bad, JournalRecords.record(4));
            InProcessProjector.await(() -> p.state.halted || p.hasRows(4), 60_000,
                    () -> "neither refused nor projected: " + p.state.render());
            Thread.sleep(300);
            assertTrue(what + " projected: " + p.state.render(), p.state.halted);
            assertEquals("RECORD", p.state.haltReason);
            assertEquals(1, p.state.versionRefusals);
            assertEquals("everything before the refused record is projected, nothing past it", 3, p.rows());
        } finally {
            System.setErr(err);
        }
        final String log = captured.toString();
        assertTrue(log, log.contains("*** HALTED - MONEY JOURNAL RECORD REFUSED *** " + what));
        assertTrue("names the position the record ends at (" + end + "): " + log,
                log.contains(", ending at stream position " + end + " (replay session "));
    }

    @Test
    public void aForeignSchemaIdHaltsNamingThePosition() throws Exception {
        final byte[] r = JournalRecords.record(4);
        new UnsafeBuffer(r).putShort(4, (short) 1, ByteOrder.LITTLE_ENDIAN); // the ME's schema id
        refused(r, "schema id 1 (template 1, version " + ProjectorAgent.JOURNAL_VERSION + "); the money journal is schema ");
    }

    @Test
    public void anUnknownTemplateHaltsNamingThePosition() throws Exception {
        final byte[] r = JournalRecords.record(4);
        new UnsafeBuffer(r).putShort(2, (short) 6, ByteOrder.LITTLE_ENDIAN);
        refused(r, "template 6 (version " + ProjectorAgent.JOURNAL_VERSION
                + "); the money journal holds templates 1..5 only");
    }

    /** The market record exists from version 3 on: the same bytes under version 2 are no record of that version. */
    @Test
    public void aMarketRecordOfVersion2HaltsNamingThePosition() throws Exception {
        refused(JournalRecords.asVersion2(JournalRecords.marketAdded(4, 6, 6, 0, 7, 1_700_000_000_004L, 16_384L)),
                "template 5 (version 2); the money journal holds templates 1..4 only");
    }

    @Test
    public void aTrailingByteHaltsNamingThePosition() throws Exception {
        final byte[] r = Arrays.copyOf(JournalRecords.record(4), JournalRecords.record(4).length + 1);
        refused(r, "template 1 (journalSeq 4) in a fragment of " + r.length + " bytes; the record is exactly "
                + (r.length - 1) + " (a trailing or a missing byte)");
    }

    @Test
    public void aRecordShorterThanItsHeaderHaltsNamingThePosition() throws Exception {
        refused(new byte[] {1, 2, 3}, "a fragment of 3 bytes, shorter than the message header");
    }
}
