// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.ArchiveBoot;
import com.openexchange.cluster.SnapshotEnvelope;
import com.openexchange.core.infrastructure.InfrastructureConstants;
import com.openexchange.core.infrastructure.archive.JournalRecordings;
import com.openexchange.core.infrastructure.journal.MoneyJournalTail.Range;
import io.aeron.archive.CatalogView;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.RecordingLog;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A journal that lost its last page in a power loss, the page beginning inside a record. The archive boot can remove
 * the torn record, and asks this class first.
 *
 * <p><b>Why the cut loses nothing.</b> The journals are derived from the log. A member restores a state, whose last
 * numbers are S (journalSeq, eventSeq), then replays its log from that state's position, and the replay writes every
 * record above S again, before the member runs and after it. What a record holds comes from the log and the state, the
 * schema version too, so its bytes are the ones it had. The member's new recording is named from S + 1, and from that
 * number on readers ask no older one ({@link JournalRecordings}); a cut that leaves everything up to S takes nothing
 * from them. What S is:</p>
 *
 * <pre>
 * restore                 S                          written again        not written again
 * full image, EQUAL       the newest snapshot        above S              up to S
 * SKIP                    an image above it          above S              up to S
 * TAIL                    an image below it          above S              up to S
 * virtual genesis, none   0                          all                  none
 * </pre>
 *
 * <p><b>When it holds.</b> (1) The records left reach S. (2) The log holds everything above S: the archive boot checks
 * that the log does not end below the newest snapshot, in the same run and before it writes anything. When either is
 * false the member stops with 78. S is known only when the state is loaded, after the archive runs, and an image can
 * even come from another member; so before the cut (1) is compared with the numbers of a full image, and after it, on
 * every path, with the loaded state ({@link #refusal}).</p>
 *
 * <p><b>What else is asked before the cut.</b> The torn record is the last thing in the newest recording of its
 * journal: data after a hole in the middle is never cut. The bytes to be removed are copied to {@value #DIR} and synced
 * first; without the copy there is no cut.</p>
 *
 * <p>A file for each journal in {@value #DIR} says where it was cut, from before the cut until the comparison with the
 * loaded state has passed. So a kill between copy, cut and comparison changes nothing: the next start compares too.</p>
 *
 * <p>Not shown on this disk: that the log lost nothing. When all servers lose their power together, the end of the log
 * can be gone everywhere, and later movements can get the lost numbers. That is so with and without a cut.</p>
 */
final class JournalCut {

    /** In the archive's directory. */
    static final String DIR = "oe-journal-cut";
    static final String LOG = "[JOURNAL-CUT]";
    static final String REFUSED_BY_THE_BOOT = "HOST_RESTART_CUT_UNSUPPORTED_KIND";

    enum Journal {
        MONEY("money", "money_journal", InfrastructureConstants.MONEY_JOURNAL_STREAM_ID, JournalRecordings.MONEY,
                BalanceSnapshotCodec.JOURNAL_SEQ_OFFSET),
        ORDER("order", "order_journal", InfrastructureConstants.ORDER_JOURNAL_STREAM_ID, JournalRecordings.ORDER,
                BalanceSnapshotCodec.EVENT_SEQ_OFFSET);

        final String text;
        /** The archive boot's name for it. */
        final String kind;
        final int streamId;
        final String prefix;
        final int offsetInImage;

        Journal(final String text, final String kind, final int streamId, final String prefix, final int offsetInImage) {
            this.text = text;
            this.kind = kind;
            this.streamId = streamId;
            this.prefix = prefix;
            this.offsetInImage = offsetInImage;
        }
    }

    /** Why a cut is not made. */
    static final class NotAllowed extends Exception {
        private static final long serialVersionUID = 1L;

        NotAllowed(final String message) {
            super(message);
        }
    }

    /** One cut. {@code lastRecord} is the newest record left. */
    record Cut(Journal journal, long recordingId, long position, long bytes, long lastRecord) {
        String values() {
            return "journal=" + journal.text + " recording=" + recordingId + " position=" + position + " bytes=" + bytes
                    + " last_record=" + lastRecord;
        }
    }

    private record Recording(long id, long start, long stop, int termLength, int segmentLength, int streamId,
                             String channel) {
    }

    private static final int FRAME_HEADER = 32;
    private static final int FRAME_FLAGS = 5;
    private static final int FRAME_TYPE = 6;
    private static final int TYPE_DATA = 1;
    private static final int FLAG_BEGIN = 0x80;
    /** The number is the first field of every record of both journals, behind the message header. */
    private static final int SEQ_IN_FRAME = FRAME_HEADER + 8;
    private static final Pattern FILE = Pattern.compile(
            "recording=(\\d{1,18})\\nposition=(\\d{1,18})\\nbytes=(\\d{1,18})\\nlast_record=(\\d{1,18})\\nend\\n");

    private final File archiveDir;
    private final Path dir;
    /** Not yet compared with a loaded state. */
    private final Map<Journal, Cut> open = new TreeMap<>();
    /** Every cut this start made or found, for {@code /metrics}. */
    private final Map<Journal, Cut> seen = new java.util.concurrent.ConcurrentHashMap<>();

    /** Reads what earlier starts left. */
    JournalCut(final File archiveDir) {
        this.archiveDir = archiveDir;
        this.dir = archiveDir.toPath().resolve(DIR);
        for (final Journal j : Journal.values()) {
            if (Files.exists(file(j))) {
                Cut cut = new Cut(j, -1, -1, 0, 0); // a file of another form: nothing is known to be left
                try {
                    final Matcher m = FILE.matcher(Files.readString(file(j), StandardCharsets.ISO_8859_1));
                    if (m.matches()) {
                        cut = new Cut(j, Long.parseLong(m.group(1)), Long.parseLong(m.group(2)),
                                Long.parseLong(m.group(3)), Long.parseLong(m.group(4)));
                    }
                } catch (final IOException unreadable) {
                    // as above
                }
                add(cut);
            }
        }
    }

    private void add(final Cut cut) {
        open.put(cut.journal(), cut);
        seen.put(cut.journal(), cut);
    }

    private Path file(final Journal journal) {
        return dir.resolve(journal.text + ".cut");
    }

    /** The copy of the bytes {@code cut} removes. */
    Path copy(final Cut cut) {
        return dir.resolve(cut.journal().text + "-" + cut.recordingId() + "-" + cut.position() + ".bytes");
    }

    /** The journal the archive boot refused to cut, or null when it refused for anything else. */
    static Journal refusedJournal(final ArchiveBoot.Refused refused) {
        if (REFUSED_BY_THE_BOOT.equals(refused.reason())) {
            for (final Journal j : Journal.values()) {
                if (refused.values().contains(" kind=" + j.kind + " ")) {
                    return j;
                }
            }
        }
        return null;
    }

    /**
     * Before the cut: the checks, then the copy and the file that says where the journal is cut, both on the disk when
     * this returns.
     *
     * @throws NotAllowed the member does not start; no recording was changed
     */
    void allow(final Journal journal, final ArchiveBoot.Refused refused, final File clusterDir,
               final Consumer<String> log) throws NotAllowed {
        try {
            allow(journal, value(refused.values(), "recording"), value(refused.values(), "cut_position"), clusterDir, log);
        } catch (final IOException | RuntimeException failed) {
            throw new NotAllowed("the check or the copy of the bytes failed: " + failed);
        }
    }

    void allow(final Journal journal, final long id, final long position, final File clusterDir,
               final Consumer<String> log) throws NotAllowed, IOException {
        final List<Recording> catalog = catalog();
        final Recording recording = newest(catalog, journal, id);
        final long base = base(recording, position);
        final ByteBuffer data = read(segment(recording, base));
        final int at = (int)(position - base);
        final int end = end(data);
        final int length = at + FRAME_HEADER <= data.capacity() ? data.getInt(at) : 0;
        if (length < FRAME_HEADER || !isData(data, at) || end > at + aligned(length)) {
            throw new NotAllowed("the damage is not at the journal's end: there is data behind the first lost record");
        }
        for (final File later : laterSegments(recording, base)) {
            if (later.length() > 0 && end(read(later)) > 0) {
                throw new NotAllowed("the damage is not at the journal's end: " + later.getName() + " holds data");
            }
        }
        final long last = lastRecord(journal, recording, base, at);
        compareWithImage(journal, last, catalog, clusterDir, log);
        final Cut cut = new Cut(journal, id, position, end - at, last);
        Files.createDirectories(dir);
        sync(archiveDir.toPath());
        write(copy(cut), data.duplicate().position(at).limit(end));
        write(file(journal), ByteBuffer.wrap(("recording=" + id + "\nposition=" + position + "\nbytes=" + cut.bytes()
                + "\nlast_record=" + last + "\nend\n").getBytes(StandardCharsets.US_ASCII)));
        add(cut);
    }

    /** After the archive boot: one line for each cut whose comparison is still to come. */
    void report(final Consumer<String> log) {
        for (final Cut cut : open.values()) {
            log.accept(LOG + " CUT " + cut.values() + " copy=" + copy(cut) + ": this journal lost its end with the host;"
                    + " the log writes its records again");
        }
    }

    /**
     * The state is loaded, nothing is replayed yet: why the member cannot run on a journal that was cut, or null.
     *
     * @param accepted the hole in the money journal an operator accepted, null without one; it counts for exactly the
     *                 records the cut leaves out. Its own rule compares it too, but not when the journal cannot be read
     */
    String refusal(final long journalSeq, final long eventSeq, final Range accepted) {
        String text = null;
        for (final Cut cut : open.values()) {
            final long restored = cut.journal() == Journal.MONEY ? journalSeq : eventSeq;
            if (restored > cut.lastRecord() && !isAccepted(cut, restored, accepted)) {
                text = (text == null ? "FATAL JOURNAL CUT BELOW THE STATE: " : text + "; ") + "this member's "
                        + cut.journal().text + " journal lost its end with the host and holds records up to "
                        + cut.lastRecord() + " (recording " + cut.recordingId() + ", cut at " + cut.position() + ", "
                        + cut.bytes() + " bytes kept in " + copy(cut) + "), and the state this member restores is at record "
                        + restored + ": the replay does not write " + (cut.lastRecord() + 1) + " to " + restored + " again";
            }
        }
        return text;
    }

    private static boolean isAccepted(final Cut cut, final long restored, final Range accepted) {
        return cut.journal() == Journal.MONEY && accepted != null && accepted.last() == restored
                // the file does not say what is left: only the end can be compared here
                && (cut.recordingId() < 0 || accepted.first() == cut.lastRecord() + 1);
    }

    /** The comparison passed: the next start has nothing to compare. The copies stay. */
    void compared() throws IOException {
        if (open.isEmpty()) {
            return;
        }
        for (final Journal j : open.keySet()) {
            Files.deleteIfExists(file(j));
        }
        sync(dir);
        open.clear();
    }

    /** The series of {@code /metrics}. */
    void metrics(final List<String> lines) {
        for (final Journal j : Journal.values()) {
            final Cut cut = seen.get(j);
            lines.add("core_journal_cuts_total{journal=\"" + j.text + "\"} " + (cut == null ? 0 : 1));
            lines.add("core_journal_cut_bytes_total{journal=\"" + j.text + "\"} " + (cut == null ? 0 : cut.bytes()));
        }
    }

    // ------------------------------------------------------------------ what is on the disk

    private static long value(final String values, final String key) throws NotAllowed {
        final Matcher m = Pattern.compile("(?:^| )" + key + "=(\\d{1,18})(?: |$)").matcher(values);
        if (!m.find()) {
            throw new NotAllowed("the archive boot named no " + key + " (" + values + ")");
        }
        return Long.parseLong(m.group(1));
    }

    private List<Recording> catalog() {
        final List<Recording> out = new ArrayList<>();
        CatalogView.listRecordings(archiveDir, (controlSessionId, correlationId, recordingId, startTimestamp,
                stopTimestamp, startPosition, stopPosition, initialTermId, segmentFileLength, termBufferLength, mtuLength,
                sessionId, streamId, strippedChannel, originalChannel, sourceIdentity) -> out.add(new Recording(
                        recordingId, startPosition, stopPosition, termBufferLength, segmentFileLength, streamId,
                        originalChannel)));
        return out;
    }

    private static Recording newest(final List<Recording> catalog, final Journal journal, final long id)
            throws NotAllowed {
        Recording newest = null;
        for (final Recording r : catalog) {
            if (r.streamId() == journal.streamId) {
                if (r.id() != id && r.stop() == AeronArchive.NULL_POSITION) {
                    throw new NotAllowed("recording " + r.id() + " of this journal was running too");
                }
                newest = newest == null || r.id() > newest.id() ? r : newest;
            }
        }
        if (newest == null || newest.id() != id) {
            throw new NotAllowed("recording " + id + " is not the newest one of this journal");
        }
        return newest;
    }

    private static long base(final Recording r, final long position) {
        return AeronArchive.segmentFileBasePosition(r.start(), position, r.termLength(), r.segmentLength());
    }

    private File segment(final Recording r, final long base) {
        return new File(archiveDir, r.id() + "-" + base + ".rec");
    }

    private List<File> laterSegments(final Recording r, final long base) throws IOException {
        final Pattern name = Pattern.compile(r.id() + "-(\\d{1,18})\\.rec");
        final List<File> later = new ArrayList<>();
        try (var files = Files.newDirectoryStream(archiveDir.toPath())) {
            for (final Path p : files) {
                final Matcher m = name.matcher(p.getFileName().toString());
                if (m.matches() && Long.parseLong(m.group(1)) > base) {
                    later.add(p.toFile());
                }
            }
        }
        return later;
    }

    private static ByteBuffer read(final File file) throws IOException {
        try (FileChannel channel = FileChannel.open(file.toPath(), StandardOpenOption.READ)) {
            return channel.map(FileChannel.MapMode.READ_ONLY, 0, channel.size()).order(ByteOrder.LITTLE_ENDIAN);
        }
    }

    private static int aligned(final int length) {
        return (length + FRAME_HEADER - 1) & -FRAME_HEADER;
    }

    private static boolean isData(final ByteBuffer data, final int at) {
        return (data.getShort(at + FRAME_TYPE) & 0xFFFF) == TYPE_DATA;
    }

    /** Behind the last byte that is not zero. */
    private static int end(final ByteBuffer data) {
        int end = data.capacity();
        while (end >= Long.BYTES && data.getLong(end - Long.BYTES) == 0) {
            end -= Long.BYTES;
        }
        while (end > 0 && data.get(end - 1) == 0) {
            end--;
        }
        return end;
    }

    /** The newest whole record in front of the cut; the recording's name says what is held when it has none. */
    private long lastRecord(final Journal journal, final Recording r, final long cutBase, final int cutAt)
            throws IOException, NotAllowed {
        final long first = JournalRecordings.name(journal.prefix, r.channel()).firstSeq();
        for (long base = cutBase; base >= base(r, r.start()); base -= r.segmentLength()) {
            if (!segment(r, base).exists()) {
                throw new NotAllowed("no whole record is left in front of the cut");
            }
            final ByteBuffer data = read(segment(r, base));
            final int stop = base == cutBase ? cutAt : data.capacity();
            long last = -1;
            for (int at = (int)Math.max(0, r.start() - base); at < stop; at += aligned(data.getInt(at))) {
                if (data.getInt(at) < FRAME_HEADER) {
                    throw new NotAllowed("no record begins at " + (base + at) + ", in front of the cut");
                }
                if (isData(data, at)) {
                    last = data.getLong(at + SEQ_IN_FRAME);
                }
            }
            if (last >= 0) {
                if (last < first) {
                    throw new NotAllowed("the recording is named from " + first + " and holds record " + last);
                }
                return last;
            }
        }
        return first - 1;
    }

    /** With a full image the state is known here: a journal that ends below it is not cut. */
    private void compareWithImage(final Journal journal, final long last, final List<Recording> catalog,
                                  final File clusterDir, final Consumer<String> log) throws NotAllowed {
        final long position;
        final long recordingId;
        try (RecordingLog recordingLog = new RecordingLog(clusterDir, false)) {
            final RecordingLog.Entry snapshot = recordingLog.getLatestSnapshot(0);
            if (snapshot == null) {
                return; // everything is replayed
            }
            position = snapshot.logPosition;
            recordingId = snapshot.recordingId;
        }
        Long inImage = null;
        String why = "it is no full image";
        try {
            for (final Recording r : catalog) {
                if (r.id() == recordingId) {
                    inImage = numberInImage(read(segment(r, base(r, r.start()))), journal);
                }
            }
        } catch (final IOException | RuntimeException unreadable) {
            why = unreadable.toString();
        }
        if (inImage == null) {
            log.accept(LOG + " journal=" + journal.text + " the snapshot at log position " + position + " names no record"
                    + " here (" + why + "): compared when the state is loaded");
        } else if (inImage > last) {
            throw new NotAllowed("the journal is left with records up to " + last + ", below the newest snapshot, which is"
                    + " at log position " + position + " and record " + inImage + ": the replay writes only what comes after"
                    + " it");
        }
    }

    /** The journal's number in the full image that begins in {@code data}; null for a stub, or without an image. */
    private static Long numberInImage(final ByteBuffer data, final Journal journal) {
        final UnsafeBuffer buffer = new UnsafeBuffer(data);
        for (int at = 0; at + FRAME_HEADER <= data.capacity() && data.getInt(at) >= FRAME_HEADER;
             at += aligned(data.getInt(at))) {
            final int image = at + FRAME_HEADER;
            final int payload = image + SnapshotEnvelope.payloadOffset();
            if (isData(data, at) && (data.get(at + FRAME_FLAGS) & FLAG_BEGIN) != 0
                    && at + data.getInt(at) >= payload + BalanceSnapshotCodec.EVENT_SEQ_OFFSET + Long.BYTES
                    && buffer.getInt(image) == SnapshotEnvelope.MAGIC) {
                return buffer.getLong(payload) == BalanceSnapshotCodec.LAYOUT_V12_TAG
                        ? buffer.getLong(payload + journal.offsetInImage) : null;
            }
        }
        return null;
    }

    // ------------------------------------------------------------------ files that survive a power loss

    /** Write {@code file} whole or not at all, on the disk when this returns. */
    private void write(final Path file, final ByteBuffer bytes) throws IOException {
        final Path unfinished = file.resolveSibling(file.getFileName() + ".tmp");
        try (FileChannel channel = FileChannel.open(unfinished, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            while (bytes.hasRemaining()) {
                channel.write(bytes);
            }
            channel.force(true);
        }
        Files.move(unfinished, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        sync(dir);
    }

    private static void sync(final Path directory) throws IOException {
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }
}
