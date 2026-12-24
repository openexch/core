// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.infrastructure.persistence.ClusterConfig;
import io.aeron.cluster.RecordingLog;
import io.aeron.logbuffer.FrameDescriptor;
import io.aeron.protocol.DataHeaderFlyweight;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Test rig: the on-disk shapes a hard stop and a host restart leave in a stopped member's archive, made by hand. Reads
 * the member's log recording (from its recording log) frame by frame, tears its last frame the way a killed write
 * does, zeroes a page the way a lost write after a host restart does, and rewrites the archive's host state file with
 * another kernel boot id (same format and digest rule as the archive boot writes it). Also reads a member's
 * {@code /metrics} over HTTP.
 */
final class ArchiveFiles {

    static final int PAGE = 4096;
    static final String HOST_FILE = "oe-archive-host";

    private ArchiveFiles() {
    }

    /** One frame of a segment file: its file offset, frame length, aligned length and type. */
    record Frame(int offset, int length, int alignedLength, int type) {
        int end() {
            return offset + alignedLength;
        }

        boolean straddlesPage() {
            return offset / PAGE != (end() - 1) / PAGE;
        }
    }

    /** The newest segment file of the member's log recording: its base position, the file and its frames. */
    record LogSegment(long recordingId, long base, File file, List<Frame> frames, int endOfData) {
        long position(final int offset) {
            return base + offset;
        }

        /** Where the walk of the frames ends: the end of the last frame (0 without frames). */
        int walkEnd() {
            return frames.isEmpty() ? 0 : frames.get(frames.size() - 1).end();
        }
    }

    static File archiveDir(final File memberBaseDir) {
        return new File(memberBaseDir, ClusterConfig.ARCHIVE_SUB_DIR);
    }

    static File clusterDir(final File memberBaseDir) {
        return new File(memberBaseDir, ClusterConfig.CLUSTER_SUB_DIR);
    }

    static long logRecordingId(final File memberBaseDir) {
        try (RecordingLog log = new RecordingLog(clusterDir(memberBaseDir), false)) {
            final long id = log.findLastTermRecordingId();
            if (id < 0) {
                throw new AssertionError("no log recording in " + clusterDir(memberBaseDir));
            }
            return id;
        }
    }

    /** Every segment file of {@code recordingId}, by base position. */
    static TreeMap<Long, File> segments(final File archiveDir, final long recordingId) {
        final TreeMap<Long, File> out = new TreeMap<>();
        final String prefix = recordingId + "-";
        final File[] files = archiveDir.listFiles((d, n) -> n.startsWith(prefix) && n.endsWith(".rec"));
        if (files != null) {
            for (final File f : files) {
                final String n = f.getName();
                out.put(Long.parseLong(n.substring(prefix.length(), n.length() - ".rec".length())), f);
            }
        }
        return out;
    }

    /** The newest segment of the member's log recording, walked from its first frame (a recording starting at 0). */
    static LogSegment newestLogSegment(final File memberBaseDir) throws IOException {
        final long recordingId = logRecordingId(memberBaseDir);
        final TreeMap<Long, File> segs = segments(archiveDir(memberBaseDir), recordingId);
        if (segs.isEmpty()) {
            throw new AssertionError("no segment file of recording " + recordingId);
        }
        final Map.Entry<Long, File> newest = segs.lastEntry();
        final byte[] bytes = Files.readAllBytes(newest.getValue().toPath());
        return new LogSegment(recordingId, newest.getKey(), newest.getValue(), walk(bytes), endOfData(bytes));
    }

    /**
     * The newest segments of the member's log recording, newest first (at most {@code count}), each walked from its
     * first frame.
     */
    static List<LogSegment> newestLogSegments(final File memberBaseDir, final int count) throws IOException {
        final long recordingId = logRecordingId(memberBaseDir);
        final TreeMap<Long, File> segs = segments(archiveDir(memberBaseDir), recordingId);
        final List<LogSegment> out = new ArrayList<>();
        for (final Map.Entry<Long, File> e : segs.descendingMap().entrySet()) {
            if (out.size() == count) {
                break;
            }
            final byte[] bytes = Files.readAllBytes(e.getValue().toPath());
            out.add(new LogSegment(recordingId, e.getKey(), e.getValue(), walk(bytes), endOfData(bytes)));
        }
        return out;
    }

    /** Frames from offset 0 to the first frame length {@code <= 0}. */
    static List<Frame> walk(final byte[] segment) {
        final ByteBuffer b = ByteBuffer.wrap(segment).order(ByteOrder.LITTLE_ENDIAN);
        final List<Frame> frames = new ArrayList<>();
        int o = 0;
        while (o + DataHeaderFlyweight.HEADER_LENGTH <= segment.length) {
            final int len = b.getInt(o);
            if (len <= 0) {
                break;
            }
            final int aligned = (len + FrameDescriptor.FRAME_ALIGNMENT - 1) & -FrameDescriptor.FRAME_ALIGNMENT;
            frames.add(new Frame(o, len, aligned, b.getShort(o + DataHeaderFlyweight.TYPE_FIELD_OFFSET) & 0xFFFF));
            o += aligned;
        }
        return frames;
    }

    /** One past the last non-zero byte (the archive boot's measure of where the data of a segment ends). */
    static int endOfData(final byte[] segment) {
        int i = segment.length;
        while (i > 0 && segment[i - 1] == 0) {
            i--;
        }
        return i;
    }

    private static boolean anyNonZero(final byte[] bytes, final int from, final int to) {
        for (int i = from; i < to; i++) {
            if (bytes[i] != 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a killed write could tear this segment ({@link #tearLastFrame}): a DATA frame near its end straddles a
     * page boundary with a non-zero byte after it. One further back does not count: when a later frame of another size
     * moved the frames onto multiples of 128, none after it straddles, and tearing the old one would remove log that the
     * member has acknowledged, which its next boot refuses.
     */
    static boolean tearable(final LogSegment seg) throws IOException {
        return newestTearable(seg, Files.readAllBytes(seg.file().toPath())) != null;
    }

    private static Frame newestTearable(final LogSegment seg, final byte[] bytes) {
        for (int i = seg.frames().size() - 1; i >= 0; i--) {
            final Frame f = seg.frames().get(i);
            if (f.offset() < seg.endOfData() - 2 * PAGE) {
                return null;
            }
            if (f.type() == DataHeaderFlyweight.HDR_TYPE_DATA && f.straddlesPage()
                    && anyNonZero(bytes, (f.offset() / PAGE + 1) * PAGE, f.end())) {
                return f;
            }
        }
        return null;
    }

    /**
     * A killed write: the newest DATA frame that straddles a page boundary B, with a non-zero byte in
     * {@code [B, end)}, keeps its bytes up to B; {@code [B, end of data)} is zeroed, so it is the torn last frame and
     * nothing follows it. Returns the torn frame.
     */
    static Frame tearLastFrame(final LogSegment seg) throws IOException {
        final Frame torn = newestTearable(seg, Files.readAllBytes(seg.file().toPath()));
        if (torn == null) {
            throw new AssertionError("no DATA frame in the last two pages of recording " + seg.recordingId()
                    + " straddles a page with data after the boundary");
        }
        final int boundary = (torn.offset() / PAGE + 1) * PAGE;
        zero(seg.file(), boundary, Math.max(boundary, seg.endOfData()));
        return torn;
    }

    /**
     * A lost write after a host restart: the first page boundary {@code P} in {@code [from, to)} (file offsets, P at
     * least one page in, data after the page) is zeroed. Every page boundary inside the data either starts a frame or
     * lies inside one, so the damage is always a frame: the first frame overlapping the page whose bytes there were
     * not all zero already (its header zeroed: length 0 with data after it; or its CRC no longer matches, with the
     * page reading zero inside it). Returns {damage offset D (a frame start, the cut), page offset P}.
     */
    static int[] losePage(final LogSegment seg, final int from, final int to) throws IOException {
        final byte[] bytes = Files.readAllBytes(seg.file().toPath());
        for (int page = Math.max(PAGE, (from + PAGE - 1) / PAGE * PAGE); page < to; page += PAGE) {
            if (page + PAGE >= seg.endOfData()) {
                break;
            }
            for (final Frame f : seg.frames()) {
                if (f.end() <= page || f.offset() >= page + PAGE) {
                    continue;
                }
                if (anyNonZero(bytes, Math.max(page, f.offset()), Math.min(page + PAGE, f.end()))) {
                    zero(seg.file(), page, page + PAGE);
                    return new int[]{f.offset(), page};
                }
            }
        }
        throw new AssertionError("no page to zero in [" + from + ", " + to + ") of " + seg.file() + " (end of data "
                + seg.endOfData() + ", " + seg.frames().size() + " frames)");
    }

    /** The bytes of {@code [from, to)} of a file (to put a zeroed page back). */
    static byte[] bytes(final File file, final int from, final int to) throws IOException {
        final byte[] out = new byte[to - from];
        try (RandomAccessFile raf = new RandomAccessFile(file, "r")) {
            raf.seek(from);
            raf.readFully(out);
        }
        return out;
    }

    static void write(final File file, final int at, final byte[] bytes) throws IOException {
        try (RandomAccessFile raf = new RandomAccessFile(file, "rw")) {
            raf.seek(at);
            raf.write(bytes);
            raf.getFD().sync();
        }
    }

    static void zero(final File file, final int from, final int to) throws IOException {
        try (RandomAccessFile raf = new RandomAccessFile(file, "rw")) {
            raf.seek(from);
            raf.write(new byte[to - from]);
            raf.getFD().sync();
        }
    }

    /** The bytes of {@code [from, to)} of a recording, read across its segment files by position. */
    static byte[] read(final File archiveDir, final long recordingId, final long from, final long to)
            throws IOException {
        final TreeMap<Long, File> segs = segments(archiveDir, recordingId);
        final byte[] out = new byte[(int)(to - from)];
        long p = from;
        while (p < to) {
            final Map.Entry<Long, File> e = segs.floorEntry(p);
            if (e == null) {
                throw new AssertionError("no segment of recording " + recordingId + " holds position " + p);
            }
            final long segEnd = e.getKey() + e.getValue().length();
            final int len = (int)(Math.min(to, segEnd) - p);
            if (len <= 0) {
                throw new AssertionError("position " + p + " is past segment " + e.getValue());
            }
            try (FileChannel ch = FileChannel.open(e.getValue().toPath(), StandardOpenOption.READ)) {
                final ByteBuffer dst = ByteBuffer.wrap(out, (int)(p - from), len);
                long at = p - e.getKey();
                while (dst.hasRemaining()) {
                    final int r = ch.read(dst, at);
                    if (r < 0) {
                        throw new AssertionError("short read of " + e.getValue());
                    }
                    at += r;
                }
            }
            p += len;
        }
        return out;
    }

    // ------------------------------------------------------------------ host state

    /** The boot id the archive's host state file names. */
    static String hostBootId(final File archiveDir) throws IOException {
        for (final String line : Files.readAllLines(archiveDir.toPath().resolve(HOST_FILE), StandardCharsets.US_ASCII)) {
            if (line.startsWith("boot_id=")) {
                return line.substring("boot_id=".length());
            }
        }
        throw new AssertionError("no boot_id line in " + archiveDir.toPath().resolve(HOST_FILE));
    }

    /**
     * The host restarted: the host state file gets another boot id, every other line kept, the digest line computed
     * again. A directory without the file (a build without the archive boot) is left alone. Returns the new boot id,
     * or null when there was no file.
     */
    static String rewriteBootId(final File archiveDir) throws Exception {
        final Path file = archiveDir.toPath().resolve(HOST_FILE);
        if (!Files.exists(file)) {
            return null;
        }
        final String other = UUID.randomUUID().toString();
        final StringBuilder body = new StringBuilder();
        for (final String line : Files.readAllLines(file, StandardCharsets.US_ASCII)) {
            if (line.startsWith("sha256=")) {
                break;
            }
            body.append(line.startsWith("boot_id=") ? "boot_id=" + other : line).append('\n');
        }
        final byte[] covered = body.toString().getBytes(StandardCharsets.US_ASCII);
        final String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(covered));
        Files.write(file, (body + "sha256=" + digest + "\n").getBytes(StandardCharsets.US_ASCII));
        return other;
    }

    /** SHA-256 of every file directly in {@code dir} (name, content), to show a refusal changed nothing. */
    static Map<String, String> digests(final File dir) throws Exception {
        final Map<String, String> out = new TreeMap<>();
        final File[] files = dir.listFiles(File::isFile);
        if (files != null) {
            for (final File f : files) {
                if (f.getName().equals("oe-archive.lock") || f.getName().equals("archive-mark.dat")) {
                    continue;
                }
                out.put(f.getName(), HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                        .digest(Files.readAllBytes(f.toPath()))));
            }
        }
        return out;
    }

    // ------------------------------------------------------------------ the member's endpoint

    /** {@code GET path} on the member's node endpoint: {status, body}, or null while it does not answer. */
    static String[] get(final int port, final String path) {
        try {
            final HttpURLConnection c = (HttpURLConnection)URI.create("http://127.0.0.1:" + port + path).toURL()
                    .openConnection();
            c.setConnectTimeout(500);
            c.setReadTimeout(2_000);
            final int status = c.getResponseCode();
            final java.io.InputStream in = status == 200 ? c.getInputStream() : c.getErrorStream();
            return new String[]{Integer.toString(status),
                    in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8)};
        } catch (final IOException notYet) {
            return null;
        }
    }

    /** The value of the series {@code name{labels}} (labels exactly as rendered, or none), or null when absent. */
    static Long series(final String body, final String nameAndLabels) {
        for (final String line : body.split("\n")) {
            if (line.startsWith(nameAndLabels + " ")) {
                return Long.parseLong(line.substring(nameAndLabels.length() + 1).trim());
            }
        }
        return null;
    }

    /** The first {@code key=value} token of {@code key} in the first line of {@code text} that contains {@code marker}. */
    static String token(final String text, final String marker, final String key) {
        for (final String line : text.split("\n")) {
            if (line.contains(marker)) {
                final Matcher m = Pattern.compile("(?:^|\\s)" + Pattern.quote(key) + "=(\\S+)").matcher(line);
                if (m.find()) {
                    return m.group(1);
                }
            }
        }
        return null;
    }
}
