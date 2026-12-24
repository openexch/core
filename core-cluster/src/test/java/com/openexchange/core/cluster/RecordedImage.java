// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import io.aeron.logbuffer.FrameDescriptor;
import io.aeron.protocol.DataHeaderFlyweight;
import org.agrona.BitUtil;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

/**
 * Where the bytes of a snapshot image are in the segment files of its recording. The image is the payload of many data
 * frames, so any range of it can lie across a frame border, or across two segment files: a write follows the frames.
 */
final class RecordedImage {

    /** {@code length} payload bytes at {@code fileOffset} of {@code file}, at {@code at} of the recording's payload. */
    private record Run(File file, long fileOffset, int at, int length) {
    }

    private final List<Run> runs = new ArrayList<>();
    private final int start;
    private final int length;

    /** Finds {@code image}, which must be there exactly once, in recording {@code recordingId} (from position 0). */
    RecordedImage(final File archiveDir, final long recordingId, final byte[] image) throws IOException {
        final String prefix = recordingId + "-";
        final File[] segments = archiveDir.listFiles((d, n) -> n.startsWith(prefix) && n.endsWith(".rec"));
        if (segments == null || segments.length == 0) {
            throw new AssertionError("no segment file of recording " + recordingId + " in " + archiveDir);
        }
        Arrays.sort(segments, Comparator.comparingLong(f -> Long.parseLong(
                f.getName().substring(prefix.length(), f.getName().length() - ".rec".length()))));
        final ByteArrayOutputStream payload = new ByteArrayOutputStream();
        for (final File segment : segments) {
            final byte[] all = Files.readAllBytes(segment.toPath());
            final ByteBuffer frames = ByteBuffer.wrap(all).order(ByteOrder.LITTLE_ENDIAN);
            int frame = 0;
            while (frame + DataHeaderFlyweight.HEADER_LENGTH <= all.length) {
                final int frameLength = frames.getInt(frame);
                if (frameLength <= 0) {
                    break; // the end of the recording
                }
                if ((frames.getShort(frame + DataHeaderFlyweight.TYPE_FIELD_OFFSET) & 0xFFFF) == DataHeaderFlyweight.HDR_TYPE_DATA) {
                    final int data = frame + DataHeaderFlyweight.HEADER_LENGTH;
                    final int bytes = frameLength - DataHeaderFlyweight.HEADER_LENGTH;
                    runs.add(new Run(segment, data, payload.size(), bytes));
                    payload.write(all, data, bytes);
                }
                frame += BitUtil.align(frameLength, FrameDescriptor.FRAME_ALIGNMENT);
            }
        }
        final byte[] recorded = payload.toByteArray();
        start = indexOf(recorded, image, 0);
        if (start < 0 || indexOf(recorded, image, start + 1) >= 0) {
            throw new AssertionError("the image (" + image.length + " B) is " + (start < 0 ? "not" : "more than once")
                    + " in recording " + recordingId + " (" + recorded.length + " B in " + runs.size() + " frames)");
        }
        length = image.length;
    }

    /** Writes {@code image[from..from + count)} over the recorded bytes; returns the number of frames written to. */
    int write(final byte[] image, final int from, final int count) throws IOException {
        if (image.length != length || from < 0 || count < 1 || from + count > length) {
            throw new IllegalArgumentException("range " + from + " + " + count + " of an image of " + image.length
                    + " B, recorded " + length);
        }
        final int first = start + from;
        final int end = first + count;
        int frames = 0;
        for (final Run run : runs) {
            final int lo = Math.max(first, run.at);
            final int hi = Math.min(end, run.at + run.length);
            if (lo < hi) {
                try (RandomAccessFile f = new RandomAccessFile(run.file, "rw")) {
                    f.seek(run.fileOffset + lo - run.at);
                    f.write(image, lo - start, hi - lo);
                    f.getFD().sync();
                }
                frames++;
            }
        }
        return frames;
    }

    private static int indexOf(final byte[] hay, final byte[] needle, final int from) {
        for (int i = from; i + needle.length <= hay.length; i++) {
            if (Arrays.equals(hay, i, i + needle.length, needle, 0, needle.length)) {
                return i;
            }
        }
        return -1;
    }
}
