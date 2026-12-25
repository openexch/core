// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.SnapshotEnvelope;
import com.openexchange.core.infrastructure.journal.JournalTailRig;
import io.aeron.FragmentAssembler;
import io.aeron.Subscription;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.util.Random;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * {@link RecordedImage} against a real recording: wherever the frame borders fall in the image, a changed range is
 * written over exactly its own bytes, and the recording replays as the changed image.
 */
public class RecordedImageTest {

    private static final int FRAME_PAYLOAD = 1408 - 32;
    private static final int MESSAGE = JournalTailRig.TERM / 8;
    /** The envelope header and the first 16 payload bytes. */
    private static final int HEAD = SnapshotEnvelope.HEADER_LENGTH + 16;
    private static final int TRAILER = SnapshotEnvelope.TRAILER_LENGTH;
    private static final int STREAM = 1301;
    /** What a snapshot's recording has before the image. */
    private static final byte[] MARKER = "not of the image".getBytes(java.nio.charset.StandardCharsets.US_ASCII);

    private JournalTailRig rig;

    @Before
    public void setUp() {
        rig = new JournalTailRig();
    }

    @After
    public void tearDown() {
        rig.close();
    }

    @Test
    public void aBorderInsideTheTrailer() throws Exception {
        for (int last = 1; last < TRAILER; last++) {
            check(FRAME_PAYLOAD + last, MESSAGE, 1, 2);
        }
    }

    @Test
    public void aBorderShortlyBeforeTheTrailer() throws Exception {
        check(FRAME_PAYLOAD + TRAILER, MESSAGE, 1, 1);
        check(FRAME_PAYLOAD + 20, MESSAGE, 1, 1);
    }

    /** A frame carries more than the head, so only a first message shorter than it puts a border there. */
    @Test
    public void aBorderInsideTheHead() throws Exception {
        check(HEAD - 8 + 700, HEAD - 8, 2, 1);
    }

    @Test
    public void noBorderInEither() throws Exception {
        check(700, MESSAGE, 1, 1);
        check(2 * FRAME_PAYLOAD + 700, MESSAGE, 1, 1);
    }

    /** Several messages, padding at a term's end and more than ten segment files, whose names do not sort as text. */
    @Test
    public void anImageOverManySegmentFiles() throws Exception {
        check(12 * JournalTailRig.TERM + 5, MESSAGE, 1, -1);
    }

    @Test
    public void anImageThatIsNotRecordedIsRefused() throws Exception {
        final byte[] image = image(3_000);
        final long recording = record(image, MESSAGE);
        final byte[] other = image.clone();
        other[1_500] ^= 1;
        assertThrows(AssertionError.class, () -> new RecordedImage(rig.archiveDir(), recording, other));
    }

    private void check(final int size, final int firstMessage, final int headFrames, final int tailFrames) throws Exception {
        final String at = size + " B, first message " + firstMessage;
        final byte[] image = image(size);
        final long recording = record(image, firstMessage);
        final byte[] forged = image.clone();
        for (int i = 0; i < HEAD; i++) {
            forged[i] ^= 0x5A;
        }
        for (int i = size - TRAILER; i < size; i++) {
            forged[i] ^= 0x5A;
        }
        final RecordedImage recorded = new RecordedImage(rig.archiveDir(), recording, image);
        assertEquals(at + ": frames of the head", headFrames, recorded.write(forged, 0, HEAD));
        final int tail = recorded.write(forged, size - TRAILER, TRAILER);
        assertTrue(at + ": frames of the trailer " + tail, tailFrames < 0 || tail == tailFrames);
        final byte[] replayed = replay(recording);
        assertEquals(at, MARKER.length + size, replayed.length);
        assertArrayEquals(at, forged, java.util.Arrays.copyOfRange(replayed, MARKER.length, replayed.length));
        assertArrayEquals(at + ": the marker before it", MARKER, java.util.Arrays.copyOf(replayed, MARKER.length));
    }

    private static byte[] image(final int size) {
        final byte[] b = new byte[size];
        new Random(size).nextBytes(b);
        return b;
    }

    /** Records a marker message, then the image in messages as a snapshot sends it. */
    private long record(final byte[] image, final int firstMessage) {
        final JournalTailRig.Writer writer = rig.writer(STREAM, "aeron:ipc?term-length=64k|mtu=1408");
        writer.append(new UnsafeBuffer(MARKER));
        for (int from = 0, n; from < image.length; from += n) {
            n = Math.min(image.length - from, from == 0 ? firstMessage : MESSAGE);
            writer.append(new UnsafeBuffer(image, from, n));
        }
        writer.stop();
        return writer.recordingId;
    }

    private byte[] replay(final long recording) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final long[] end = {0};
        final FragmentAssembler assembler = new FragmentAssembler((buffer, offset, length, header) -> {
            final byte[] b = new byte[length];
            buffer.getBytes(offset, b);
            out.writeBytes(b);
        });
        final long stop = rig.archive().getStopPosition(recording);
        try (Subscription sub = rig.archive().replay(recording, 0, stop, "aeron:ipc", STREAM + 1)) {
            final long deadline = System.nanoTime() + 20_000_000_000L;
            while (end[0] < stop) {
                sub.poll((buffer, offset, length, header) -> {
                    assembler.onFragment(buffer, offset, length, header);
                    end[0] = header.position();
                }, 64);
                assertTrue("replayed in time", System.nanoTime() < deadline);
            }
        }
        return out.toByteArray();
    }
}
