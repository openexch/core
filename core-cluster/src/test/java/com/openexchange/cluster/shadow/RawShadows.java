// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.log.LogCursor;
import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.status.RecordingPos;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.CountersReader;

import java.nio.ByteOrder;

/** Complete shadow recordings the writer would never write (kit package, core TEST sources only). */
public final class RawShadows {

    private static final long TIMEOUT_NS = 30_000_000_000L;

    private RawShadows() {
    }

    /**
     * Records {@code image} sealed at {@code sealed} under a header at {@code label}, digest over the bytes as they
     * are. {@code version} 1 leaves the image block out and says so in the header.
     *
     * @return the recording id
     */
    public static long write(final Aeron aeron, final AeronArchive archive, final int clusterId, final ProducerKind kind,
                             final int producerId, final LogCursor sealed, final LogCursor label,
                             final ShadowIdentitySource id, final byte[] image, final int version,
                             final String termLength) {
        final ShadowHeader own = header(clusterId, kind, producerId, sealed, id, image.length, 0, 1);
        final byte[] body = version == ShadowHeader.VERSION ? Digests.body(own, image) : image;
        final ShadowHeader locator = header(clusterId, kind, producerId, label, id, body.length, Digests.of(body), 1);
        final String channel = "aeron:ipc?term-length=" + termLength + "|" + ShadowAlias.PARAM
                + locator.alias().format();
        try (ExclusivePublication pub = archive.addRecordedExclusivePublication(channel, ShadowAlias.STREAM_ID)) {
            final ShadowHeader h = header(clusterId, kind, producerId, label, id, body.length, Digests.of(body),
                    pub.maxMessageLength());
            final CountersReader counters = aeron.countersReader();
            final long deadline = System.nanoTime() + TIMEOUT_NS;
            int counter;
            while ((counter = RecordingPos.findCounterIdBySession(counters, pub.sessionId(), archive.archiveId()))
                    == CountersReader.NULL_COUNTER_ID || !pub.isConnected()) {
                await(deadline, "the recording to start");
            }
            final long recordingId = RecordingPos.getRecordingId(counters, counter);
            final UnsafeBuffer hb = new UnsafeBuffer(new byte[ShadowHeader.LENGTH]);
            int crc = h.encode(hb, 0);
            if (version != ShadowHeader.VERSION) {
                hb.putInt(ShadowHeader.O_VERSION, version, ByteOrder.LITTLE_ENDIAN);
                crc = ShadowHeader.sealCrc(hb, 0);
            }
            offer(pub, hb, 0, ShadowHeader.LENGTH, deadline);
            final UnsafeBuffer bb = new UnsafeBuffer(body);
            for (int off = 0; off < body.length; off += h.chunkLength()) {
                offer(pub, bb, off, Math.min(h.chunkLength(), body.length - off), deadline);
            }
            final UnsafeBuffer tb = new UnsafeBuffer(new byte[ShadowTrailer.LENGTH]);
            ShadowTrailer.of(h, crc).encode(tb, 0);
            offer(pub, tb, 0, ShadowTrailer.LENGTH, deadline);
            while (archive.getRecordingPosition(recordingId) < pub.position()) {
                await(deadline, "the recording to reach its end");
            }
            archive.stopRecording(pub);
            while (archive.getStopPosition(recordingId) == AeronArchive.NULL_POSITION) {
                await(deadline, "the recording to stop");
            }
            return recordingId;
        }
    }

    private static ShadowHeader header(final int clusterId, final ProducerKind kind, final int producerId,
                                       final LogCursor at, final ShadowIdentitySource id, final long payloadLength,
                                       final long digest, final int chunkLength) {
        return new ShadowHeader(ShadowHeader.ENGINE_CORE, clusterId, ShadowKind.ALIGNED.code(), kind.code(), producerId, 1,
                id.genesisId(), at.logPosition(), at.leadershipTermId(), at.termBaseLogPosition(), at.clusterTime(),
                id.journalEnabled() ? 1 : 0, id.journalSeq(), payloadLength, digest, chunkLength,
                id.payloadLayoutHint());
    }

    private static void offer(final ExclusivePublication pub, final DirectBuffer buffer, final int offset,
                              final int length, final long deadline) {
        while (pub.offer(buffer, offset, length) < 0) {
            await(deadline, "an offer");
        }
    }

    private static void await(final long deadline, final String what) {
        if (System.nanoTime() > deadline) {
            throw new IllegalStateException("timed out waiting for " + what);
        }
        Thread.onSpinWait();
    }
}
