// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import org.agrona.concurrent.UnsafeBuffer;

/** The kit's payload digest of an image (this class sits in the kit package in core TEST sources only). */
public final class Digests {

    private Digests() {
    }

    /** The SHA-256-based payload digest the writer stamps into a shadow header for these payload bytes. */
    public static long of(final byte[] payload) {
        return PayloadDigest.of(new UnsafeBuffer(payload), 0, payload.length);
    }

    /** The digested payload of {@code image} under {@code label}: the image block the header implies, then the image. */
    public static byte[] body(final ShadowHeader label, final byte[] image) {
        final byte[] body = new byte[ShadowImageBlock.LENGTH + image.length];
        ShadowImageBlock.encode(resized(label, body.length, label.payloadDigest()), new UnsafeBuffer(body), 0);
        System.arraycopy(image, 0, body, ShadowImageBlock.LENGTH, image.length);
        return body;
    }

    /** {@code label} with the length and digest of {@link #body}: header, block and image all agree. */
    public static ShadowHeader sealed(final ShadowHeader label, final byte[] image) {
        final byte[] body = body(label, image);
        return resized(label, body.length, of(body));
    }

    private static ShadowHeader resized(final ShadowHeader g, final long payloadLength, final long payloadDigest) {
        return new ShadowHeader(g.engineId(), g.clusterId(), g.kind(), g.producerKind(), g.producerId(),
                g.producerSeq(), g.genesisId(), g.logPosition(), g.leadershipTermId(), g.termBaseLogPosition(),
                g.clusterTime(), g.journalEnabled(), g.journalSeq(), payloadLength, payloadDigest, g.chunkLength(),
                g.payloadLayoutHint());
    }
}
