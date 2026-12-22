// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.NodeReadiness;
import com.openexchange.cluster.shadow.LogicalShadow;
import com.openexchange.cluster.shadow.ProducerKind;
import com.openexchange.cluster.shadow.ShadowCatalog;
import com.openexchange.cluster.shadow.ShadowCounters;
import com.openexchange.cluster.shadow.ShadowEntry;
import com.openexchange.cluster.shadow.ShadowHeader;
import com.openexchange.cluster.shadow.ShadowHousekeeping;
import com.openexchange.cluster.shadow.ShadowKind;
import com.openexchange.cluster.shadow.ShadowVerdicts;
import com.openexchange.core.infrastructure.metrics.CoreMetricsBody;
import com.openexchange.core.infrastructure.metrics.CoreNodeMetrics;
import io.aeron.archive.client.AeronArchive;
import org.junit.Test;

import java.io.File;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** Which images the metrics page names, and that one image or a stub never reads as a comparison. */
public class ShadowImageMetricsTest {

    private static final int F = ProducerKind.FOLLOWER.code();
    private static final int R = ProducerKind.REPLICA.code();
    private static final String NONE = "core_snapshot_images_position -1\n";

    private static ShadowEntry image(final int producerKind, final int producerId, final long position,
                                     final long digest, final long journalSeq, final ShadowKind kind,
                                     final ShadowEntry.State state) {
        final ShadowHeader header = new ShadowHeader(ShadowHeader.ENGINE_CORE, 1, kind.code(), producerKind, producerId,
                1, 7, position, 0, 0, 1_000, 1, journalSeq, 64, digest, 1_024, 0);
        return new ShadowEntry(1, position + producerId, 0, 1_024, "aeron:ipc", null, header, null, 0, null, state,
                null, -1);
    }

    private static ShadowEntry verified(final int producerKind, final int producerId, final long position,
                                        final long digest) {
        return image(producerKind, producerId, position, digest, 5, ShadowKind.ALIGNED, ShadowEntry.State.VERIFIED);
    }

    private static LogicalShadow at(final long position, final boolean conflict, final ShadowEntry... copies) {
        return new LogicalShadow(ShadowHeader.ENGINE_CORE, 1, 7, position, List.of(copies), conflict);
    }

    private static ShadowCatalog.Scan scan(final List<LogicalShadow> verified, final List<LogicalShadow> conflicts) {
        return new ShadowCatalog.Scan(List.of(), verified, verified, conflicts, 0, Map.of(), true, 0, null, 0);
    }

    private static List<String> series(final String text) {
        return text.lines().filter(l -> !l.startsWith("#")).toList();
    }

    @Test
    public void noImageAndOneProducersImagesAreNoComparison() {
        assertTrue(ShadowImageMetrics.render(null, -1).endsWith(NONE));
        assertTrue(ShadowImageMetrics.render(scan(List.of(), List.of()), -1).endsWith(NONE));
        // attested by the any-verified rule: still one producer, whatever the number of its copies
        final ShadowCatalog.Scan one = scan(List.of(at(8_192, false, verified(F, 1, 8_192, 9),
                verified(F, 1, 8_192, 9))), List.of());
        assertTrue(ShadowImageMetrics.render(one, 8_192).endsWith(NONE));
    }

    @Test
    public void theAttestedPositionNamesEachProducersDigest() {
        final ShadowCatalog.Scan scan = scan(List.of(
                at(16_384, false, verified(R, 0, 16_384, 3)),
                at(8_192, false, verified(F, 1, 8_192, -1), verified(R, 0, 8_192, -1))), List.of());
        assertEquals(List.of("core_snapshot_images_position 8192", "core_snapshot_images_conflict 0",
                        "core_snapshot_image_digest{producer=\"F1\",copy=\"0\"} 18446744073709551615",
                        "core_snapshot_image_digest{producer=\"R0\",copy=\"0\"} 18446744073709551615"),
                series(ShadowImageMetrics.render(scan, 8_192)));
        // not attested by this member: its own rule did not accept the pair
        assertTrue(ShadowImageMetrics.render(scan, -1).endsWith(NONE));
    }

    @Test
    public void aCopyThatWasNotReadInFullOrIsNotAlignedIsNoWitness() {
        final ShadowEntry unread = image(R, 0, 8_192, 9, 5, ShadowKind.ALIGNED, ShadowEntry.State.COMPLETE);
        final ShadowEntry cadence = image(R, 0, 8_192, 9, 5, ShadowKind.CADENCE, ShadowEntry.State.VERIFIED);
        for (final ShadowEntry other : List.of(unread, cadence)) {
            final ShadowCatalog.Scan scan = scan(List.of(at(8_192, false, verified(F, 1, 8_192, 9), other)), List.of());
            assertTrue(ShadowImageMetrics.render(scan, 8_192).endsWith(NONE));
        }
    }

    @Test
    public void aNewerConflictIsNamedAndAnOlderOneIsNot() {
        final LogicalShadow agreed = at(8_192, false, verified(F, 1, 8_192, 9), verified(R, 0, 8_192, 9));
        final LogicalShadow conflict = at(16_384, true,
                image(F, 1, 16_384, 1, 5, ShadowKind.ALIGNED, ShadowEntry.State.CONFLICT),
                image(R, 0, 16_384, 2, 5, ShadowKind.ALIGNED, ShadowEntry.State.CONFLICT));
        assertEquals(List.of("core_snapshot_images_position 16384", "core_snapshot_images_conflict 1",
                        "core_snapshot_image_digest{producer=\"F1\",copy=\"0\"} 1",
                        "core_snapshot_image_digest{producer=\"R0\",copy=\"0\"} 2"),
                series(ShadowImageMetrics.render(scan(List.of(agreed), List.of(conflict)), 8_192)));
        final LogicalShadow old = at(4_096, true,
                image(F, 1, 4_096, 1, 5, ShadowKind.ALIGNED, ShadowEntry.State.CONFLICT),
                image(R, 0, 4_096, 2, 5, ShadowKind.ALIGNED, ShadowEntry.State.CONFLICT));
        assertTrue(ShadowImageMetrics.render(scan(List.of(agreed), List.of(old)), 8_192)
                .contains("\ncore_snapshot_images_position 8192\n"));
    }

    /** Equal state at a different journal position is a conflict of the catalog: the digests alone do not say so. */
    @Test
    public void aConflictWithEqualDigestsSaysSo() {
        final LogicalShadow conflict = at(8_192, true,
                image(F, 1, 8_192, 9, 5, ShadowKind.ALIGNED, ShadowEntry.State.CONFLICT),
                image(R, 0, 8_192, 9, 6, ShadowKind.ALIGNED, ShadowEntry.State.CONFLICT));
        assertTrue(ShadowImageMetrics.render(scan(List.of(), List.of(conflict)), -1)
                .contains("\ncore_snapshot_images_conflict 1\n"));
    }

    /** The page of a member: nothing before its housekeeping exists, then what its floor last scanned. */
    @Test
    public void theMembersPageCarriesTheImages() {
        final MemberShadowHousekeeping housekeeping = new MemberShadowHousekeeping(new File("unused"),
                new AeronArchive.Context(), 1, SnapshotModeSettings.defaults(), new SnapshotModeCounters(),
                new ShadowCounters(), new ShadowVerdicts(), new ShadowHousekeeping.Counters(), () -> 7L, t -> { });
        final MemberShadowHousekeeping[] wired = {null};
        final MemberShadowProducer producer = new MemberShadowProducer(new MemberShadowProducer.Host(SnapshotMode.SHADOW,
                null, new NodeReadiness(), () -> true, () -> null, () -> null, () -> false, () -> 0L, () -> 0L,
                () -> false, () -> wired[0], () -> null, 1_000L));
        final CoreMetricsBody body = new CoreMetricsBody(new CoreNodeMetrics());
        producer.metrics(body);
        assertTrue(!body.render().contains("core_snapshot_images_position"));
        wired[0] = housekeeping;
        assertTrue(body.render().contains(NONE));
        housekeeping.floor().observe(scan(List.of(), List.of(at(8_192, true,
                image(F, 1, 8_192, 1, 5, ShadowKind.ALIGNED, ShadowEntry.State.CONFLICT),
                image(R, 0, 8_192, 2, 5, ShadowKind.ALIGNED, ShadowEntry.State.CONFLICT)))));
        final String text = body.render();
        assertTrue(text, text.contains("\ncore_snapshot_images_position 8192\n"));
        assertTrue(text, text.contains("\ncore_snapshot_image_digest{producer=\"R0\",copy=\"0\"} 2\n"));
    }
}
