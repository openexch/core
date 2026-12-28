// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.member.ShadowRestore;
import com.openexchange.cluster.SnapshotEnvelope;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.ConfigDecision;
import org.agrona.ExpandableArrayBuffer;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * {@code core_snapshot_feed_cursor} after a full-image restore: the feed cursor the loaded image holds (decoded from the
 * image bytes on their own), never the writer's later live cursor, and unchanged by entries the restored node applies
 * after the image until it takes a snapshot of its own. Off the cluster ({@code cluster} is null, so the position reads
 * -1); {@code FeedStateRestoreClusterTest} checks the taken and restored values on a real cluster.
 */
public class SnapshotFeedCursorRestoreTest {

    private static final long NOW = 1_700_000_000_000L;

    private static CoreClusteredService service() {
        final CoreClusteredService s = ApplierParityRig.bound(new CoreClusteredService());
        s.failFast = () -> { };
        s.engine().setEventSink(new SnapshotEnvelopeAdoptionTest.NoopSink());
        return s;
    }

    /** An ME BUMP record at {@code journalSeq}: the next feed entry, moves the cursor by one. */
    private static void bump(final CoreEngine engine, final long journalSeq) {
        assertTrue("BUMP at " + journalSeq + " applies", engine.onMeEngineConfig(100 + journalSeq, journalSeq,
                V3Genesis.GENESIS_ID, journalSeq, V3Genesis.ME_BEHAVIOR, V3Genesis.ME_CAPACITY, V3Genesis.ME_MAX_WIRE,
                ConfigDecision.BUMP, NOW, id -> { }));
    }

    private static String feedCursorSeries(final CoreClusteredService s) {
        return ServiceProbe.seriesValue(ServiceProbe.nodeMetricsText(s), "core_snapshot_feed_cursor");
    }

    private static String feedEpochSeries(final CoreClusteredService s) {
        return ServiceProbe.seriesValue(ServiceProbe.nodeMetricsText(s), "core_snapshot_feed_epoch");
    }

    /** The feed cursor inside {@code image}, decoded into a fresh engine without the service. */
    private static long cursorInside(final ExpandableArrayBuffer image, final int length) {
        final ShadowRestore.Peek peek = ShadowRestore.peek(image, length);
        final CoreEngine fresh = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        fresh.setEventSink(new RecordingCoreSink());
        BalanceSnapshotCodec.deserialize(image, peek.payloadOffset(), peek.payloadLength(), fresh);
        return fresh.feed().lastAppliedJournalSeq();
    }

    @Test
    public void aRestoreReportsTheCursorInsideTheImageAndLaterAppliesDoNotMoveIt() {
        final CoreClusteredService writer = service();
        V3Genesis.boot(writer.engine(), NOW); // FRESH at journalSeq 1
        for (long js = 2; js <= 4; js++) {
            bump(writer.engine(), js);
        }
        final ExpandableArrayBuffer image = new ExpandableArrayBuffer();
        final int length = CoreClusteredService.encodeSnapshot(writer.engine(), image, new SnapshotEnvelope());
        // the writer moves on after the image: the image (and any restore of it) must not see this
        bump(writer.engine(), 5);
        bump(writer.engine(), 6);
        assertEquals(6L, writer.engine().feed().lastAppliedJournalSeq());
        final long inside = cursorInside(image, length);
        assertEquals("the image holds the cursor at serialize time", 4L, inside);

        final CoreClusteredService reader = service();
        assertEquals("before any snapshot the feed cursor reads -1", "-1", feedCursorSeries(reader));
        assertEquals("before any snapshot the feed epoch reads -1", "-1", feedEpochSeries(reader));
        reader.restoreFromImage(image, length);
        assertEquals(4L, reader.engine().feed().lastAppliedJournalSeq());
        assertEquals("the restored feed cursor is the one inside the image", Long.toString(inside),
                feedCursorSeries(reader));
        assertEquals("the cursor's epoch is the image's bound ME epoch", Long.toString(V3Genesis.GENESIS_ID),
                feedEpochSeries(reader));

        // the restored node applies the next entries: its live cursor moves, the snapshot's does not
        bump(reader.engine(), 5);
        bump(reader.engine(), 6);
        bump(reader.engine(), 7);
        assertEquals(7L, reader.engine().feed().lastAppliedJournalSeq());
        assertEquals("later applies do not move the snapshot feed cursor", "4", feedCursorSeries(reader));
        assertEquals(Long.toString(V3Genesis.GENESIS_ID), feedEpochSeries(reader));
    }

    @Test
    public void anImageBeforeTheBindReportsCursorZeroAndNoEpoch() {
        final CoreClusteredService writer = service();
        V3Genesis.adopt(writer.engine(), NOW); // genesis recorded, feed unbound
        final ExpandableArrayBuffer image = new ExpandableArrayBuffer();
        final int length = CoreClusteredService.encodeSnapshot(writer.engine(), image, new SnapshotEnvelope());
        final CoreClusteredService reader = service();
        reader.restoreFromImage(image, length);
        assertEquals("a full image with an unbound feed holds cursor 0", "0", feedCursorSeries(reader));
        assertEquals("an unbound feed has no epoch", "-1", feedEpochSeries(reader));
    }
}
