// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.metrics;

import java.io.InputStream;
import java.util.TreeSet;
import javax.xml.parsers.DocumentBuilderFactory;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** The service-thread cost histogram and its Prometheus rendering, off the cluster. */
public class CoreNodeMetricsTest {

    private static int bucketOf(final long nanos) {
        int i = 0;
        while (i < CoreNodeMetrics.BUCKET_UPPER_NS.length && nanos > CoreNodeMetrics.BUCKET_UPPER_NS[i]) {
            i++;
        }
        return i;
    }

    @Test
    public void thresholdsFallOnExactBucketBoundaries() {
        final CoreNodeMetrics m = new CoreNodeMetrics(0);
        m.recordMessage(1, 5_000L, 100L, 10L);        // exactly 5 us: le="0.000005" bucket
        m.recordMessage(1, 5_001L, 100L, 11L);        // just over: next bucket
        m.recordMessage(1, 250L, 100L, 12L);          // first bucket
        m.recordMessage(1, 20_000_000_000L, 100L, 13L); // beyond the ladder: +Inf slot
        final CoreNodeMetrics.Histogram h = m.dispatch();
        assertEquals(1, h.bucketCount(bucketOf(5_000L)));
        assertEquals(bucketOf(5_000L) + 1, bucketOf(5_001L));
        assertEquals(1, h.bucketCount(bucketOf(5_001L)));
        assertEquals(1, h.bucketCount(0));
        assertEquals(1, h.bucketCount(CoreNodeMetrics.BUCKETS - 1));
        assertEquals(4, h.count());
        assertEquals(5_000L + 5_001L + 250L + 20_000_000_000L, h.sumNanos());
        assertEquals(20_000_000_000L, h.maxNanos());
        assertEquals("0.000005", CoreNodeMetrics.BUCKET_LE[bucketOf(5_000L)]);
        assertEquals("0.00005", CoreNodeMetrics.BUCKET_LE[bucketOf(50_000L)]);
        assertEquals("10", CoreNodeMetrics.BUCKET_LE[CoreNodeMetrics.BUCKET_LE.length - 1]);
    }

    @Test
    public void perTemplateCostAndOutOfRangeTemplatesShareTheOtherSlot() {
        final CoreNodeMetrics m = new CoreNodeMetrics(0);
        m.recordMessage(1, 1_000L, 10L, 1L);
        m.recordMessage(1, 3_000L, 10L, 2L);
        m.recordMessage(5, 7_000L, 10L, 3L);
        m.recordMessage(999, 9_000L, 10L, 4L);
        m.recordMessage(-1, 11_000L, 10L, 5L);
        assertEquals(2, m.templateCount(1));
        assertEquals(4_000L, m.templateSumNanos(1));
        assertEquals(3_000L, m.templateMaxNanos(1));
        assertEquals(1, m.templateCount(5));
        assertEquals(2, m.templateCount(CoreNodeMetrics.OTHER_SLOT));
        assertEquals(11_000L, m.templateMaxNanos(CoreNodeMetrics.OTHER_SLOT));
        assertEquals(5L, m.lastLogPosition());
        assertEquals(5, m.dispatch().count());
        assertEquals(5, m.drain().count());
    }

    @Test
    public void samplingShiftRecordsOneInTwoToTheShift() {
        final CoreNodeMetrics every = new CoreNodeMetrics(0);
        for (int i = 0; i < 8; i++) {
            assertTrue(every.shouldSample());
        }
        final CoreNodeMetrics quarter = new CoreNodeMetrics(2);
        int sampled = 0;
        for (int i = 0; i < 16; i++) {
            if (quarter.shouldSample()) {
                sampled++;
            }
        }
        assertEquals(4, sampled);
        assertEquals(2, quarter.sampleShift());
    }

    /** The time belongs to the change: a leader that is told its role again was still elected when it was. */
    @Test
    public void roleSinceIsTheTimeOfTheLastChangeOfRole() {
        final CoreNodeMetrics m = new CoreNodeMetrics(0);
        assertEquals(-1, m.role());
        assertEquals(-1L, m.roleSinceMs());
        m.setRole(0, 1_000L);
        m.setRole(2, 2_000L);
        m.setRole(2, 3_000L);
        assertEquals(2, m.role());
        assertEquals(2_000L, m.roleSinceMs());
        // the leader of the next term too: an election ends every role, so it was a follower in between
        m.setRole(0, 4_000L);
        m.setRole(2, 5_000L);
        assertEquals(5_000L, m.roleSinceMs());
    }

    @Test
    public void roleSinceIsRendered() {
        final CoreNodeMetrics m = new CoreNodeMetrics(0);
        final CoreMetricsBody body = new CoreMetricsBody(m);
        assertTrue(body.render(), body.render().contains("\ncore_cluster_role_since_ms -1\n"));
        m.setRole(2, 1_798_000_000_123L);
        final String text = body.render();
        assertTrue(text, text.contains("# TYPE core_cluster_role_since_ms gauge\n"));
        assertTrue(text, text.contains("\ncore_cluster_role_since_ms 1798000000123\n"));
    }

    @Test(expected = IllegalArgumentException.class)
    public void sampleShiftOutsideRangeIsRefused() {
        new CoreNodeMetrics(17);
    }

    @Test
    public void publishSequenceAdvancesEveryPublishEveryMessagesAndOnTimerDrain() {
        final CoreNodeMetrics m = new CoreNodeMetrics(0);
        final long before = m.acquire();
        for (int i = 0; i < CoreNodeMetrics.PUBLISH_EVERY - 1; i++) {
            m.recordMessage(1, 1L, 1L, i);
        }
        assertEquals(before, m.acquire());
        m.recordMessage(1, 1L, 1L, 99L);
        assertEquals(before + 1, m.acquire());
        m.recordTimerDrain(5L);
        assertEquals(before + 2, m.acquire());
    }

    /** Every message of the schema file is counted under its own id, and an id above them under "other". */
    @Test
    public void everyMessageOfTheSchemaHasItsOwnLabel() throws Exception {
        final TreeSet<Integer> ids = new TreeSet<>();
        try (InputStream in = getClass().getClassLoader().getResourceAsStream("sbe/money-schema.xml")) {
            final DocumentBuilderFactory f = DocumentBuilderFactory.newInstance();
            f.setNamespaceAware(true);
            final NodeList messages = f.newDocumentBuilder().parse(in).getElementsByTagNameNS("*", "message");
            for (int i = 0; i < messages.getLength(); i++) {
                ids.add(Integer.parseInt(((Element) messages.item(i)).getAttribute("id")));
            }
        }
        assertTrue("messages of the schema: " + ids.size(), ids.size() > 70);
        assertEquals("the table ends at the highest message", (int) ids.last(), CoreNodeMetrics.HIGHEST_TEMPLATE_ID);
        final CoreNodeMetrics m = new CoreNodeMetrics(0);
        for (final int id : ids) {
            m.recordMessage(id, 1_000L * id, 0L, id);
        }
        final String own = new CoreMetricsBody(m).render();
        for (final int id : ids) {
            final String label = "{template=\"" + id + "\"} ";
            assertTrue("count of " + id, own.contains("core_apply_template_dispatch_count" + label + "1\n"));
            assertTrue("sum of " + id, own.contains("core_apply_template_dispatch_seconds_sum" + label));
            assertTrue("worst of " + id, own.contains("core_apply_template_dispatch_max_seconds" + label));
            assertEquals("cost of " + id, 1_000L * id, m.templateSumNanos(id));
        }
        assertFalse(own, own.contains("template=\"other\""));
        for (final int id : new int[] {-1, ids.last() + 1, 65_535}) {
            m.recordMessage(id, 7L, 0L, 1L);
        }
        final String all = new CoreMetricsBody(m).render();
        assertTrue(all, all.contains("core_apply_template_dispatch_count{template=\"other\"} 3\n"));
        assertFalse(all, all.contains("template=\"" + (ids.last() + 1) + "\""));
        for (final int id : ids) {
            assertEquals("count of " + id, 1L, m.templateCount(id));
        }
    }

    @Test
    public void rendersPrometheusTextWithHistogramsTemplatesAndSnapshotSeries() {
        final CoreNodeMetrics m = new CoreNodeMetrics(0);
        m.setRole(2);
        m.setMemberId(1);
        m.recordMessage(1, 4_000L, 500L, 77L);
        m.recordMessage(3, 60_000L, 500L, 78L);
        m.recordTimerDrain(900L);
        final CoreMetricsBody body = new CoreMetricsBody(m)
                .counter("core_test_total", "A counter", () -> 42L)
                .gauge("core_test_gauge", "A gauge", () -> -7L);
        String out = body.render();
        assertTrue(out, out.contains("# TYPE core_test_total counter\ncore_test_total 42\n"));
        assertTrue(out, out.contains("# TYPE core_test_gauge gauge\ncore_test_gauge -7\n"));
        assertTrue(out, out.contains("core_cluster_role 2\n"));
        assertTrue(out, out.contains("core_member_id 1\n"));
        assertTrue(out, out.contains("core_log_position 78\n"));
        assertTrue(out, out.contains("core_apply_sample_shift 0\n"));
        assertTrue(out, out.contains("# TYPE core_apply_dispatch_seconds histogram\n"));
        // 4 us is <= 5 us; 60 us is > 50 us, so the 5 us bucket holds 1 and the 50 us bucket still 1
        assertTrue(out, out.contains("core_apply_dispatch_seconds_bucket{le=\"0.000005\"} 1\n"));
        assertTrue(out, out.contains("core_apply_dispatch_seconds_bucket{le=\"0.00005\"} 1\n"));
        assertTrue(out, out.contains("core_apply_dispatch_seconds_bucket{le=\"0.0001\"} 2\n"));
        assertTrue(out, out.contains("core_apply_dispatch_seconds_bucket{le=\"+Inf\"} 2\n"));
        assertTrue(out, out.contains("core_apply_dispatch_seconds_count 2\n"));
        assertTrue(out, out.contains("core_apply_dispatch_seconds_max 6.0E-5\n"));
        assertTrue(out, out.contains("core_apply_drain_seconds_count 2\n"));
        assertTrue(out, out.contains("core_timer_drain_seconds_count 1\n"));
        assertTrue(out, out.contains("core_apply_template_dispatch_count{template=\"1\"} 1\n"));
        assertTrue(out, out.contains("core_apply_template_dispatch_count{template=\"3\"} 1\n"));
        assertFalse(out, out.contains("template=\"2\""));
        assertTrue(out, out.contains("core_snapshot_age_seconds -1\n"));
        assertTrue(out, out.contains("core_snapshot_last_bytes -1\n"));
        assertTrue(out, out.contains("core_snapshot_last_record_seconds -1\n"));
        assertTrue(out, out.contains("core_snapshot_max_journal_wait_seconds -1\n"));
        assertTrue(out, out.contains("core_snapshot_feed_cursor -1\n"));
        assertTrue(out, out.contains("core_snapshot_feed_epoch -1\n"));

        m.stampSnapshotJournalWait(4_000_000L);
        m.stampSnapshotJournalWait(500_000L);
        m.stampSnapshot(System.currentTimeMillis(), 178_537L, 22L, 8_000_000L, 1_000_000L, 17_000_000L, 261_856L,
                3_613_310_092L, 4_711L, 0x5EEDL);
        out = body.render();
        assertTrue(out, out.contains("core_snapshot_age_seconds 0\n"));
        assertTrue(out, out.contains("core_snapshot_last_bytes 178537\n"));
        assertTrue(out, out.contains("core_snapshot_last_chunks 22\n"));
        assertTrue(out, out.contains("core_snapshot_last_log_position 261856\n"));
        assertTrue(out, out.contains("core_snapshot_last_serialize_seconds 0.008\n"));
        assertTrue(out, out.contains("core_snapshot_last_record_seconds 0.017\n"));
        assertTrue(out, out.contains("# TYPE core_snapshot_last_journal_wait_seconds gauge\n"));
        assertTrue(out, out.contains("core_snapshot_last_journal_wait_seconds 5.0E-4\n"));
        assertTrue(out, out.contains("core_snapshot_max_journal_wait_seconds 0.004\n"));
        assertTrue(out, out.contains("# TYPE core_snapshot_state_hash gauge\ncore_snapshot_state_hash 3613310092\n"));
        assertTrue(out, out.contains("# TYPE core_snapshot_feed_cursor gauge\ncore_snapshot_feed_cursor 4711\n"));
        assertTrue(out, out.contains("# TYPE core_snapshot_feed_epoch gauge\ncore_snapshot_feed_epoch 24301\n"));
    }

    @Test
    public void theHashSeriesIsOmittedUntilAHashIsKnownAndAStubSnapshotStampsNone() {
        final CoreNodeMetrics m = new CoreNodeMetrics(0);
        final CoreMetricsBody body = new CoreMetricsBody(m);
        String out = body.render();
        assertFalse(out, out.contains("core_snapshot_state_hash"));
        assertTrue(out, out.contains("core_snapshot_last_log_position -1\n"));

        m.stampSnapshot(System.currentTimeMillis(), 120L, 1L, 1L, 1L, 0L, 4_096L, 77L, 3L, 9L);
        out = body.render();
        assertTrue(out, out.contains("core_snapshot_state_hash 77\n"));

        // a stub names where the state lives; it carries no state to hash, so the series goes away
        assertTrue(out, out.contains("core_snapshot_feed_cursor 3\n"));
        m.stampSnapshot(System.currentTimeMillis(), 90L, 1L, 1L, 1L, 0L, 8_192L, CoreNodeMetrics.UNKNOWN_HASH,
                CoreNodeMetrics.UNKNOWN_FEED_CURSOR, CoreNodeMetrics.UNKNOWN_FEED_EPOCH);
        out = body.render();
        assertTrue(out, out.contains("core_snapshot_last_log_position 8192\n"));
        assertFalse(out, out.contains("core_snapshot_state_hash"));
        // ... and no feed cursor: the earlier full image's cursor must not be paired with the stub's position
        assertTrue(out, out.contains("core_snapshot_feed_cursor -1\n"));
        assertTrue(out, out.contains("core_snapshot_feed_epoch -1\n"));
    }

    @Test
    public void aRestoreStampsThePairButNotTheAgeOrSize() {
        final CoreNodeMetrics m = new CoreNodeMetrics(0);
        m.stampRestoredSnapshot(14_848L, 0xFFFF_FFFFL, 12L, 0L);
        final String out = new CoreMetricsBody(m).render();
        assertTrue(out, out.contains("core_snapshot_feed_cursor 12\n"));
        assertTrue("an unbound feed reports no epoch: " + out, out.contains("core_snapshot_feed_epoch -1\n"));
        assertTrue(out, out.contains("core_snapshot_last_log_position 14848\n"));
        assertTrue(out, out.contains("core_snapshot_state_hash 4294967295\n"));
        assertTrue("this node took no snapshot: " + out, out.contains("core_snapshot_age_seconds -1\n"));
        assertTrue(out, out.contains("core_snapshot_last_bytes -1\n"));
    }

    @Test
    public void theHelpTextPromisesOnlyWhatAStubRestoreDelivers() {
        final String out = new CoreMetricsBody(new CoreNodeMetrics(0)).render();
        // a stub restore stamps nothing, so the position names a snapshot taken or a FULL image restored
        assertTrue(out, out.contains("# HELP core_snapshot_last_log_position Cluster log position of the last snapshot "
                + "this node took, or restored a full image from (-1 = never)\n"));
        final CoreNodeMetrics m = new CoreNodeMetrics(0);
        m.stampRestoredSnapshot(1L, 2L, 0L, 0L);
        final String hashed = new CoreMetricsBody(m).render();
        // the hash covers the codec layout too: two builds with different layouts differ at equal state
        assertTrue(hashed, hashed.contains("# HELP core_snapshot_state_hash CRC32C of the payload of the snapshot at "
                + "core_snapshot_last_log_position, unsigned decimal; equal on every healthy member running the same "
                + "snapshot layout\n"));
    }

    @Test
    public void aStampedIdentityIsImmutableAndReplacedAsOneReference() {
        final CoreNodeMetrics m = new CoreNodeMetrics(0);
        assertEquals(-1L, m.snapshotIdentity().logPosition());
        assertFalse(m.snapshotIdentity().hasHash());
        assertEquals(CoreNodeMetrics.UNKNOWN_FEED_CURSOR, m.snapshotIdentity().feedCursor());
        m.stampRestoredSnapshot(100L, 5L, 9L, 3L);
        final CoreNodeMetrics.SnapshotIdentity first = m.snapshotIdentity();
        m.stampSnapshot(1L, 1L, 1L, 1L, 1L, 1L, 200L, 6L, 10L, 4L);
        assertEquals("a holder already read never changes", 100L, first.logPosition());
        assertEquals(5L, first.stateHash());
        assertEquals(9L, first.feedCursor());
        assertEquals(3L, first.feedEpoch());
        assertEquals(200L, m.snapshotIdentity().logPosition());
        assertEquals(6L, m.snapshotIdentity().stateHash());
        assertEquals(10L, m.snapshotIdentity().feedCursor());
        assertEquals(4L, m.snapshotIdentity().feedEpoch());
        assertEquals(200L, m.lastSnapshotLogPosition());
    }

    @Test
    public void aScraperNeverSeesAPositionPairedWithAnotherSnapshotsHash() throws Exception {
        final CoreNodeMetrics m = new CoreNodeMetrics(0);
        final int stamps = 200_000;
        final java.util.concurrent.atomic.AtomicReference<String> torn = new java.util.concurrent.atomic.AtomicReference<>();
        final java.util.concurrent.atomic.AtomicBoolean done = new java.util.concurrent.atomic.AtomicBoolean();
        final Thread scraper = new Thread(() -> {
            while (!done.get() && torn.get() == null) {
                final CoreNodeMetrics.SnapshotIdentity id = m.snapshotIdentity();
                if (id.logPosition() >= 0 && (id.stateHash() != (id.logPosition() * 31) % 0xFFFF_FFFFL
                        || id.feedCursor() != id.logPosition() / 2 || id.feedEpoch() != id.logPosition() + 7)) {
                    torn.set(id.toString());
                }
            }
        });
        scraper.start();
        for (long p = 1; p <= stamps; p++) {
            if ((p & 1) == 0) {
                m.stampSnapshot(1L, 1L, 1L, 1L, 1L, 1L, p, (p * 31) % 0xFFFF_FFFFL, p / 2, p + 7);
            } else {
                m.stampRestoredSnapshot(p, (p * 31) % 0xFFFF_FFFFL, p / 2, p + 7);
            }
        }
        done.set(true);
        scraper.join(10_000);
        assertEquals("torn pair seen by the scraper", null, torn.get());
    }
}
