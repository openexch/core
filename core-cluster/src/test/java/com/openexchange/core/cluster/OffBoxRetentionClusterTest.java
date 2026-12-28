// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.OffBoxWatermark;
import com.openexchange.core.cluster.ShadowClusterRig.Client;
import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.PrintStream;
import java.nio.file.Files;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Three members under {@code RETENTION_OFFBOX=required}, embedded drivers, 64 KiB log segments. The engine's own
 * cadence takes the snapshots (64 KiB of log each) while deposits flow; the off-box watermark is written on each
 * member by the kit's command run as a process of its own; the log start is read from each member's archive.
 *
 * <p>Member 0 is the appointed leader, so which member bounds which is known: a follower never purges past the
 * leader's log start, and the leader is bounded by its own watermark alone. One rule is checked on every poll of
 * every wait in the story: no member's log start is ever above what its own watermark file allows.</p>
 */
public class OffBoxRetentionClusterTest {

    private static final int SEGMENT = StubStory.SEGMENT;
    private static final long GENESIS = ShadowClusterRig.GENESIS;
    private static final long WAIT_MS = 120_000;

    private PrintStream errBefore;
    private CoreRestoreRig.Tee err;

    @Before
    public void settings() {
        // the cadence is built with the service: a snapshot every 64 KiB of log, as SnapshotCadenceClusterTest does
        System.setProperty("snapshot.log.bytes", Integer.toString(SEGMENT));
        // a held pass is looked at again on every poll, so a watermark that rises is followed within seconds
        System.setProperty("retention.recheck.max.ms", "1000");
    }

    @After
    public void restore() {
        System.clearProperty("snapshot.log.bytes");
        com.openexchange.core.KitTestSettings.restore("retention.recheck.max.ms");
        if (errBefore != null) {
            System.setErr(errBefore);
        }
    }

    /** The cluster, the highest log start each member's file allows, and the rule checked on every poll. */
    private final class Story implements AutoCloseable {
        final ShadowClusterRig rig;
        final long[] allowed = new long[ShadowClusterRig.MEMBERS];
        Client tool;
        boolean checking;

        Story(final int portBase, final String name, final OffBoxWatermark.Mode leaderMode) {
            this(portBase, name, leaderMode, 1L << 32);
        }

        Story(final int portBase, final String name, final OffBoxWatermark.Mode leaderMode, final long maxHold) {
            rig = new ShadowClusterRig(portBase, name, ShadowClusterRig.MEMBERS, "64k", SEGMENT);
            errBefore = System.err;
            err = new CoreRestoreRig.Tee(errBefore, "[RETENTION] CRITICAL");
            System.setErr(err);
            for (final Member m : rig.members) {
                final OffBoxWatermark.Mode mode = m.id == 0 ? leaderMode : OffBoxWatermark.Mode.REQUIRED;
                m.beforeLaunch = service -> ServiceProbe.offBoxMode(service, mode, maxHold);
                m.afterConfig = mm -> mm.cfg.consensusModuleContext().appointedLeaderId(0);
            }
            rig.duringAwait.add(this::assertNoMemberPastItsWatermark);
        }

        Story start() throws InterruptedException {
            rig.bootAll();
            final Member leader = rig.awaitLeader(null);
            assertEquals("the appointed leader", 0, leader.id);
            rig.adopt(rig.connect(SessionClass.ADMIN, leader));
            tool = rig.connect(SessionClass.TOOL, leader);
            checking = true; // every member has a log recording from here on
            return this;
        }

        Member member(final int id) {
            return rig.members.get(id);
        }

        void assertNoMemberPastItsWatermark() {
            if (!checking) {
                return;
            }
            for (final Member m : rig.live()) {
                final long start = rig.logStart(m);
                if (start > allowed[m.id]) {
                    throw new AssertionError("member " + m.id + ": log start " + start
                            + " passed the off-box position " + allowed[m.id]);
                }
            }
        }

        /** The watermark of {@code ids} becomes {@code x}, by the command, one member after the other. */
        void set(final long x, final int... ids) {
            for (final int id : ids) {
                OffBoxTool.set(member(id).clusterDir(), GENESIS, x);
                allowed[id] = Math.max(allowed[id], x);
            }
        }

        /** Deposits until {@code done}; the cadence snapshots as the log grows. */
        void loadUntil(final BooleanSupplier done, final String what) {
            final long deadline = System.currentTimeMillis() + WAIT_MS;
            while (!done.getAsBoolean()) {
                if (System.currentTimeMillis() > deadline) {
                    throw new AssertionError("timed out under load waiting for " + what + ": " + state());
                }
                tool.deposits(200);
                rig.pumpMs(100);
            }
        }

        /** Every live member holds a snapshot at or above {@code position}. */
        void loadUntilSnapshotsReach(final long position) {
            loadUntil(() -> {
                for (final Member m : rig.live()) {
                    final java.util.List<long[]> s = rig.snapshots(m);
                    if (s.isEmpty() || s.get(s.size() - 1)[0] < position) {
                        return false;
                    }
                }
                return true;
            }, "a snapshot at or above " + position + " on every member");
        }

        void awaitLogStart(final long start, final int... ids) {
            rig.await(() -> {
                for (final int id : ids) {
                    if (rig.logStart(member(id)) != start) {
                        return false;
                    }
                }
                return true;
            }, WAIT_MS, () -> "log start " + start + " on members " + java.util.Arrays.toString(ids) + ": "
                    + state());
        }

        void awaitState(final int id, final OffBoxWatermark.State state) {
            rig.await(() -> {
                final OffBoxWatermark w = ServiceProbe.offBox(member(id).service);
                return w != null && w.state() == state;
            }, WAIT_MS, () -> "member " + id + " off-box state " + state + ": " + state());
        }

        /**
         * Every live member holds a snapshot at or above {@code position}, and one newer than member {@code id} held
         * before: a snapshot already above {@code position} would start no purge pass. Returns the passes member
         * {@code id} had completed before the load, for {@link #assertHeldThroughAPass}.
         */
        long loadThroughANewSnapshot(final int id, final long position) {
            final long before = passes(id);
            final java.util.List<long[]> held = rig.snapshots(member(id));
            loadUntilSnapshotsReach(Math.max(position, held.isEmpty() ? 0 : held.get(held.size() - 1)[0] + 1));
            return before;
        }

        /** The purge passes member {@code id} has completed since it started. */
        long passes(final int id) {
            return ServiceProbe.prunerPasses(member(id).service);
        }

        /**
         * Member {@code id} completed a purge pass of its own after {@code before}, and its log still starts at
         * {@code start}. Each member's pruner polls on its own, so another member's purge says nothing about this one:
         * a log start read before this member's own pass proves nothing.
         */
        void assertHeldThroughAPass(final int id, final long before, final long start, final String why) {
            rig.await(() -> passes(id) > before, WAIT_MS,
                    () -> "a purge pass of member " + id + " after its pass " + before + ": " + state());
            assertEquals(why, start, rig.logStart(member(id)));
        }

        /**
         * Member {@code id} says why it holds. Its state can be seen one poll of its pruner before its error text: a
         * re-check that purges nothing reads the file too, and the text follows on the next poll.
         */
        void awaitSaysWhy(final int id, final OffBoxWatermark.State state) {
            rig.await(() -> {
                final String error = ServiceProbe.prunerLastError(member(id).service);
                return error != null && error.contains("off-box watermark " + state);
            }, WAIT_MS, () -> "member " + id + " says off-box watermark " + state + ": " + state());
        }

        String state() {
            final StringBuilder sb = new StringBuilder();
            for (final Member m : rig.live()) {
                final OffBoxWatermark w = ServiceProbe.offBox(m.service);
                sb.append("[member ").append(m.id).append(" log start ").append(rig.logStart(m)).append(" allowed ")
                        .append(allowed[m.id]).append(" off-box ").append(w == null ? "unwired" : w.state() + "@"
                                + w.positionBytes()).append(" error ").append(ServiceProbe.prunerLastError(m.service))
                        .append(" snapshots ").append(rig.snapshots(m).size()).append("] ");
            }
            return sb.toString();
        }

        @Override
        public void close() {
            rig.close();
        }
    }

    private static long at(final int segments) {
        return (long)segments * SEGMENT + 1_000; // inside segment number `segments`: the purge stops at its base
    }

    private static long base(final int segments) {
        return (long)segments * SEGMENT;
    }

    @Test(timeout = 900_000)
    public void noMemberPurgesPastItsOwnWatermarkAndEveryHoldRecovers() throws Exception {
        try (Story s = new Story(16000, "offbox-required", OffBoxWatermark.Mode.REQUIRED).start()) {
            final ShadowClusterRig rig = s.rig;

            // 1. no watermark anywhere: snapshots pile up and nobody purges anything
            s.loadUntilSnapshotsReach(base(3));
            for (final Member m : rig.members) {
                s.awaitState(m.id, OffBoxWatermark.State.ABSENT);
            }
            rig.pumpMs(12_000);
            for (final Member m : rig.members) {
                assertEquals("member " + m.id + " holds its whole log with no watermark", 0, rig.logStart(m));
                s.awaitSaysWhy(m.id, OffBoxWatermark.State.ABSENT);
                final String health = ServiceProbe.probeDetail(m.service);
                assertTrue(health, health.contains(" log-pruner: ") && health.contains("off-box watermark ABSENT"));
                assertEquals("1", ServiceProbe.seriesValue(ServiceProbe.metricsText(m.service),
                        "core_retention_offbox_state"));
                assertEquals("2", ServiceProbe.seriesValue(ServiceProbe.metricsText(m.service),
                        "core_retention_offbox_mode"));
            }
            assertTrue("the hold is said out loud: " + err.lines,
                    err.lines.stream().anyMatch(l -> l.contains("off-box watermark ABSENT")));

            // 2. X on every member: each purges to the segment below X and no further
            s.set(at(1), 0, 1, 2);
            s.awaitLogStart(base(1), 0, 1, 2);
            for (final Member m : rig.members) {
                s.awaitState(m.id, OffBoxWatermark.State.VALID);
                assertEquals(Long.toString(at(1)), ServiceProbe.seriesValue(ServiceProbe.metricsText(m.service),
                        "core_retention_offbox_position_bytes"));
            }

            // 3. X advances on two members; the update reaches the third later
            s.set(at(2), 0, 1);
            s.awaitLogStart(base(2), 0, 1);
            rig.pumpMs(8_000);
            assertEquals("member 2 missed the update and holds more log, nothing else", base(1), rig.logStart(s.member(2)));
            s.set(at(2), 2);
            s.awaitLogStart(base(2), 2);

            // 4. one member's file is deleted: it holds where it is while the others move; restored, it catches up
            Files.delete(OffBoxWatermark.file(s.member(1).clusterDir()));
            s.allowed[1] = rig.logStart(s.member(1));
            s.awaitState(1, OffBoxWatermark.State.ABSENT);
            long passes = s.loadThroughANewSnapshot(1, base(5));
            s.set(at(4), 0, 2);
            s.awaitLogStart(base(4), 0, 2);
            s.assertHeldThroughAPass(1, passes, base(2), "the member without a file did not move");
            s.awaitSaysWhy(1, OffBoxWatermark.State.ABSENT);
            s.set(at(4), 1);
            s.awaitLogStart(base(4), 1);
            s.awaitState(1, OffBoxWatermark.State.VALID);

            // 5. a file of another genesis holds; a correct one clears it
            OffBoxTool.clear(s.member(2).clusterDir(), GENESIS);
            s.allowed[2] = rig.logStart(s.member(2));
            OffBoxTool.set(s.member(2).clusterDir(), GENESIS + 1, at(6));
            s.awaitState(2, OffBoxWatermark.State.FOREIGN);
            passes = s.loadThroughANewSnapshot(2, base(7));
            s.set(at(6), 0, 1);
            s.awaitLogStart(base(6), 0, 1);
            s.assertHeldThroughAPass(2, passes, base(4), "the member with a foreign file did not move");
            s.awaitSaysWhy(2, OffBoxWatermark.State.FOREIGN);
            assertEquals("the command refuses to overwrite another genesis", 65,
                    OffBoxTool.run("set", "--cluster-dir", s.member(2).clusterDir().getAbsolutePath(), "--engine",
                            "core", "--cluster-id", "0", "--genesis-id", Long.toString(GENESIS),
                            "--log-position-bytes", Long.toString(at(6)), "--source", "test-archiver").exit());
            OffBoxTool.clear(s.member(2).clusterDir(), GENESIS + 1);
            s.set(at(6), 2);
            s.awaitLogStart(base(6), 2);

            // 6. the operator releases the leader's hold: its floor moves to the released position, with its line;
            //    the followers keep their own bound
            s.loadUntilSnapshotsReach(base(9));
            err.lines.clear();
            final String released = OffBoxTool.release(s.member(0).clusterDir(), GENESIS, at(8),
                    "archiver down, disk filling").output();
            assertTrue(released, released.contains("off-box hold released by operator up to " + at(8)));
            s.allowed[0] = at(8);
            s.awaitLogStart(base(8), 0);
            rig.await(() -> err.lines.stream().anyMatch(l -> l.contains("off-box hold released by operator up to "
                            + at(8) + " (durable " + at(6) + "): log in [" + at(6) + ", " + at(8) + ") may be purged"
                            + " without an off-box copy; reason: archiver down, disk filling")), WAIT_MS,
                    () -> "the release line on the leader's pass: " + err.lines);
            assertEquals(Long.toString(at(8)), ServiceProbe.seriesValue(ServiceProbe.metricsText(s.member(0).service),
                    "core_retention_offbox_released_bytes"));
            assertEquals("a follower is not released by the leader's release", base(6), rig.logStart(s.member(1)));
            assertEquals(base(6), rig.logStart(s.member(2)));
            // the archiver comes back: a set at the released position clears the release
            s.set(at(8), 0, 1, 2);
            s.awaitLogStart(base(8), 1, 2);
            rig.await(() -> "-1".equals(ServiceProbe.seriesValue(ServiceProbe.metricsText(s.member(0).service),
                    "core_retention_offbox_released_bytes")), WAIT_MS, "the release to clear on the leader");

            // 7. a restarted member keeps holding at its file; restarted without the file it holds everything
            final Member f = s.member(1);
            rig.kill(f);
            rig.restart(f);
            rig.awaitReady(f, WAIT_MS);
            passes = s.loadThroughANewSnapshot(1, base(11));
            s.set(at(10), 0, 2);
            s.awaitLogStart(base(10), 0, 2);
            s.assertHeldThroughAPass(1, passes, base(8), "the restarted member holds at the file it kept");
            rig.kill(f);
            Files.delete(OffBoxWatermark.file(f.clusterDir()));
            s.allowed[1] = base(8);
            rig.restart(f);
            rig.awaitReady(f, WAIT_MS);
            s.awaitState(1, OffBoxWatermark.State.ABSENT);
            passes = s.loadThroughANewSnapshot(1, base(13));
            s.set(at(12), 0, 2);
            s.awaitLogStart(base(12), 0, 2);
            s.assertHeldThroughAPass(1, passes, base(8), "restarted with the file gone: nothing purged");
            s.awaitSaysWhy(1, OffBoxWatermark.State.ABSENT);
            // and the last hold recovers too
            s.set(at(12), 1);
            s.awaitLogStart(base(12), 1);
            System.out.println("GREEN off-box required (embedded): " + s.state());
        }
    }

    private static long metric(final Member m, final String series) {
        return Long.parseLong(ServiceProbe.seriesValue(ServiceProbe.metricsText(m.service), series));
    }

    /**
     * The store was never reached: no member has a watermark, and the log grows past the limit of the hold. Every
     * member purges behind the limit and no further, records the log it has no copy of as a gap, and says it on
     * {@code /health}. A copy past the gap closes it.
     */
    @Test(timeout = 600_000)
    public void aStoreThatIsAwayHoldsTheLogUpToTheLimitAndLeavesARecordedGap() throws Exception {
        final long limit = base(3);
        try (Story s = new Story(18100, "offbox-limit", OffBoxWatermark.Mode.REQUIRED, limit)) {
            java.util.Arrays.fill(s.allowed, Long.MAX_VALUE); // no file bounds this story, the limit does
            s.start();
            final Runnable behindTheLimit = () -> {
                for (final Member m : s.rig.live()) {
                    final long start = s.rig.logStart(m); // read before the commit position, which only grows
                    final long commit = m.cfg.consensusModuleContext().commitPositionCounter().get();
                    if (start > 0 && start > commit - limit) {
                        throw new AssertionError("member " + m.id + ": log start " + start + " is less than the limit "
                                + limit + " behind the commit position " + commit);
                    }
                }
            };
            s.rig.duringAwait.add(behindTheLimit);
            s.loadUntil(() -> s.rig.live().stream().allMatch(m -> s.rig.logStart(m) >= base(2)),
                    "every member to purge behind the limit");
            for (final Member m : s.rig.members) {
                s.rig.await(() -> metric(m, "core_retention_offbox_gap_open") == 1
                                && metric(m, "core_retention_offbox_gap_to_bytes") >= base(2), WAIT_MS,
                        () -> "the open gap of member " + m.id + ": " + s.state());
                assertEquals("the gap starts where the log did", 0, metric(m, "core_retention_offbox_gap_from_bytes"));
                assertEquals(limit, metric(m, "core_retention_offbox_max_hold_bytes"));
                final String health = ServiceProbe.probeDetail(m.service);
                assertTrue(health, health.contains(" log-pruner: "));
                assertTrue("the gap is recorded", Files.exists(m.clusterDir().toPath().resolve("retention/offbox-gaps")));
            }
            assertTrue("the gap is said: " + err.lines, err.lines.stream().anyMatch(l -> l.contains("gap")));
            s.rig.duringAwait.remove(behindTheLimit); // with a copy the log may go up to it
            for (final Member m : s.rig.members) {
                // the whole log: a copy that ends more than the limit behind it leaves the next gap at once
                s.set(m.cfg.consensusModuleContext().commitPositionCounter().get(), m.id);
            }
            for (final Member m : s.rig.members) {
                s.rig.await(() -> metric(m, "core_retention_offbox_gap_open") == 0
                                && !ServiceProbe.probeDetail(m.service).contains(" log-pruner: "), WAIT_MS,
                        () -> "the gap of member " + m.id + " to close: " + ServiceProbe.probeDetail(m.service));
                assertEquals("a closed gap stays counted", 1, metric(m, "core_retention_offbox_gaps"));
            }
        }
    }

    /** A member whose pruner is switched off says on /health that its log grows, and stays ready. */
    @Test(timeout = 300_000)
    public void aMemberWithoutAPrunerSaysSoOnHealth() throws Exception {
        System.setProperty("snapshot.prune.enabled", "false");
        try (Story s = new Story(16300, "prune-off", OffBoxWatermark.Mode.REQUIRED).start()) {
            for (final Member m : s.rig.members) {
                assertTrue(ServiceProbe.probeDetail(m.service), ServiceProbe.probeDetail(m.service)
                        .contains(" log-pruner: the log pruner is off (SNAPSHOT_PRUNE_ENABLED=false)"));
            }
        } finally {
            System.clearProperty("snapshot.prune.enabled");
        }
    }

    /**
     * The control: the leader is launched with the off-box bound not applied. Its log start passes X, the rule fails
     * for that member, and the two members that apply the bound stay behind X.
     */
    @Test(timeout = 600_000)
    public void controlAMemberThatDoesNotApplyTheBoundPassesItsWatermark() throws Exception {
        try (Story s = new Story(16300, "offbox-control", OffBoxWatermark.Mode.REPORT).start()) {
            s.set(at(1), 0, 1, 2);
            try {
                s.loadUntilSnapshotsReach(base(4));
                s.awaitLogStart(base(3), 0);
                fail("negative control did not fail: the rule cannot see a member that ignores its watermark");
            } catch (final AssertionError expected) {
                assertNotNull(expected.getMessage());
                assertTrue(expected.getMessage(), expected.getMessage().startsWith("member 0: log start ")
                        && expected.getMessage().contains("passed the off-box position " + at(1)));
            }
            for (final int id : new int[] {1, 2}) {
                assertTrue("member " + id + " applies the bound", s.rig.logStart(s.member(id)) <= at(1));
            }
            System.out.println("NC off-box unapplied on the leader -> member 0 passed " + at(1));
        }
    }
}
