// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.SeedFromPeer;
import com.openexchange.cluster.SeedRecord;
import com.openexchange.core.auth.CoreAuth;
import com.openexchange.core.cluster.CoreRestoreRig.Encoders;
import com.openexchange.core.cluster.ShadowClusterRig.Client;
import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.domain.MoneyJournalSink;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.TimeInForce;
import com.openexchange.core.infrastructure.journal.OrderJournal;
import com.openexchange.core.infrastructure.journal.OrderJournalSettings;
import com.openexchange.core.infrastructure.persistence.SeedFromPeerMain;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import io.aeron.cluster.RecordingLog;
import org.agrona.IoUtil;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * A wiped core follower seeded from the leader's newest snapshot (after the leader purged its log past 0) through the
 * core's command ({@link SeedFromPeerMain}'s {@code describe} and {@code write}), with the production boot guard
 * ({@code ClusterConfig.enforceBootGuards}) on every boot. The seeded member's image equals the leader's byte for
 * byte, also after new deposits and orders; its journals start strictly above the image (money journal
 * {@code journalSeq} S_m+1, order journal hole (0, S_o] declared). When Aeron cannot replicate the seed (the source's
 * snapshot purged after the write) the member refuses its start in {@code onStart} (application-callback-failed) with no snapshot, and a fresh seed recovers.
 */
public class SeedFromPeerClusterTest {

    private static final int DEPOSITS = 1_000;
    private static final int SEGMENT = 64 * 1024;
    private static final int ORDERS = 2_000;
    private static final int WINDOW = 1_000;

    /** Records the money journal sequence numbers a member emits. */
    static final class SeqSink implements MoneyJournalSink {
        final List<Long> seqs = new CopyOnWriteArrayList<>();

        @Override
        public void onOpeningBalance(final long journalSeq, final long userId, final int assetId, final long amount,
                                     final long logPosition) {
            seqs.add(journalSeq);
        }

        @Override
        public void onDeposit(final long journalSeq, final long userId, final int assetId, final long amount,
                              final long balanceAfter, final long clusterTimeUs, final long logPosition,
                              final long requestIdHigh, final long requestIdLow) {
            seqs.add(journalSeq);
        }

        @Override
        public void onWithdraw(final long journalSeq, final long userId, final int assetId, final long amount,
                               final long balanceAfter, final long clusterTimeUs, final long logPosition,
                               final long requestIdHigh, final long requestIdLow) {
            seqs.add(journalSeq);
        }

        @Override
        public void onSettle(final long journalSeq, final long tradeId, final int marketId, final long price,
                             final long quantity, final long buyerUserId, final long sellerUserId,
                             final boolean takerIsBuy, final long buyerBaseAfter, final long buyerQuoteAfter,
                             final long sellerBaseAfter, final long sellerQuoteAfter, final long clusterTimeUs,
                             final long logPosition) {
            seqs.add(journalSeq);
        }
    }

    /** One story: a three-member core with deposits and resting orders, two snapshots, the leader's log above 0. */
    private static final class Story {
        final ShadowClusterRig rig;
        final Member leader;
        final Client tool;
        final Client gw;
        final Encoders enc = new Encoders();
        long request;

        Story(final ShadowClusterRig rig) throws InterruptedException {
            this.rig = rig;
            for (final Member m : rig.members) {
                // the production boot guard on every boot: a seed it does not admit refuses before any launch
                m.afterConfig = mm -> mm.cfg.enforceBootGuards();
            }
            rig.bootAll();
            leader = rig.awaitLeader(null);
            final Client admin = rig.connect(SessionClass.ADMIN, leader);
            rig.adopt(admin);
            rig.armMoneyJournal(admin);
            tool = rig.connect(SessionClass.TOOL, leader);
            tool.deposits(DEPOSITS);
            admin.offer(enc.buf, enc.limits(0x77L, 1, 600_000L, 100_000, 1_024));
            rig.bindMe(leader);
            admin.offer(enc.buf, enc.gateOpen(0x73L));
            rig.await(() -> admin.in.count(x -> x.startsWith("ADMINACK ref=73 result=ACCEPTED")) > 0, 30_000,
                    () -> "the ADMIN OPEN must be accepted");
            gw = rig.connect(SessionClass.GATEWAY, leader);
            CoreRestoreRig.register(gw.session, SessionClass.GATEWAY, false, false, rig.sessions());
            orders(ORDERS);
            rig.snapshotAll();
            orders(ORDERS / 4);
            final long snapshot = rig.snapshotAll();
            // what the pruner does once a snapshot covers them: every member's log segments below the snapshot go
            final long newStart = snapshot / SEGMENT * SEGMENT;
            assertTrue("the snapshot at " + snapshot + " lies past the first log segment", newStart > 0);
            for (final Member m : rig.live()) {
                rig.archive(m).purgeSegments(rig.logRecordingId(m), newStart);
            }
            rig.await(() -> rig.live().stream().allMatch(m -> rig.logStart(m) == newStart), 30_000,
                    () -> "log starts not at " + newStart);
        }

        /** Resting buys (nothing crosses): every one holds quote on its user. */
        void orders(final int count) {
            final int target = gw.in.acks + gw.in.rejects + count;
            for (int i = 0; i < count; i++) {
                request++;
                gw.offer(enc.buf, enc.limit(0x6000L + request, 1 + (request % 5), request, 1, true,
                        ShadowClusterRig.ONE / 10, ShadowClusterRig.ONE / 100, TimeInForce.GTC, 0L));
                if (i % WINDOW == WINDOW - 1) {
                    final int sent = target - count + i + 1;
                    rig.await(() -> gw.in.acks + gw.in.rejects >= sent - WINDOW / 2, 120_000, "order window");
                }
            }
            rig.await(() -> gw.in.acks + gw.in.rejects >= target, 300_000, () -> "acks " + gw.in.acks
                    + " rejects " + gw.in.rejects + " of " + target);
        }
    }

    private static final class Run {
        final int exit;
        final String out;
        final String err;

        Run(final int exit, final String out, final String err) {
            this.exit = exit;
            this.out = out;
            this.err = err;
        }

        @Override
        public String toString() {
            return "exit " + exit + "\n" + out + "\n" + err;
        }
    }

    /** The core's command in process; the member's REPLICA credential from the test environment. */
    private static Run seedTool(final List<String> args) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final ByteArrayOutputStream err = new ByteArrayOutputStream();
        final int exit = com.openexchange.cluster.SeedFromPeerTool.run(args.toArray(new String[0]), CoreAuth.POLICY,
                new PrintStream(out, true, StandardCharsets.UTF_8), new PrintStream(err, true, StandardCharsets.UTF_8),
                name -> name.equals(CoreAuth.POLICY.credentialEnv()) ? TestAuth.MEMBER_CREDENTIAL : null);
        return new Run(exit, out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8));
    }

    private static SeedRecord describe(final Member source) {
        final Run r = seedTool(List.of("describe", "--cluster-dir", source.clusterDir().getPath(), "--archive-dir",
                source.archiveDir().getPath(), "--engine", "core", "--cluster-id", "0", "--member-id",
                Integer.toString(source.id)));
        assertEquals(r.toString(), 0, r.exit);
        return SeedRecord.parse(r.out, false);
    }

    private static Run write(final ShadowClusterRig rig, final SeedRecord r, final Member source, final Member target) {
        final StringBuilder services = new StringBuilder();
        for (int i = 1; i < r.snapshots().size(); i++) {
            services.append(i == 1 ? "" : ",").append(r.snapshots().get(i).descriptor());
        }
        return seedTool(new ArrayList<>(List.of("write", "--cluster-dir", target.clusterDir().getPath(),
                "--archive-dir", target.archiveDir().getPath(), "--engine", "core", "--cluster-id", "0",
                "--member-id", Integer.toString(target.id), "--source-member-id", Integer.toString(r.sourceMemberId()),
                "--source-archive-endpoint", rig.archiveEndpoint(source), "--local-host", "localhost",
                "--driver", "embedded", "--timeout-ms", "5000",
                "--log-position", Long.toString(r.logPosition()),
                "--leadership-term-id", Long.toString(r.leadershipTermId()),
                "--term-base-log-position", Long.toString(r.termBaseLogPosition()),
                "--timestamp", Long.toString(r.timestamp()),
                "--consensus-snapshot", r.snapshots().get(0).descriptor(),
                "--service-snapshots", services.toString(), "--seed-sha256", r.sha256())));
    }

    private static void wipe(final Member m) {
        IoUtil.delete(m.baseDir, false);
        assertFalse(m.baseDir.exists());
    }

    private static int snapshotEntries(final Member m) {
        int n = 0;
        try (RecordingLog log = new RecordingLog(m.clusterDir(), false)) {
            for (final RecordingLog.Entry e : log.entries()) {
                if (e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && e.isValid) {
                    n++;
                }
            }
        }
        return n;
    }

    private static boolean caughtUp(final Member f, final Member leader) {
        try {
            return !f.killed && f.service != null && ServiceProbe.ready(f.service)
                    && ServiceProbe.logPosition(f.service) == ServiceProbe.logPosition(leader.service);
        } catch (final RuntimeException e) {
            return false;
        }
    }

    @Test(timeout = 600_000)
    public void aSeededFollowerRestoresTheLeadersStateAndJournalsAboveIt() throws Exception {
        try (ShadowClusterRig rig = new ShadowClusterRig(30200, "seed-from-peer", 3, "64k", SEGMENT)) {
            final Story s = new Story(rig);
            final Member leader = s.leader;
            final Member f = rig.followerOtherThan(leader, null);
            // the image the seed restores: no write after the second snapshot until the member is seeded
            final long sMoney = leader.service.engine().getJournalSeq();
            final long sOrder = leader.service.engine().getEventSeq();
            assertTrue(sMoney > 0 && sOrder > 0);

            rig.kill(f);
            wipe(f);
            final SeedRecord r = describe(leader);
            final Run w = write(rig, r, leader, f);
            assertEquals(w.toString(), 0, w.exit);

            final SeqSink money = new SeqSink();
            final OrderJournalSettings settings = OrderJournalSettings.with(
                    Map.of(OrderJournalSettings.Key.CORE_ORDER_JOURNAL_TERM_LENGTH, "64k"));
            final OrderJournal[] orderJournal = {null};
            f.beforeLaunch = svc -> {
                svc.setMoneyJournalSink(money);
                orderJournal[0] = new OrderJournal(settings);
                svc.setOrderJournal(orderJournal[0], settings);
            };
            rig.restart(f);
            rig.await(() -> caughtUp(f, leader), 120_000, () -> "seeded member " + f.id + " not caught up, readiness "
                    + ServiceProbe.readiness(f.service));
            assertFalse(ServiceProbe.applicationCallbackFailed(f.service));
            assertTrue(new File(f.clusterDir(), SeedFromPeer.APPLIED_FILE).isFile());
            rig.awaitImagesEqual(leader, f, 60_000);

            // new money and orders: applied identically, journaled strictly above the image
            s.tool.deposits(50);
            s.orders(1_000);
            rig.await(() -> caughtUp(f, leader), 120_000, "seeded member follows");
            rig.awaitImagesEqual(leader, f, 60_000);
            assertFalse("the seeded member journaled no money movement", money.seqs.isEmpty());
            assertEquals("money journal starts at S_m+1 on the seeded member", sMoney + 1, (long)money.seqs.get(0));
            for (final long seq : money.seqs) {
                assertTrue("a money journal record at or below the image: " + seq, seq > sMoney);
            }
            assertEquals("the order journal declares what it cannot hold", "(0," + sOrder + "]",
                    orderJournal[0].holeRanges());
        }
    }

    @Test(timeout = 600_000)
    public void aSeedAeronCannotReplicateHaltsTheMemberAndAFreshSeedRecovers() throws Exception {
        try (ShadowClusterRig rig = new ShadowClusterRig(30300, "seed-from-peer-purged", 3, "64k", SEGMENT)) {
            final Story s = new Story(rig);
            final Member leader = s.leader;
            final Member f = rig.followerOtherThan(leader, null);
            rig.kill(f);
            wipe(f);
            final SeedRecord r = describe(leader);
            assertEquals(0, write(rig, r, leader, f).exit);

            // the boot guard admits exactly this member's seed: another member id or a tampered endpoint refuses
            final File seedFile = new File(f.clusterDir(), SeedFromPeer.SEED_FILE);
            assertTrue(seedFile.isFile());
            final String why = org.junit.Assert.assertThrows(SeedFromPeer.Refused.class,
                    () -> SeedFromPeer.checkBoot(f.clusterDir(), (f.id + 1) % 3, 0)).getMessage();
            assertTrue(why, why.contains("this is cluster 0 member " + (f.id + 1) % 3));

            // between the write and the start the source's service snapshot is purged
            rig.archive(leader).purgeRecording(r.snapshots().get(1).recordingId());
            rig.restart(f);
            rig.await(() -> ServiceProbe.applicationCallbackFailed(f.service), 120_000,
                    () -> "member " + f.id + " did not refuse its start");
            assertFalse(ServiceProbe.readiness(f.service), ServiceProbe.ready(f.service));
            assertFalse(caughtUp(f, leader));
            assertEquals("never half-seeded: no snapshot entry", 0, snapshotEntries(f));
            assertTrue(seedFile.isFile());
            rig.kill(f);

            // recovery: a new snapshot on the cluster, the member wiped and seeded again
            s.orders(200);
            rig.snapshotAll();
            wipe(f);
            final Member now = rig.awaitLeader(null);
            assertEquals(0, write(rig, describe(now), now, f).exit);
            rig.restart(f);
            rig.await(() -> caughtUp(f, now), 120_000, () -> "re-seeded member not caught up, readiness "
                    + ServiceProbe.readiness(f.service));
            rig.awaitImagesEqual(now, f, 60_000);
        }
    }
}
