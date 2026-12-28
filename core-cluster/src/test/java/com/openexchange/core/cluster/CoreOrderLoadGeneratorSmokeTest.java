// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.CoreRestoreRig.Encoders;
import com.openexchange.core.cluster.ShadowClusterRig.Client;
import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.domain.Account;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import com.openexchange.core.loadgen.CoreOrderLoadGenerator;
import com.openexchange.core.loadgen.LatencyTracks;
import org.junit.Test;

import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/**
 * The order load generator's in-JVM {@link CoreOrderLoadGenerator.Session} against real members (nightly,
 * {@code -Dcore.loadgen.smoke=true}). A smoke, not evidence of a rate: time values here are functional guards.
 *
 * <ul>
 *   <li>One member: 1 000 slots/s for 20 s after a ramp to 10 000 open orders over 10 000 prefunded users. Every
 *       command answered once ({@code ackFrames == creates + cancels + replayed}), no reject (no
 *       {@code RATE_LIMIT}), one per-second row per measured second, the commit position grew.</li>
 *   <li>Three members, an election that strands commands by construction: the leader's service container is stopped
 *       first, so the leader answers nothing more while its consensus module still appends and, with the followers,
 *       commits what the generator offers; once commands were offered and the commit position moved on, the rest of the
 *       leader is stopped and a follower (a running member, so the sessions carry over to its term) wins. The commands
 *       of that window are committed and unanswered: they are re-offered once with their requestIds and every command
 *       is answered (a re-offer of an applied command is answered with its stored decision). Then the members' images
 *       are equal and their money state is that of each command applied once ({@link #appliedOnce}). No command
 *       offered in the
 *       window is a failure with that reason, never a pass. Control {@code -Dcore.loadgen.nc=REOFFER_OFF}: the
 *       unanswered tail shows, {@code unacked tail after the election: <n>}.</li>
 * </ul>
 * Settings: {@code core.loadgen.smoke.rate} (1000), {@code core.loadgen.smoke.seconds} (20),
 * {@code core.loadgen.smoke.open} (10000), {@code core.loadgen.smoke.users} (10000).
 */
public class CoreOrderLoadGeneratorSmokeTest {

    private static final int PORT_BASE_ONE = 21_400;
    private static final int PORT_BASE_THREE = 21_800;

    private static void requireSmoke() {
        assumeTrue("nightly smoke: -Dcore.loadgen.smoke=true", Boolean.getBoolean("core.loadgen.smoke"));
    }

    /** ADOPT and the gate OPEN through an ADMIN session (what a harness does before the generator runs). */
    private static void adoptAndOpen(final ShadowClusterRig rig, final Member via) throws InterruptedException {
        final Client admin = rig.connect(SessionClass.ADMIN, via);
        rig.adopt(admin);
        final Encoders enc = new Encoders();
        rig.bindMe(via);
        admin.offer(enc.buf, enc.gateOpen(0xAD1L));
        rig.await(() -> admin.in.count(f -> f.startsWith("ADMINACK ref=73 result=ACCEPTED")) > 0, 60_000,
                "the ADMIN gate open must be ACCEPTED");
    }

    private static CoreOrderLoadGenerator.Session session(final ShadowClusterRig rig, final Member via,
                                                          final CoreOrderLoadGenerator.Settings s)
            throws InterruptedException {
        final CoreOrderLoadGenerator.Session[] holder = new CoreOrderLoadGenerator.Session[1];
        final io.aeron.cluster.client.EgressListener relay = new io.aeron.cluster.client.EgressListener() {
            @Override
            public void onMessage(final long sid, final long ts, final org.agrona.DirectBuffer b, final int o,
                                  final int l, final io.aeron.logbuffer.Header h) {
                holder[0].onMessage(sid, ts, b, o, l, h);
            }

            @Override
            public void onNewLeader(final long sid, final long term, final int leader, final String ingress) {
                holder[0].onNewLeader(sid, term, leader, ingress);
            }
        };
        final Client gw = rig.connect(SessionClass.GATEWAY, via, relay);
        final Client tool = rig.connect(SessionClass.TOOL, via, relay);
        holder[0] = new CoreOrderLoadGenerator.Session(s, gw.session.client::offer, tool.session.client::offer,
                System.out);
        return holder[0];
    }

    @Test
    public void aThousandSlotsPerSecondOnOneMember() throws Exception {
        requireSmoke();
        final CoreOrderLoadGenerator.Settings s = new CoreOrderLoadGenerator.Settings();
        s.rate = Long.getLong("core.loadgen.smoke.rate", 1_000);
        s.durationSec = Integer.getInteger("core.loadgen.smoke.seconds", 20);
        s.warmupSec = 2;
        s.openOrders = Integer.getInteger("core.loadgen.smoke.open", 10_000);
        s.users = Integer.getInteger("core.loadgen.smoke.users", 10_000);
        s.prefund = true;
        try (ShadowClusterRig rig = new ShadowClusterRig(PORT_BASE_ONE, "loadgen-smoke", 1, "1m", 0)) {
            rig.bootAll();
            final Member m = rig.awaitLeader(null);
            adoptAndOpen(rig, m);
            final CoreOrderLoadGenerator.Session g = session(rig, m, s);
            final long commitBefore = m.cfg.consensusModuleContext().commitPositionCounter().get();
            final long t0 = System.nanoTime();
            rig.await(() -> {
                g.tick(System.nanoTime());
                return g.done();
            }, TimeUnit.MINUTES.toMillis(10), () -> "the generator did not finish: phase " + g.phase() + ", "
                    + g.result());
            final long commitAfter = m.cfg.consensusModuleContext().commitPositionCounter().get();
            final CoreOrderLoadGenerator.Result r = g.result();
            System.out.println("[loadgen-smoke] " + r + " wall " + (System.nanoTime() - t0) / 1_000_000 + " ms, commit "
                    + commitBefore + " -> " + commitAfter);
            final Path out = Path.of(System.getProperty("java.io.tmpdir"), "loadgen-smoke-seconds.tsv");
            try (PrintStream ps = new PrintStream(Files.newOutputStream(out))) {
                g.tracks().writeSecondsTsv(ps);
            }
            System.out.println("[loadgen-smoke] per-second rows in " + out);

            assertEquals("no reject (by reason " + r.rejectsByReason() + ")", 0, r.rejects());
            assertEquals("unanswered", 0, r.unanswered());
            assertEquals("every command answered once: ack frames == creates + cancels + replayed",
                    r.creates() + r.cancels() + r.replayed(), r.ackFrames());
            assertEquals("the steady slots: one create and one cancel each", s.openOrders + r.cancels(), r.creates());
            assertTrue("the steady phase ran: cancels " + r.cancels(), r.cancels() >= s.rate * (s.durationSec - 1));
            final Set<Long> seconds = new TreeSet<>();
            for (final LatencyTracks.SecondRow row : g.tracks().secondRows()) {
                if ("create-ack".equals(row.track())) {
                    seconds.add(row.second());
                }
            }
            assertTrue("one per-second row per measured second: " + seconds, seconds.size() >= s.durationSec
                    - s.warmupSec - 1);
            assertTrue("the commit position grew: " + commitBefore + " -> " + commitAfter, commitAfter > commitBefore);
        }
    }

    @Test
    public void theUnansweredTailAfterALeaderKillIsReofferedOnce() throws Exception {
        requireSmoke();
        final boolean control = "REOFFER_OFF".equals(System.getProperty("core.loadgen.nc", ""));
        final CoreOrderLoadGenerator.Settings s = new CoreOrderLoadGenerator.Settings();
        s.rate = 1_000; // a few commands in flight at any moment
        s.durationSec = 40;
        s.warmupSec = 2;
        s.openOrders = 2_000;
        s.prefund = true;
        // no match engine answers here, so a cancelled order stays live with its hold: 42 000 creates, 100 for each user,
        // which is below the open order limit (500) and the prefund (200 buys of 5 000 USD)
        s.users = 420;
        s.reoffer = !control;
        // the clients ride their own media driver, so any member can be stopped
        final java.io.File clientDir = new java.io.File(System.getProperty("java.io.tmpdir"), "loadgen-election-clients");
        try (io.aeron.driver.MediaDriver clientDriver = io.aeron.driver.MediaDriver.launch(
                new io.aeron.driver.MediaDriver.Context().aeronDirectoryName(new java.io.File(clientDir, "driver9")
                        .getAbsolutePath()).threadingMode(io.aeron.driver.ThreadingMode.SHARED).dirDeleteOnStart(true)
                        .dirDeleteOnShutdown(true));
             ShadowClusterRig rig = new ShadowClusterRig(PORT_BASE_THREE, "loadgen-election", 3, "1m", 0)) {
            rig.bootAll();
            rig.awaitLeader(null);
            final Member host = new Member(9, clientDir);
            adoptAndOpen(rig, host);
            final CoreOrderLoadGenerator.Session g = session(rig, host, s);
            // every rig wait ticks the generator; while the window is open the frames it offered are counted
            final boolean[] window = {false};
            final long[] offeredInWindow = {0};
            rig.duringAwait.add(() -> {
                final int offered = g.tick(System.nanoTime());
                if (window[0]) {
                    offeredInWindow[0] += offered;
                }
            });
            rig.await(() -> "STEADY".equals(g.phase()), TimeUnit.MINUTES.toMillis(5),
                    () -> "the generator never reached its steady phase: " + g.phase() + " " + g.result());
            rig.pumpMs(8_000);

            final Member leader = rig.awaitLeader(null);
            // the window: the leader's service is gone, its consensus module still appends and commits; the commit
            // position is read on a follower (the stopped container's client no longer maps the leader's counters)
            final Member follower = rig.followerOtherThan(leader, null);
            final java.util.function.LongSupplier commit = () -> follower.cfg.consensusModuleContext()
                    .commitPositionCounter().get();
            final long commitAtServiceStop = commit.getAsLong();
            org.agrona.CloseHelper.quietClose(leader.container);
            window[0] = true;
            final long electionsBefore = g.result().elections();
            rig.await(() -> offeredInWindow[0] > 0 && commit.getAsLong() > commitAtServiceStop + 4096, 10_000,
                    () -> "no command offered and committed while the service of leader " + leader.id + " was down:"
                            + " offered " + offeredInWindow[0] + ", commit " + commitAtServiceStop + " -> "
                            + commit.getAsLong() + ", " + g.result());
            window[0] = false;
            final long commitAtStop = commit.getAsLong();
            System.out.println("[loadgen-election] leader " + leader.id + " service down: " + offeredInWindow[0]
                    + " frames offered, commit " + commitAtServiceStop + " -> " + commitAtStop + ", "
                    + g.inFlight() + " commands in flight; stopping the leader");
            rig.kill(leader);
            final Member next = rig.awaitLeader(leader);
            rig.await(() -> g.result().elections() > electionsBefore, 60_000,
                    () -> "the generator saw no election after member " + next.id + " won: " + g.result());
            rig.pumpMs(6_000);
            rig.restart(leader);
            rig.await(g::done, TimeUnit.MINUTES.toMillis(10), () -> "the generator did not finish: phase " + g.phase()
                    + ", " + g.result());
            final CoreOrderLoadGenerator.Result r = g.result();
            System.out.println("[loadgen-election] " + r + "; new leader " + next.id + "; roles " + rig.roles());
            assertTrue("no election observed by the generator", r.elections() > 0);
            assertTrue("no command stranded by the election although " + offeredInWindow[0] + " frames were offered"
                    + " while the leader's consensus module committed them and its service could not answer: " + r, r.unansweredAtElections() > 0);
            if (r.unanswered() > 0) {
                throw new AssertionError("unacked tail after the election: " + r.unanswered());
            }
            assertTrue("re-offered " + r.reoffered(), r.reoffered() > 0);
            assertEquals("every command answered (rejects by reason " + r.rejectsByReason() + ")", r.issued(),
                    r.acks() + r.rejects());
            // money: every member holds one state, and it is the state of each command applied once
            for (final Member m : rig.live()) {
                if (m.id != next.id) {
                    rig.awaitImagesEqual(next, m, 60_000);
                }
            }
            final String money = ServiceProbe.onServiceThread(next.service, () -> appliedOnce(next.service.engine(), s),
                    ShadowClusterRig.IMAGE_PROBE_MS);
            System.out.println("[loadgen-election] money: " + money);
            assertTrue("the money state is not that of each command applied once: " + money,
                    money.startsWith("OK"));
        }
    }

    /**
     * The money state of a run whose orders never cross (no trade), with each command applied once: every user holds
     * exactly its two prefund deposits (USD and its market's base asset) as available plus locked; each asset's locked
     * amount is the sum of the user's holds on it; each hold belongs to a live order of that user, on the order's hold
     * asset, of the order's hold amount; no two live orders of a user share a client order id (a create applied twice
     * would add an order, or a hold, the single application does not); and the live orders not cancelled are the
     * generator's open orders. Returns {@code OK} and the counts, or the violations.
     */
    static String appliedOnce(final CoreEngine e, final CoreOrderLoadGenerator.Settings s) {
        final java.util.List<String> bad = new java.util.ArrayList<>();
        final int assets = Asset.count();
        final java.util.Map<Long, java.util.Set<java.util.List<Long>>> clientIds = new java.util.HashMap<>();
        final long[] live = {0, 0}; // {live orders, of which a cancel is pending}
        e.orders().orders().forEachByOrderId(o -> {
            live[0]++;
            if ((o.stateFlags & CoreOrder.F_CANCEL_PENDING) != 0) {
                live[1]++;
            }
            if (!clientIds.computeIfAbsent(o.userId, u -> new java.util.HashSet<>())
                    .add(java.util.List.of(o.clientOrderIdHigh, o.clientOrderIdLow))) {
                bad.add("user " + o.userId + ": two live orders of client order id " + o.clientOrderIdHigh + "/"
                        + o.clientOrderIdLow);
            }
        });
        long holds = 0;
        for (long u = s.firstUser; u < s.firstUser + s.users; u++) {
            final Account a = e.account(u);
            if (a == null) {
                bad.add("user " + u + ": no account");
                continue;
            }
            final int base = 1 + (int)(u % s.markets); // the generator's base asset of the user's market
            final long[] lockedByHolds = new long[assets];
            final long user = u;
            a.forEachHold((orderId, assetId, remaining) -> {
                lockedByHolds[assetId] += remaining;
                final CoreOrder o = e.orders().orders().get(orderId);
                if (o == null || o.userId != user) {
                    bad.add("user " + user + ": hold " + orderId + " (" + remaining + ") without a live order");
                } else if (o.holdAssetId != assetId || o.holdAmount != remaining) {
                    bad.add("user " + user + ": hold " + orderId + " asset " + assetId + " remaining " + remaining
                            + ", the order's hold asset " + o.holdAssetId + " amount " + o.holdAmount);
                }
            });
            holds += a.holdCount();
            for (int asset = 0; asset < assets; asset++) {
                final long expected = asset == 0 ? s.prefundUsd : asset == base ? s.prefundBase : 0;
                if (a.available(asset) + a.locked(asset) != expected) {
                    bad.add("user " + u + " asset " + asset + ": available " + a.available(asset) + " + locked "
                            + a.locked(asset) + " != the prefund " + expected);
                }
                if (a.locked(asset) != lockedByHolds[asset]) {
                    bad.add("user " + u + " asset " + asset + ": locked " + a.locked(asset) + " != its holds "
                            + lockedByHolds[asset]);
                }
            }
        }
        if (live[0] - live[1] != s.openOrders) {
            bad.add("live orders without a pending cancel " + (live[0] - live[1]) + " != the generator's open orders "
                    + s.openOrders);
        }
        final String counts = "users " + s.users + ", live orders " + live[0] + " (cancel pending " + live[1]
                + "), holds " + holds;
        return bad.isEmpty() ? "OK " + counts : bad.size() + " violations (" + counts + "): "
                + String.join("; ", bad.subList(0, Math.min(20, bad.size())));
    }
}
