// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.ClusterPorts;
import com.openexchange.core.auth.CoreAuth;
import com.openexchange.core.auth.CoreCredentials;
import com.openexchange.core.cluster.ShadowRestoreExternalDriverProcessTest.Clients;
import com.openexchange.core.cluster.ShadowRestoreExternalDriverProcessTest.Node;
import com.openexchange.core.infrastructure.generated.AdminAckDecoder;
import com.openexchange.core.infrastructure.generated.AdminResult;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.ReferenceMode;
import com.openexchange.core.infrastructure.generated.ReferencePriceAckDecoder;
import com.openexchange.core.infrastructure.generated.ReferencePriceConfigSetEncoder;
import com.openexchange.core.infrastructure.generated.ReferencePriceRefusal;
import com.openexchange.core.infrastructure.generated.ReferencePriceState;
import com.openexchange.core.infrastructure.generated.ReferencePricesEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import io.aeron.cluster.client.AeronCluster;
import org.agrona.CloseHelper;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.After;
import org.junit.Test;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * The outside price on three member processes (the production {@code Main}, external drivers) with two price senders of
 * their own keys: the leader is killed while prices run and the price goes on; the followed sender stops and the other
 * takes over; both stop and the price is stale at the same log time on every member, the killed one included, which
 * rebuilt its state from the log.
 */
public class ReferencePriceProcessTest {

    private static final int SOURCE = 7;
    private static final int KEY_A = 20;
    private static final int KEY_B = 21;
    private static final Map<Integer, String> SECRETS = Map.of(KEY_A, "a1".repeat(32), KEY_B, "b2".repeat(32));
    private static final long MAX_AGE_MS = 4_000;
    private static final long PRICE = 100 * ShadowClusterRig.ONE;

    private final ShadowRestoreExternalDriverProcessTest outer = new ShadowRestoreExternalDriverProcessTest();
    private final List<Sender> senders = new ArrayList<>();

    @After
    public void cleanUp() throws Exception {
        for (final Sender s : senders) {
            s.halt();
        }
        outer.cleanUp();
        com.openexchange.core.KitTestSettings.restore("cluster.port.stride");
        ClusterPorts.resetStrideForTest();
    }

    /** One price receiver: its own key and session, a price of market 1 every 100 ms, a new session when one is lost. */
    private static final class Sender extends Thread {
        final int key;
        final String aeronDir;
        final String endpoints;
        final AtomicLong accepted = new AtomicLong();
        final AtomicLong notFollowed = new AtomicLong();
        final AtomicLong otherwiseRefused = new AtomicLong();
        final AtomicLong sessions = new AtomicLong();
        /** The price time of the last entry the core took. */
        volatile long lastAcceptedUs;
        /** False when the sender stopped without the core's answer to its last price: lastAcceptedUs may be one behind. */
        volatile boolean lastPriceAnswered;
        volatile String lastProblem = "";
        private volatile boolean running = true;
        private final long[] sentUs = new long[1024];
        private long answered;
        private boolean registered;

        Sender(final int key, final String aeronDir, final String endpoints) {
            super("price-sender-" + key);
            this.key = key;
            this.aeronDir = aeronDir;
            this.endpoints = endpoints;
            setDaemon(true);
        }

        void halt() throws InterruptedException {
            running = false;
            join(30_000);
            assertTrue("sender " + key + " ended", !isAlive());
        }

        @Override
        public void run() {
            while (running) {
                registered = false;
                try (AeronCluster cluster = AeronCluster.connect(new AeronCluster.Context()
                        .credentialsSupplier(new CoreCredentials(SessionClass.PRICE, key, HexFormat.of().parseHex(SECRETS.get(key)))
                                .sessionSupplier())
                        .egressListener((session, timestamp, buffer, offset, length, aeronHeader) -> onFrame(buffer, offset))
                        .errorHandler(t -> lastProblem = t.toString())
                        .egressChannel("aeron:udp?endpoint=localhost:0")
                        .ingressChannel("aeron:udp")
                        .aeronDirectoryName(aeronDir)
                        .ingressEndpoints(endpoints)
                        .messageTimeoutNs(TimeUnit.SECONDS.toNanos(5)))) {
                    sessions.incrementAndGet();
                    talk(cluster);
                } catch (final RuntimeException lost) {
                    lastProblem = lost.toString();
                }
            }
        }

        private void talk(final AeronCluster cluster) {
            final UnsafeBuffer buf = new UnsafeBuffer(new byte[512]);
            final MessageHeaderEncoder header = new MessageHeaderEncoder();
            long next = System.nanoTime();
            long corr = 1;
            long sent = 0;
            answered = 0;
            lastPriceAnswered = false;
            while (running && !cluster.isClosed()) {
                cluster.pollEgress();
                if (System.nanoTime() < next) {
                    Thread.onSpinWait();
                    java.util.concurrent.locks.LockSupport.parkNanos(1_000_000);
                    continue;
                }
                next += TimeUnit.MILLISECONDS.toNanos(100);
                final int length;
                if (!registered) {
                    length = TestAuth.encodeRegisterSession(buf, 1, SessionClass.PRICE, true, false, false, false, false, false,
                            false, false);
                } else {
                    final long nowUs = ChronoUnit.MICROS.between(Instant.EPOCH, Instant.now());
                    sentUs[(int) (++corr % sentUs.length)] = nowUs;
                    final ReferencePricesEncoder e = new ReferencePricesEncoder().wrapAndApplyHeader(buf, 0, header)
                            .correlationId(corr).senderSeq(corr);
                    e.pricesCount(1).next().marketId(1).sourceId(SOURCE).state(ReferencePriceState.LIVE).sources((short) 3)
                            .price(PRICE + corr % 100).priceTimeUs(nowUs).ageUs(0);
                    length = MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
                }
                if (cluster.offer(buf, 0, length) > 0 && registered) { // not taken: the next one is newer anyway
                    sent = corr;
                }
            }
            // the core may take the last price after the sender was told to stop: what it took is known from its answer
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (answered < sent && !cluster.isClosed() && System.nanoTime() < deadline) {
                cluster.pollEgress();
                java.util.concurrent.locks.LockSupport.parkNanos(1_000_000);
            }
            lastPriceAnswered = answered >= sent;
        }

        private void onFrame(final org.agrona.DirectBuffer buffer, final int offset) {
            final MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, offset);
            if (header.templateId() == AdminAckDecoder.TEMPLATE_ID) {
                final AdminAckDecoder ack = new AdminAckDecoder().wrapAndApplyHeader(buffer, offset, header);
                registered = ack.result() == AdminResult.ACCEPTED || ack.result() == AdminResult.DUPLICATE;
                if (!registered) {
                    lastProblem = "register: " + ack.result() + " " + ack.reason();
                }
            } else if (header.templateId() == ReferencePriceAckDecoder.TEMPLATE_ID) {
                final ReferencePriceAckDecoder ack = new ReferencePriceAckDecoder().wrapAndApplyHeader(buffer, offset, header);
                answered = ack.correlationId();
                if (ack.accepted() == 1) {
                    lastAcceptedUs = sentUs[(int) (ack.correlationId() % sentUs.length)];
                    accepted.incrementAndGet();
                } else if (ack.firstReason() == ReferencePriceRefusal.NOT_FOLLOWED) {
                    notFollowed.incrementAndGet();
                } else {
                    lastProblem = "refused: " + ack.firstReason();
                    otherwiseRefused.incrementAndGet();
                }
            }
        }

        @Override
        public String toString() {
            return "sender " + key + " accepted=" + accepted + " notFollowed=" + notFollowed + " otherwiseRefused="
                    + otherwiseRefused + " sessions=" + sessions + " lastProblem=" + lastProblem;
        }
    }

    private Sender sender(final int key, final Node viaDriverOf, final List<Node> nodes) {
        final StringBuilder endpoints = new StringBuilder();
        for (final Node n : nodes) {
            endpoints.append(endpoints.isEmpty() ? "" : ",").append(n.nodeId).append("=localhost:")
                    .append(com.openexchange.core.infrastructure.persistence.ClusterConfig.calculatePort(n.nodeId, n.portBase,
                            com.openexchange.core.infrastructure.persistence.ClusterConfig.CLIENT_FACING_PORT_OFFSET));
        }
        final Sender s = new Sender(key, viaDriverOf.aeronDir.toString(), endpoints.toString());
        senders.add(s);
        s.start();
        return s;
    }

    /** One gauge of market 1 on one member's /metrics page. */
    private static long gauge(final String page, final String name) {
        final String series = "core_market_reference_" + name + "{market=\"1\"} ";
        final int at = page.indexOf("\n" + series);
        assertTrue(name + " is on the page", at >= 0);
        final int from = at + 1 + series.length();
        return Long.parseLong(page.substring(from, page.indexOf('\n', from)).trim());
    }

    private static String page(final Node n) throws Exception {
        final String[] r = ArchiveFiles.get(n.probePort, "/metrics");
        assertNotNull("member " + n.nodeId + " answers", r);
        assertEquals("200", r[0]);
        return r[1];
    }

    private static String view(final Node n) throws Exception {
        final String page = page(n);
        final StringBuilder s = new StringBuilder();
        for (final String g : new String[] {"state", "price", "valid_until_cluster_ms", "sources", "followed_sender",
                "candidate_waiting"}) {
            s.append(g).append('=').append(gauge(page, g)).append(' ');
        }
        return s.toString();
    }

    private void await(final String what, final long seconds, final BooleanSupplier done) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        while (!done.getAsBoolean()) {
            assertTrue(what + ": " + senders, System.nanoTime() < deadline);
            Thread.sleep(20);
        }
    }

    private static boolean all(final List<Node> nodes, final String gauge, final long expected) {
        try {
            for (final Node n : nodes) {
                if (gauge(page(n), gauge) != expected) {
                    return false;
                }
            }
            return true;
        } catch (final Exception e) {
            throw new AssertionError("reading the metrics", e);
        }
    }

    @Test(timeout = 600_000)
    public void thePriceOutlivesTheLeaderAndIsStaleAtOneLogTimeOnEveryMember() throws Exception {
        System.setProperty("cluster.port.stride", Integer.toString(ClusterPorts.SHARED_HOST_STRIDE));
        ClusterPorts.resetStrideForTest();
        final int portBase = 24200;
        final List<Node> nodes = new ArrayList<>();
        final StringBuilder keys = new StringBuilder(TestAuth.KEYS);
        SECRETS.forEach((id, secret) -> keys.append(';').append(id).append(":PRICE:").append(secret).append("::users=*"));
        final Map<String, String> env = Map.of("SNAPSHOT_MODE", "off", CoreAuth.POLICY.keysEnv(), keys.toString());
        for (int i = 0; i < 3; i++) {
            final Node n = outer.new Node("reference-price-" + i + "-", portBase, i, 3);
            nodes.add(n);
            n.startDriver();
            n.startEngine(env, List.of());
        }
        for (final Node n : nodes) {
            n.awaitReady(180_000);
        }
        final Clients c = outer.new Clients(nodes);
        c.adopt();
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[512]);
        final ReferencePriceConfigSetEncoder e = new ReferencePriceConfigSetEncoder()
                .wrapAndApplyHeader(buf, 0, new MessageHeaderEncoder()).correlationId(0x82L).configVersion(1).marketId(1)
                .mode(ReferenceMode.RECORD).sourceId(SOURCE).maxAgeUs(TimeUnit.MILLISECONDS.toMicros(MAX_AGE_MS)).stepBps(100)
                .stepConfirm(3).maxSkewUs(1_000_000).collarBps(0).required(BoolFlag.FALSE).haltBps(0).haltTrades(0);
        CoreRestoreRig.offer(c.admin, buf, MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength(), c.all);
        CoreRestoreRig.await(c.all, () -> c.admin.in.count(f -> f.startsWith("ADMINACK ref=82 result=ACCEPTED")) > 0,
                System.currentTimeMillis() + 60_000, "the settings must be accepted");
        // the leader answers when it has applied the entry; the followers apply it on their own time
        await("on, and nothing received yet", 30, () -> all(nodes, "state", 3));
        c.close();

        // both senders run; the market follows the first one only
        final Node leader = ShadowRestoreExternalDriverProcessTest.awaitLeader(nodes);
        final List<Node> survivors = nodes.stream().filter(n -> n != leader).toList();
        final Sender a = sender(KEY_A, survivors.get(0), nodes);
        await("A is followed", 60, () -> a.accepted.get() > 5);
        final Sender b = sender(KEY_B, survivors.get(1), nodes);
        await("B is refused, A goes on", 60, () -> b.notFollowed.get() > 5 && a.accepted.get() > 10);
        assertEquals("B is not the followed one", 0L, b.accepted.get());
        await("every member follows A", 30, () -> all(nodes, "followed_sender", KEY_A) && all(nodes, "state", 1));

        // the leader dies with prices running (the helper then waits 12 s: longer than a price lives)
        final long before = a.accepted.get() + b.accepted.get();
        leader.killEngine();
        final Node next = ShadowRestoreExternalDriverProcessTest.awaitLeader(survivors);
        final long afterElection = a.accepted.get() + b.accepted.get();
        await("prices are taken under the new leader", 60, () -> a.accepted.get() + b.accepted.get() > afterElection + 20);
        await("and live on both survivors", 30, () -> all(survivors, "state", 1));

        // whoever is followed now stops: the other one takes over
        final long followed = gauge(page(next), "followed_sender");
        assertTrue("one of the two: " + followed, followed == KEY_A || followed == KEY_B);
        final Sender first = followed == KEY_A ? a : b;
        final Sender second = first == a ? b : a;
        final long taken = second.accepted.get();
        first.halt();
        await("the other sender takes over", 60, () -> second.accepted.get() > taken + 5);
        await("on every member", 30, () -> all(survivors, "followed_sender", second.key) && all(survivors, "state", 1));

        // the killed member comes back and rebuilds the price from the log
        leader.startEngine(env, List.of());
        leader.awaitReady(180_000);
        await("it follows the same sender", 60, () -> all(nodes, "followed_sender", second.key) && all(nodes, "state", 1));

        // all prices stop while other commands move the log time: one member after the other is asked, over and over
        final Clients others = outer.new Clients(nodes);
        others.deposits(1);
        second.halt();
        assertTrue("the core answered the last price: " + second, second.lastPriceAnswered);
        final int[] live = new int[3];
        final int[] stale = new int[3];
        final long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(MAX_AGE_MS + 3_000);
        while (System.nanoTime() < until) {
            others.deposits(1);
            for (final Node n : nodes) {
                final long ageBefore = gauge(page(n), "age_ms");
                final String page = page(n);
                final long age = gauge(page, "age_ms");
                if (age != ageBefore || Math.abs(age - MAX_AGE_MS) <= 2) {
                    continue; // the log moved in between, or the millisecond of the bound itself
                }
                // the last price time is one number, so an age is a log time: the state must follow from it alone
                final long state = gauge(page, "state");
                assertEquals("member " + n.nodeId + " at age " + age + " ms", age < MAX_AGE_MS ? 1L : 2L, state);
                (state == 1 ? live : stale)[n.nodeId]++;
            }
            Thread.sleep(5);
        }
        for (int i = 0; i < 3; i++) {
            assertTrue("member " + i + " was seen live " + live[i] + " and stale " + stale[i], live[i] >= 3 && stale[i] >= 3);
        }
        final String expected = view(nodes.get(0));
        for (final Node n : nodes) {
            assertEquals("member " + n.nodeId, expected, view(n));
        }
        assertEquals("the price lived for its age and no longer", second.lastAcceptedUs / 1_000 + MAX_AGE_MS,
                gauge(page(nodes.get(0)), "valid_until_cluster_ms"), 2.0);
        assertTrue("no price was refused for another reason: " + senders, a.otherwiseRefused.get() + b.otherwiseRefused.get() == 0);
        System.out.println("GREEN reference price on processes: leader member " + leader.nodeId + " killed after " + before
                + " prices, member " + next.nodeId + " leads; stale on every member at the same log time (live/stale samples "
                + java.util.Arrays.toString(live) + "/" + java.util.Arrays.toString(stale) + "); " + expected + senders);
        CloseHelper.quietClose(others);
    }
}
