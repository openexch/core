package com.openexchange.core.cluster;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.Test;

import com.openexchange.core.cluster.ShadowClusterRig.Member;

import io.aeron.driver.media.ReceiveChannelEndpoint;

/** Temporary: one follower gets nothing of the log for a moment while 100,000 orders come; when does it have them all? */
public class FollowerOverrunCountTest {
    @Test(timeout = 1_200_000)
    public void aFollowerThatMissesAMoment() throws Exception {
        for (final int ms : new int[] {0, 20, 100, 300, 1000}) {
            final AtomicBoolean drop = new AtomicBoolean();
            final AtomicLong dropped = new AtomicLong();
            try (ReplicaRig r = new ReplicaRig(28_000, "overrun-" + ms)) {
                for (final Member m : r.rig.members) {
                    m.afterConfig = x -> x.cfg.mediaDriverContext().receiveChannelEndpointSupplier((ch, d, st, c) ->
                            new ReceiveChannelEndpoint(ch, d, st, c) {
                                @Override
                                public int onDataPacket(final io.aeron.protocol.DataHeaderFlyweight h,
                                                        final org.agrona.concurrent.UnsafeBuffer b, final int length,
                                                        final java.net.InetSocketAddress from, final int transport) {
                                    if (h.streamId() == 100 && drop.get() && x.id == victim) {
                                        dropped.incrementAndGet();
                                        return 0;
                                    }
                                    return super.onDataPacket(h, b, length, from, transport);
                                }
                            });
                }
                r.bootAll();
                final Member leader = r.rig.awaitLeader(null);
                final Member host = r.rig.followerOtherThan(leader, null);
                victim = r.rig.followerOtherThan(leader, host).id;
                r.story(host, 4);
                final Member v = r.rig.members.get(victim);
                final Thread t = new Thread(() -> {
                    try {
                        while (!has(v, 30_000)) {
                            Thread.sleep(1);
                        }
                        drop.set(ms > 0);
                        Thread.sleep(ms);
                        drop.set(false);
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
                t.start();
                final java.lang.reflect.Method bulk = ShadowEquivalenceClusterTest.class
                        .getDeclaredMethod("bulk", ReplicaRig.class, int.class);
                bulk.setAccessible(true);
                bulk.invoke(null, r, 100_000);
                final long end = System.nanoTime();
                t.join();
                final long[] at = {-1, -1, -1};
                r.rig.await(() -> {
                    boolean all = true;
                    for (final Member m : r.rig.members) {
                        if (at[m.id] < 0 && has(m, 100_008)) {
                            at[m.id] = (System.nanoTime() - end) / 1_000_000;
                        }
                        all &= at[m.id] >= 0;
                    }
                    return all || System.nanoTime() - end > 90_000_000_000L;
                }, 100_000, "never");
                System.out.println("[overrun] silent for ms=" + ms + " dropped=" + dropped.get() + " leader=" + leader.id
                        + " victim=" + victim + " has the last order after ms: " + java.util.Arrays.toString(at));
            }
        }
    }

    private static volatile int victim = -1;

    private static boolean has(final Member m, final long id) {
        try {
            return m.service.engine().orders().orders().get(id) != null;
        } catch (final RuntimeException changing) {
            return false;
        }
    }
}
