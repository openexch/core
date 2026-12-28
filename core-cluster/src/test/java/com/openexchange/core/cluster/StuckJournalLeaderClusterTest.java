// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.infrastructure.InfrastructureConstants;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.journal.JournalDrill;
import com.openexchange.core.infrastructure.journal.MoneyJournal;
import com.openexchange.core.infrastructure.journal.MoneyJournalWriterAgent;
import org.agrona.CloseHelper;
import org.agrona.concurrent.AgentRunner;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * A three-member core whose LEADER's money journal writer stops taking records. The service thread blocks on the full
 * ring, the consensus module's heartbeats go on. With the limit the leader's journal asks for the member's exit, the
 * exit is taken (here: the member is closed, {@code OrderJournalDriverLossProcessTest} takes it in a real process),
 * another member leads, the deposits go on, and the member that returns writes every missing record from the log.
 * Without a limit the leader stays and nothing is acknowledged.
 */
public class StuckJournalLeaderClusterTest {

    private static final int RING = 65_536;
    /** Above the ring's records (a deposit takes less than 128 ring bytes, more than 64). */
    private static final int MORE_THAN_THE_RING = RING / 64 + 500;
    private static final long LIMIT_MS = 3_000;

    private static final class Wiring implements AutoCloseable {
        final Map<Integer, AgentRunner> writers = new HashMap<>();
        final Map<Integer, MoneyJournal> journals = new HashMap<>();
        final Map<Integer, Boolean> held = new ConcurrentHashMap<>();
        final Map<Integer, String> exits = new ConcurrentHashMap<>();

        Wiring(final ShadowClusterRig rig, final long limitMs) {
            for (final ShadowClusterRig.Member m : rig.members) {
                m.beforeLaunch = svc -> {
                    final MoneyJournal j = JournalDrill.money(RING, limitMs);
                    j.onStuck(reason -> exits.put(m.id, reason));
                    journals.put(m.id, j);
                    svc.setMoneyJournal(j);
                };
                m.beforeContainer = mm -> {
                    JournalDrill.gate(() -> !held.getOrDefault(mm.id, false));
                    try {
                        final AgentRunner w = new AgentRunner(new BackoffIdleStrategy(), Throwable::printStackTrace, null,
                                new MoneyJournalWriterAgent(journals.get(mm.id),
                                        mm.cfg.aeronArchiveContext().clone()::clone,
                                        InfrastructureConstants.MONEY_JOURNAL_CHANNEL,
                                        InfrastructureConstants.MONEY_JOURNAL_STREAM_ID));
                        writers.put(mm.id, w);
                        AgentRunner.startOnThread(w);
                    } finally {
                        JournalDrill.gate(null);
                    }
                };
            }
        }

        @Override
        public void close() {
            held.clear();
            journals.values().forEach(MoneyJournal::close); // a blocked service thread leaves
            writers.values().forEach(CloseHelper::quietClose);
        }
    }

    @Test(timeout = 300_000)
    public void aLeaderWithAStuckJournalIsReplacedAndReturnsWithACompleteJournal() throws Exception {
        try (ShadowClusterRig rig = new ShadowClusterRig(28600, "stuck-journal-leader");
             Wiring w = new Wiring(rig, LIMIT_MS)) {
            rig.bootAll();
            final ShadowClusterRig.Member leader = rig.awaitLeader(null);
            final ShadowClusterRig.Member f = rig.followerOtherThan(leader, null);
            final ShadowClusterRig.Client admin = rig.connect(SessionClass.ADMIN, f);
            rig.adopt(admin);
            rig.armMoneyJournal(admin);
            final ShadowClusterRig.Client tool = rig.connect(SessionClass.TOOL, f).withIdentity();
            tool.deposits(100);

            w.held.put(leader.id, true);
            final long t0 = System.nanoTime();
            final long[] exitMs = {0};
            tool.deposits(MORE_THAN_THE_RING, () -> {
                rig.await(() -> w.exits.containsKey(leader.id), 60_000, () -> "the stuck leader never asked for its exit; "
                        + rig.roles() + ", ring " + w.journals.get(leader.id).ringBuffer().size());
                exitMs[0] = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                CloseHelper.quietClose(w.writers.remove(leader.id));
                rig.kill(leader);
            }); // returns when every deposit is acknowledged: by the new leader
            final ShadowClusterRig.Member now = rig.awaitLeader(leader);
            tool.deposits(100);
            assertEquals("only the stuck member asked: " + w.exits, java.util.Set.of(leader.id), w.exits.keySet());

            Thread.sleep(12_000); // the closed member's mark files time out
            w.held.remove(leader.id);
            rig.restart(leader); // its replay is more than the ring holds
            final int total = 200 + MORE_THAN_THE_RING;
            rig.await(() -> rig.members.stream().allMatch(
                    m -> MoneyJournalReplicationClusterTest.journal(rig, m).size() >= total), 90_000,
                    () -> "every member journals " + total + " records; the returned member holds "
                            + MoneyJournalReplicationClusterTest.journal(rig, leader).size());
            final TreeMap<Long, byte[]> want = MoneyJournalReplicationClusterTest.journal(rig, now);
            for (final ShadowClusterRig.Member m : rig.members) {
                final TreeMap<Long, byte[]> got = MoneyJournalReplicationClusterTest.journal(rig, m);
                assertEquals("member " + m.id + " from 1", 1L, (long) got.firstKey());
                assertEquals("member " + m.id + " to the head", total, (long) got.lastKey());
                assertEquals("member " + m.id + " dense", total, got.size());
                got.forEach((seq, bytes) -> assertTrue("member " + m.id + " record " + seq + " differs",
                        Arrays.equals(want.get(seq), bytes)));
            }
            assertEquals("the replay asked for no exit: " + w.exits, 1, w.exits.size());
            System.out.println("GREEN stuck journal: leader " + leader.id + " asked for its exit " + exitMs[0]
                    + " ms after the writer stopped, member " + now.id + " led, " + total
                    + " records dense and equal on every member | " + w.exits.get(leader.id));
        }
    }

    /** Control: without a limit the blocked leader keeps leading and the exchange stands still. */
    @Test(timeout = 300_000)
    public void controlWithoutALimitTheStuckLeaderStaysAndNothingIsAcknowledged() throws Exception {
        try (ShadowClusterRig rig = new ShadowClusterRig(28700, "stuck-journal-no-limit");
             Wiring w = new Wiring(rig, TimeUnit.DAYS.toMillis(1))) {
            rig.bootAll();
            final ShadowClusterRig.Member leader = rig.awaitLeader(null);
            final ShadowClusterRig.Member f = rig.followerOtherThan(leader, null);
            final ShadowClusterRig.Client admin = rig.connect(SessionClass.ADMIN, f);
            rig.adopt(admin);
            rig.armMoneyJournal(admin);
            final ShadowClusterRig.Client tool = rig.connect(SessionClass.TOOL, f).withIdentity();
            tool.deposits(100);
            w.held.put(leader.id, true);
            final long holdMs = 10 * rig.leaderHeartbeatTimeoutMs + 10_000;
            tool.deposits(MORE_THAN_THE_RING, () -> {
                rig.await(() -> w.journals.get(leader.id).backpressureEvents() > 0, 60_000, "the ring never filled");
                rig.pumpMs(2_000);
                final long acked = tool.in.lastDepositAckCorr;
                rig.pumpMs(holdMs);
                assertEquals("nothing is acknowledged while the leader is blocked", acked, tool.in.lastDepositAckCorr);
                assertEquals("the blocked leader keeps leading for " + holdMs + " ms", leader.id,
                        rig.awaitLeader(null).id);
                System.out.println("[stuck journal] control: member " + leader.id + " led " + holdMs
                        + " ms while blocked (heartbeat timeout " + rig.leaderHeartbeatTimeoutMs + " ms), last ack "
                        + acked + "; " + rig.roles());
                w.held.remove(leader.id);
            });
            assertTrue("no exit was asked for: " + w.exits, w.exits.isEmpty());
        }
    }
}
