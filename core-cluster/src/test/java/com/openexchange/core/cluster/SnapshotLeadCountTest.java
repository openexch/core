// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.infrastructure.generated.SessionClass;
import io.aeron.AeronCounters;
import io.aeron.CncFileDescriptor;
import io.aeron.cluster.ClusterControl;
import io.aeron.cluster.ElectionState;
import org.agrona.IoUtil;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.AtomicCounter;
import org.agrona.concurrent.status.CountersReader;
import org.junit.Assume;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.nio.MappedByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Counts how often three members lose their leader around a snapshot, on a machine that is short of CPU. A few requests, a
 * snapshot, wait until every member has it and {@link #AFTER_MS} more, and again; after every {@link #KILL_EVERY} snapshots
 * the leader is killed and started again. It runs for as many minutes as {@code SNAPSHOT_LEAD_MINUTES} says, and not at all
 * without it.
 *
 * <p>The lead is lost when the leadership term rises between the request and the end of that wait: nobody killed a member
 * then. A member that leaves the leader and comes back to it in the same term is counted by itself.</p>
 */
public class SnapshotLeadCountTest {
    private static final int KILL_EVERY = 20, REQUESTS = 10;
    /** A follower notices a leader that stood still up to one heartbeat timeout (1 s) after the last heartbeat. */
    private static final long AFTER_MS = 1_500;
    private static final int ROLE = AeronCounters.CLUSTER_NODE_ROLE_TYPE_ID, TERM = AeronCounters.CLUSTER_LEADERSHIP_TERM_ID_TYPE_ID;
    private static final int ELECTION = AeronCounters.CLUSTER_ELECTION_STATE_TYPE_ID;
    private static final int SNAPSHOTS = AeronCounters.CLUSTER_SNAPSHOT_COUNTER_TYPE_ID;
    private static final int LONGEST_CYCLE = AeronCounters.CLUSTER_MAX_CYCLE_TIME_TYPE_ID;

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    private HoldMembers m;
    private final MappedByteBuffer[] maps = new MappedByteBuffer[3];
    private final CountersReader[] counters = new CountersReader[3];
    private final Object[] mapped = new Object[3];

    private int asked, made, lost, left, between, clusters, givenUp;
    private long longestStall;
    private final List<Long> termsAfterKill = new ArrayList<>(), msAfterKill = new ArrayList<>(), termsAfterLoss = new ArrayList<>();
    private long lastTerm;

    @Test
    public void count() throws Exception {
        final String minutes = System.getenv("SNAPSHOT_LEAD_MINUTES");
        Assume.assumeTrue("SNAPSHOT_LEAD_MINUTES is not set", minutes != null && !minutes.isBlank());
        final long begin = System.nanoTime(), until = begin + TimeUnit.MINUTES.toNanos(Long.parseLong(minutes.strip()));
        try {
            while (System.nanoTime() < until) {
                final Path work = tmp.newFolder("cluster-" + ++clusters).toPath();
                try (HoldMembers rig = new HoldMembers(work)) {
                    m = rig;
                    oneCluster(until);
                } catch (final AssertionError | RuntimeException stuck) {
                    givenUp++;
                    say("cluster " + clusters + " given up: " + states() + stuck);
                } finally {
                    unmapAll();
                }
                IoUtil.delete(work.toFile(), true);
            }
        } finally {
            say(String.format(Locale.ROOT, "totals: snapshots=%d made=%d lead_lost=%d per_100=%.2f left_and_back=%d lost_between=%d"
                            + " terms_after_loss=%s kills=%d terms_after_kill=%s ms_after_kill=%s longest_leader_stall_ms=%d"
                            + " clusters=%d given_up=%d minutes=%d cpus=%d", asked, made, lost, asked == 0 ? 0 : 100.0 * lost / asked,
                    left, between, termsAfterLoss, termsAfterKill.size(), termsAfterKill, msAfterKill, longestStall, clusters, givenUp,
                    TimeUnit.NANOSECONDS.toMinutes(System.nanoTime() - begin), Runtime.getRuntime().availableProcessors()));
        }
        assertTrue("snapshots were asked", asked > 0);
        assertEquals("clusters that found no leader or lost a member", 0, givenUp);
    }

    private void oneCluster(final long until) throws Exception {
        m.settings = (member, env) -> env.put("TRANSPORT_DRIVER_THREADING", "dedicated");
        m.startAll();
        m.connect(SessionClass.ADMIN);
        m.connect(SessionClass.TOOL);
        m.genesis();
        reconnect();
        m.await("one leader in one term", () -> settled(-1));
        lastTerm = value(leader(), TERM);
        for (int n = 1; System.nanoTime() < until; n++) {
            requests();
            snapshot();
            if (n % KILL_EVERY == 0) {
                killTheLeader();
            }
        }
    }

    private void snapshot() {
        m.await("one leader in one term", () -> settled(-1));
        final int leader = leader();
        final long term = value(leader, TERM);
        if (term != lastTerm) {
            between++;
            say("lead lost between snapshots: term " + lastTerm + " to " + term);
            lastTerm = term;
        }
        // a leader that lost the lead under a snapshot still has the request, and serves it when it leads again
        final AtomicCounter toggle = ClusterControl.findControlToggle(counters[leader], 0);
        assertTrue("member " + leader + " has a control toggle", toggle != null);
        final long[] had = new long[3];
        m.await("the last request of member " + leader + " is served", () -> ClusterControl.ToggleState.get(toggle)
                == ClusterControl.ToggleState.NEUTRAL);
        for (int i = 0; i < 3; i++) {
            had[i] = value(i, SNAPSHOTS);
            restartLongestCycle(i);
        }
        if (value(leader, ROLE) != 2 || value(leader, TERM) != term) {
            return; // the lead went before the request: the next round counts it as lost between snapshots
        }
        final Instant at = Instant.now();
        final long askedNs = System.nanoTime();
        if (!ClusterControl.ToggleState.SNAPSHOT.toggle(toggle)) {
            return;
        }
        asked++;
        final boolean[] all = {false}, moved = {false};
        final long[] allNs = {0};
        m.await("the snapshot, or another term", () -> {
            boolean every = true;
            for (int i = 0; i < 3; i++) {
                every &= value(i, SNAPSHOTS) > had[i];
                moved[0] |= value(i, ELECTION) != ElectionState.CLOSED.code() || value(i, TERM) != term;
            }
            all[0] |= every;
            return every || moved[0] || System.nanoTime() - askedNs > 40_000_000_000L;
        });
        allNs[0] = System.nanoTime();
        m.await("the time after the snapshot", () -> {
            boolean every = true;
            for (int i = 0; i < 3; i++) {
                every &= value(i, SNAPSHOTS) > had[i];
                moved[0] |= value(i, ELECTION) != ElectionState.CLOSED.code() || value(i, TERM) != term;
            }
            all[0] |= every;
            return System.nanoTime() - allNs[0] > TimeUnit.MILLISECONDS.toNanos(AFTER_MS);
        });
        m.await("one leader in one term after the snapshot", () -> settled(-1));
        final long settledMs = (System.nanoTime() - askedNs) / 1_000_000;
        final int next = leader();
        lastTerm = value(next, TERM);
        final boolean gone = lastTerm > term;
        made += all[0] ? 1 : 0;
        lost += gone ? 1 : 0;
        left += moved[0] && !gone ? 1 : 0;
        if (gone) {
            termsAfterLoss.add(lastTerm - term);
        }
        final long stall = stall(leader);
        longestStall = Math.max(longestStall, stall);
        say("snapshot " + asked + (all[0] ? " made" : " not made") + (gone ? " LEAD LOST" : moved[0] ? " a member left and came back" : "")
                + " term " + term + " to " + lastTerm + " leader " + leader + " to " + next + " leader_stall_ms=" + stall
                + " follower_stalls_ms=" + stall((leader + 1) % 3) + "," + stall((leader + 2) % 3)
                + " all_have_it_ms=" + (allNs[0] - askedNs) / 1_000_000 + " settled_ms=" + settledMs);
        if (moved[0]) {
            whatTheySaid(at);
        }
    }

    /** SIGKILL to the leader; the time until another one leads, and the terms it took. Then the member comes back. */
    private void killTheLeader() throws Exception {
        final int old = leader();
        if (old < 0) {
            return; // the lead is just changing: the next round kills
        }
        final long term = value(old, TERM), at = System.nanoTime();
        m.members[old].destroyForcibly().waitFor();
        m.await("another leader", () -> settled(old));
        final long ms = (System.nanoTime() - at) / 1_000_000;
        final int next = leader();
        final long now = value(next, TERM);
        termsAfterKill.add(now - term);
        msAfterKill.add(ms);
        m.rest(HoldMembers.DEAD_MS);
        m.start(old);
        m.await("the killed member is back", () -> settled(-1));
        lastTerm = value(leader(), TERM);
        say("killed leader " + old + " in term " + term + ": member " + next + " led after " + ms + " ms, terms used " + (now - term)
                + "; all three together in term " + lastTerm);
        reconnect();
    }

    private void requests() throws Exception {
        try {
            for (int i = 0; i < REQUESTS; i++) {
                m.feed(SessionClass.TOOL);
            }
        } catch (final AssertionError lostSession) { // the session ended with a leader; what the member count says is not touched
            say("a new session: " + String.valueOf(lostSession.getMessage()).lines().findFirst().orElse(""));
            reconnect();
        }
    }

    private void reconnect() throws Exception {
        m.disconnect();
        m.connect(SessionClass.TOOL);
    }

    // ------------------------------------------------------------------------------------- what the members' counters say

    /** All members but {@code without} (-1 = none) are out of their elections, in one term and with one leader. */
    private boolean settled(final int without) {
        long term = -1;
        int leaders = 0;
        for (int i = 0; i < 3; i++) {
            if (i == without) {
                continue;
            }
            map(i);
            final long t = value(i, TERM);
            if (value(i, ELECTION) != ElectionState.CLOSED.code() || t < 0 || term >= 0 && t != term) {
                return false;
            }
            term = t;
            leaders += value(i, ROLE) == 2 ? 1 : 0;
        }
        return leaders == 1;
    }

    private int leader() {
        for (int i = 0; i < 3; i++) {
            if (value(i, ROLE) == 2) {
                return i;
            }
        }
        return -1;
    }

    private String states() {
        final StringBuilder b = new StringBuilder();
        for (int i = 0; i < 3; i++) {
            final Process p = m == null ? null : m.members[i];
            b.append("member ").append(i).append(p == null ? " not started" : p.isAlive() ? " runs" : " ended " + p.exitValue());
            if (p != null) {
                b.append(" election state ").append(value(i, ELECTION)).append(" role ").append(value(i, ROLE)).append(" term ")
                        .append(value(i, TERM));
            }
            b.append("; ");
        }
        return b.toString();
    }

    /** The counters of the member's run of now: a member that starts again makes a new file. */
    private void map(final int i) {
        final File f = new File(m.aeronDir(i), CncFileDescriptor.CNC_FILE);
        final Object key;
        try {
            final BasicFileAttributes a = Files.readAttributes(f.toPath(), BasicFileAttributes.class);
            key = a.size() == 0 ? null : a.fileKey();
        } catch (final IOException none) {
            return;
        }
        if (key == null || counters[i] != null && Objects.equals(key, mapped[i])) {
            return;
        }
        unmap(i);
        final MappedByteBuffer map = IoUtil.mapExistingFile(f, "counters of member " + i);
        final UnsafeBuffer meta = CncFileDescriptor.createMetaDataBuffer(map);
        if (meta.getIntVolatile(CncFileDescriptor.cncVersionOffset(0)) == 0) { // its driver is still writing it
            IoUtil.unmap(map);
            return;
        }
        maps[i] = map;
        mapped[i] = key;
        counters[i] = new CountersReader(CncFileDescriptor.createCountersMetaDataBuffer(map, meta),
                CncFileDescriptor.createCountersValuesBuffer(map, meta));
    }

    private void unmap(final int i) {
        counters[i] = null;
        mapped[i] = null;
        if (maps[i] != null) {
            IoUtil.unmap(maps[i]);
            maps[i] = null;
        }
    }

    private void unmapAll() {
        for (int i = 0; i < 3; i++) {
            unmap(i);
        }
    }

    private int counter(final int i, final int type) {
        final CountersReader c = counters[i];
        if (c == null || !m.members[i].isAlive()) {
            return -1;
        }
        for (int id = 0; id <= c.maxCounterId(); id++) {
            final int state = c.getCounterState(id);
            if (state == CountersReader.RECORD_UNUSED) {
                break;
            }
            if (state == CountersReader.RECORD_ALLOCATED && c.getCounterTypeId(id) == type) {
                return id;
            }
        }
        return -1;
    }

    /** -1 when the member does not run or has no such counter. */
    private long value(final int i, final int type) {
        final int id = i < 0 ? -1 : counter(i, type);
        return id < 0 ? -1 : counters[i].getCounterValue(id);
    }

    /** The counter holds the longest cycle of the consensus module since the start of the member; from here on, since now. */
    private void restartLongestCycle(final int i) {
        final int id = counter(i, LONGEST_CYCLE);
        if (id >= 0) {
            new AtomicCounter(counters[i].valuesBuffer(), id).setRelease(0);
        }
    }

    private long stall(final int i) {
        final long ns = value(i, LONGEST_CYCLE);
        return ns < 0 ? -1 : ns / 1_000_000;
    }

    /** The members' own lines since {@code at} that say why somebody left the leader. */
    private void whatTheySaid(final Instant at) {
        final String since = at.toString().substring(0, 19);
        for (int i = 0; i < 3; i++) {
            try {
                m.log(i).lines().filter(l -> l.startsWith("20") && l.compareTo(since) >= 0)
                        .filter(l -> l.contains("Aeron error") || l.contains("watchdog")).limit(8)
                        .map(l -> l.length() > 300 ? l.substring(0, 300) : l).forEach(new Said(i));
            } catch (final IOException unreadable) {
                say("member " + i + ": " + unreadable);
            }
        }
    }

    private record Said(int member) implements java.util.function.Consumer<String> {
        @Override
        public void accept(final String line) {
            say("  member " + member + ": " + line);
        }
    }

    private static void say(final String what) {
        System.out.println("[LEAD] " + Instant.now() + " " + what);
    }
}
