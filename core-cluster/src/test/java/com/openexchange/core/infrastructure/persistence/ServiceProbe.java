// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.member.MemberProbe;
import com.openexchange.cluster.member.SnapshotModeCounters;
import com.openexchange.cluster.member.MemberShadowHousekeeping;
import com.openexchange.cluster.member.MemberShadowProducer;
import com.openexchange.cluster.NodeReadiness;
import com.openexchange.cluster.SnapshotEnvelope;
import org.agrona.ExpandableArrayBuffer;

import java.lang.reflect.Field;

/**
 * The package-private reads the cluster-level restore tests need from a live {@link CoreClusteredService}
 * (its snapshot image, readiness, term id, halt seam). Public test helper; the service itself is not changed.
 */
public final class ServiceProbe {

    private ServiceProbe() {
    }

    /**
     * The service's snapshot bytes exactly as {@code onTakeSnapshot} would write them (kit envelope + payload), encoded
     * on the calling thread: only for an engine no other thread is applying to (a unit
     * test's own apply, a hook already on the service thread). A RUNNING member's image is
     * {@link #imageOnServiceThread}: the encode is not a pure read (shared scratch lists, cached map iterators, the
     * order event ring's first-touch chunk), so encoding from a test thread can write into the live engine.
     */
    public static byte[] image(final CoreClusteredService service) {
        final ExpandableArrayBuffer buffer = new ExpandableArrayBuffer(64 * 1024);
        final int n = CoreClusteredService.encodeSnapshot(service.engine(), buffer, new SnapshotEnvelope());
        final byte[] out = new byte[n];
        buffer.getBytes(0, out);
        return out;
    }

    private static Object field(final CoreClusteredService service, final String name) {
        return field(CoreClusteredService.class, service, name);
    }

    private static Object field(final Class<?> type, final Object owner, final String name) {
        try {
            final Field f = type.getDeclaredField(name);
            f.setAccessible(true);
            return f.get(owner);
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError("cannot read " + type.getSimpleName() + "." + name, e);
        }
    }

    /**
     * A running member's image, encoded on its service thread between callbacks ({@link ServiceThreadProbes}: the
     * member's container must have been launched with {@link ServiceThreadProbes#wrap}), so the encode never races the
     * apply. Throws when the service thread has not run it within {@code timeoutMs} (a member that is not cycling:
     * killed, stopped, or failed).
     */
    public static byte[] imageOnServiceThread(final CoreClusteredService service, final long timeoutMs) {
        return ServiceThreadProbes.run(service, () -> image(service), timeoutMs);
    }

    /**
     * A running member's log position and image, read together on its service thread between callbacks: the image is
     * the state at exactly that position (the frame end of the last log frame the service saw). A position read on
     * another thread says nothing about the bytes of an image encoded before or after it.
     */
    public static ServiceThreadProbes.At positionAndImage(final CoreClusteredService service, final long timeoutMs) {
        return ServiceThreadProbes.positionAndImage(service, timeoutMs);
    }

    /** A running member's log position, read on its service thread. */
    public static long logPositionOnServiceThread(final CoreClusteredService service, final long timeoutMs) {
        return ServiceThreadProbes.logPosition(service, timeoutMs);
    }

    /** {@link ServiceThreadProbes#arm}: the image at the first log frame callback at or after {@code atLeast}. */
    public static ServiceThreadProbes.Armed armCapture(final CoreClusteredService service, final long atLeast,
                                                       final long timeoutMs) {
        return ServiceThreadProbes.arm(service, atLeast, timeoutMs);
    }

    /** Drops the member's armed capture, if any. */
    public static void disarmCapture(final CoreClusteredService service) {
        ServiceThreadProbes.disarm(service);
    }

    /**
     * Runs {@code read} on a running member's service thread between callbacks (as {@link #imageOnServiceThread}), so a
     * read of the engine's state never races an apply.
     */
    public static <T> T onServiceThread(final CoreClusteredService service,
                                        final java.util.concurrent.Callable<T> read, final long timeoutMs) {
        return ServiceThreadProbes.run(service, read, timeoutMs);
    }

    /** The service's {@code cluster.logPosition()}: in {@code onTakeSnapshot} the position of the SNAPSHOT action. */
    public static long logPosition(final CoreClusteredService service) {
        return ((io.aeron.cluster.service.Cluster)field(service, "cluster")).logPosition();
    }

    /** {@code core_log_position}: the log position of the last ingress message the service applied (-1 = none). */
    public static long coreLogPosition(final CoreClusteredService service) {
        return ((com.openexchange.core.infrastructure.metrics.CoreNodeMetrics)field(service, "nodeMetrics"))
                .lastLogPosition();
    }

    /**
     * The service's own series of {@code /metrics} ({@code core_snapshot_*}, role, positions, histograms) as the node
     * endpoint renders them from its {@code nodeMetrics}; the engine gauges the service registers are left out.
     */
    public static String nodeMetricsText(final CoreClusteredService service) {
        return new com.openexchange.core.infrastructure.metrics.CoreMetricsBody(
                (com.openexchange.core.infrastructure.metrics.CoreNodeMetrics)field(service, "nodeMetrics")).render();
    }

    /** The value text of the unlabelled series {@code name} in a Prometheus body; null when the series is absent. */
    public static String seriesValue(final String body, final String name) {
        for (final String line : body.split("\n")) {
            if (line.startsWith(name + " ")) {
                return line.substring(name.length() + 1).trim();
            }
        }
        return null;
    }

    /** The service's journal retention thread; null when it did not start. */
    public static com.openexchange.cluster.journal.JournalRetentionAgent journalRetention(
            final CoreClusteredService service) {
        return (com.openexchange.cluster.journal.JournalRetentionAgent)field(service, "journalRetention");
    }

    /** The detail line of {@code /health} and {@code /ready} as the node endpoint serves it. */
    public static String probeDetail(final CoreClusteredService service) {
        return probe(service).detail();
    }

    /** The whole {@code /metrics} body as the node endpoint renders it. */
    public static String metrics(final CoreClusteredService service) {
        try {
            final java.lang.reflect.Method m = CoreClusteredService.class.getDeclaredMethod("metricsBody");
            m.setAccessible(true);
            return ((com.openexchange.core.infrastructure.metrics.CoreMetricsBody)m.invoke(service)).render();
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError("cannot render CoreClusteredService.metricsBody()", e);
        }
    }

    /** {@code /ready} as the node endpoint computes it. */
    public static boolean ready(final CoreClusteredService service) {
        return ((NodeReadiness)field(service, "readiness")).ready();
    }

    /** The readiness the image producer reads: the verdict of the last poll outside a snapshot. */
    public static boolean readyForAnImage(final CoreClusteredService service) {
        return ready(service) && (Boolean)field(service, "readyOutsideSnapshot");
    }

    /** The service's {@code isLeader} flag (set from the role in {@code onStart} and {@code onRoleChange}). */
    public static boolean isLeader(final CoreClusteredService service) {
        return (Boolean)field(service, "isLeader");
    }

    public static String readiness(final CoreClusteredService service) {
        return ((NodeReadiness)field(service, "readiness")).describe();
    }

    /** The service's current leadership term id ({@code -1} until a term event, ACS:132). */
    public static long leadershipTermId(final CoreClusteredService service) {
        return (Long)field(service, "leadershipTermId");
    }

    /** The id the service's last sweep arm passed to {@code scheduleTimer} ({@code -1} before any arm; D5). */
    public static long lastArmedSweepTimerId(final CoreClusteredService service) {
        return (Long)field(service, "lastArmedSweepTimerId");
    }

    /** The sweep id this service's current term must arm ({@code SWEEP_TIMER_BASE + term * stride}). */
    public static long expectedSweepTimerId(final CoreClusteredService service) {
        return CoreClusteredService.SWEEP_TIMER_BASE
                + Math.max(0L, leadershipTermId(service)) * CoreClusteredService.TIMER_ID_TERM_STRIDE;
    }

    /** Replaces the halt seam so a refusal is recorded instead of killing the surefire fork. */
    /** MONEY_JOURNAL_ACCEPT_HOLE for the member's next start; null: not set. */
    public static void acceptMoneyJournalHole(final CoreClusteredService service, final String value) {
        service.acceptMoneyJournalHole(MoneyJournalRestoreRule.parseAccepted(value));
    }

    /** What {@code archiveDir} says about journals that were cut, as the archive boot hands it to the service. */
    public static void journalCuts(final CoreClusteredService service, final java.io.File archiveDir) {
        service.journalCut(new JournalCut(archiveDir));
    }

    /** The rule of a member that writes no journal: it accepts every state. */
    static JournalBeyondLogRule noJournals() {
        return new JournalBeyondLogRule(org.agrona.concurrent.SystemNanoClock.INSTANCE,
                com.openexchange.cluster.journal.TailReadBudget.unbounded(), 0, new java.io.File("."), false, false);
    }

    /** The negative control of the comparison of the journals with a state above the member's own log. */
    public static void journalsBeyondLogAccepted(final boolean accepted) {
        JournalBeyondLogRule.off = accepted;
    }

    /** {@code core_money_journal_hole_records}. */
    public static long moneyJournalHoleRecords(final CoreClusteredService service) {
        return (long)field(service, "moneyJournalHoleRecords");
    }

    public static void swapFailFastIncompatible(final CoreClusteredService service, final Runnable failFast) {
        service.failFastIncompatible = failFast;
    }

    /** What brings the archive's catalog to the disk at the end of the start; null: the product's own way. */
    public static void catalogForce(final CoreClusteredService service, final java.util.concurrent.Callable<Void> force) {
        service.catalogForce = force;
    }

    /** The member's start waits for its journals' recordings. */
    public static boolean awaitingJournals(final CoreClusteredService service) {
        return (boolean)field(service, "awaitingJournals");
    }

    /** The service's own Aeron client is open. */
    public static boolean clientOpen(final CoreClusteredService service) {
        final io.aeron.cluster.service.Cluster cluster = (io.aeron.cluster.service.Cluster)field(service, "cluster");
        return cluster != null && !cluster.aeron().isClosed();
    }

    /** What this member runs that can bring an image, write one, or cut its log or its journals. */
    public static java.util.Set<String> movers(final CoreClusteredService service) {
        final java.util.Set<String> running = new java.util.TreeSet<>();
        for (final String name : new String[] {"logPruner", "shadowHousekeeping", "journalRetention"}) {
            if (field(service, name) != null) {
                running.add(name);
            }
        }
        if (producerArmed(service)) {
            running.add("producer");
        }
        if (puller(service) != null) {
            running.add("puller");
        }
        return running;
    }

    /** {@link JournalBeyondLogRule} asked about a state of this member, with {@code clusterDir}'s own say on the log. */
    public static String beyondLog(final io.aeron.archive.client.AeronArchive archive, final java.io.File clusterDir,
                                   final long statePosition, final long journalSeq, final long genesisId) {
        return new JournalBeyondLogRule(org.agrona.concurrent.SystemNanoClock.INSTANCE,
                com.openexchange.cluster.journal.TailReadBudget.unbounded(),
                java.util.concurrent.TimeUnit.SECONDS.toNanos(20), clusterDir, true, false)
                .refusal(archive, statePosition, journalSeq, 0, genesisId, "test");
    }

    public static void swapFailFast(final CoreClusteredService service, final Runnable failFast) {
        service.failFast = failFast;
    }

    // ------------------------------------------------------------------------------------------

    private static SnapshotModeCounters counters(final CoreClusteredService service) {
        return (SnapshotModeCounters)field(service, "snapshotModeCounters");
    }

    /** An counter by its metric name ({@code core_restore_path}, {@code core_virtual_genesis_total}, ...). */
    public static long rcs(final CoreClusteredService service, final String metricName) {
        for (final SnapshotModeCounters.C c : SnapshotModeCounters.C.values()) {
            if (c.metricName("core").equals(metricName)) {
                return counters(service).get(c);
            }
        }
        throw new IllegalArgumentException("no snapshot-mode counter " + metricName);
    }

    /** {@code core_restore_candidates_refused_total{reason}}. */
    public static long refused(final CoreClusteredService service, final String reason) {
        return counters(service).refused(SnapshotModeCounters.Refusal.valueOf(reason));
    }

    /** {@code core_restore_conflict_total{EQUAL|SKIP|TAIL}}. */
    public static long conflicts(final CoreClusteredService service, final String at) {
        return counters(service).conflicts(SnapshotModeCounters.ConflictAt.valueOf(at));
    }

    public static boolean skipWindowActive(final CoreClusteredService service) {
        return service.skipWindowActive();
    }

    /**
     * Switches the named negative-control seams of {@code ShadowFaults} on (field names, e.g.
     * {@code tailIterationOff}); called before the container starts, so the next {@code onStart} sees them.
     */
    public static void faults(final CoreClusteredService service, final String... names) {
        final ShadowFaults f = ShadowFaults.testing();
        for (final String name : names) {
            try {
                final Field flag = ShadowFaults.class.getDeclaredField(name);
                flag.setAccessible(true);
                flag.setBoolean(f, true);
            } catch (final ReflectiveOperationException e) {
                throw new AssertionError("no fault seam " + name, e);
            }
        }
        service.shadowFaults = f;
    }

    /** 11.6 runtime second net: the pruner gets this watermark instead of the ShadowFloor. */
    /**
     * This member's off-box retention mode at its next start, instead of the process setting, with the test
     * settings' alarm bounds ({@code RETENTION_OFFBOX_ALARM_BYTES}, {@code RETENTION_OFFBOX_STALE_MS}).
     */
    public static void offBoxMode(final CoreClusteredService service,
                                  final com.openexchange.cluster.OffBoxWatermark.Mode mode) {
        offBoxMode(service, mode,
                Long.parseLong(com.openexchange.core.KitTestSettings.MEMBER.get("RETENTION_OFFBOX_MAX_HOLD_BYTES")));
    }

    /** As above, with this limit of the hold. */
    public static void offBoxMode(final CoreClusteredService service,
                                  final com.openexchange.cluster.OffBoxWatermark.Mode mode, final long maxHoldBytes) {
        service.offBoxOverride = new CoreClusteredService.OffBoxOverride(mode,
                Long.parseLong(com.openexchange.core.KitTestSettings.MEMBER.get("RETENTION_OFFBOX_ALARM_BYTES")),
                Long.parseLong(com.openexchange.core.KitTestSettings.MEMBER.get("RETENTION_OFFBOX_STALE_MS")), maxHoldBytes);
    }

    /** The off-box watermark wired into this member's pruner; null while the pruner is not started. */
    public static com.openexchange.cluster.OffBoxWatermark offBox(final CoreClusteredService service) {
        final com.openexchange.cluster.SnapshotLogPruner p =
                (com.openexchange.cluster.SnapshotLogPruner)field(service, "logPruner");
        return p == null ? null : p.offBoxWatermark();
    }

    /** The whole {@code /metrics} body of this member, engine gauges included, as the node endpoint renders it. */
    public static String metricsText(final CoreClusteredService service) {
        try {
            final java.lang.reflect.Method m = CoreClusteredService.class.getDeclaredMethod("metricsBody");
            m.setAccessible(true);
            return ((com.openexchange.core.infrastructure.metrics.CoreMetricsBody)m.invoke(service)).render();
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError("cannot render CoreClusteredService.metricsBody", e);
        }
    }

    /** The pruner's last error text, or null. */
    public static String prunerLastError(final CoreClusteredService service) {
        final com.openexchange.cluster.SnapshotLogPruner p =
                (com.openexchange.cluster.SnapshotLogPruner)field(service, "logPruner");
        return p == null ? null : p.lastError();
    }

    /** The purge passes this member's pruner has completed since it started. */
    public static long prunerPasses(final CoreClusteredService service) {
        return ((com.openexchange.cluster.SnapshotLogPruner)field(service, "logPruner")).prunesRun();
    }

    public static void prunerWatermarkOverride(final CoreClusteredService service,
                                               final java.util.function.LongSupplier watermark) {
        service.prunerWatermarkOverride = watermark;
    }

    /** The engine's replicated money-journal seq ({@code CoreShadowIdentity.journalSeq}; read at rest only). */
    public static long journalSeq(final CoreClusteredService service) {
        return new CoreShadowIdentity(service.engine()).journalSeq();
    }

    /** D4: whether this node's housekeeping currently holds its archive's one purge owner ({@code ShadowRetention}). */
    public static boolean ownsPurge(final CoreClusteredService service) {
        final MemberShadowHousekeeping hk = (MemberShadowHousekeeping)field(service, "shadowHousekeeping");
        return hk != null && MemberProbe.ownsRetention(hk);
    }

    /**
     * 11.2 egress oracle: from now on every frame this member's publisher emits (before the leader gate) is
     * copied into the returned list, with its channel and routing; {@link #untapEgress} stops it.
     */
    public static java.util.List<String> tapEgress(final CoreClusteredService service) {
        final java.util.List<String> frames = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        service.egressTap = (buffer, offset, length, channel, routing) -> {
            final byte[] b = new byte[length];
            buffer.getBytes(offset, b, 0, length);
            frames.add(channel + "/" + routing + "/" + java.util.HexFormat.of().formatHex(b));
        };
        return frames;
    }

    public static void untapEgress(final CoreClusteredService service) {
        service.egressTap = null;
    }

    /** The node's {@code ShadowFloor} (the pruner's watermark), or null when the floor is not wired. */
    public static com.openexchange.cluster.shadow.ShadowFloor shadowFloor(final CoreClusteredService service) {
        final MemberShadowHousekeeping hk = (MemberShadowHousekeeping)field(service, "shadowHousekeeping");
        return hk == null ? null : hk.floor();
    }

    /**
     * The floor's table over the member's latest scan, for a thread that is not the pruner. {@code ShadowFloor.evaluate()}
     * reads the newest snapshot's kind through the member's archive client, which has no lock and belongs to the pruner
     * thread: a second caller can lose its response and block for the client's message timeout. This reads only what the
     * pruner published: the kind it cached for {@code serviceRecordingId}, UNKNOWN until it has read that recording.
     *
     * @param latestSnapshotPosition the member's newest valid snapshot
     * @param serviceRecordingId     that snapshot's service recording
     */
    public static com.openexchange.cluster.shadow.ShadowFloor.Evaluation shadowFloorEvaluation(
            final CoreClusteredService service, final long latestSnapshotPosition, final long serviceRecordingId) {
        final MemberShadowHousekeeping hk = (MemberShadowHousekeeping)field(service, "shadowHousekeeping");
        final boolean read = (long)field(MemberShadowHousekeeping.class, hk, "peekedRecordingId")
                == serviceRecordingId;
        final var kind = read ? (com.openexchange.cluster.shadow.ShadowFloor.NewestImage)field(
                MemberShadowHousekeeping.class, hk, "peekedKind")
                : com.openexchange.cluster.shadow.ShadowFloor.NewestImage.UNKNOWN;
        return hk.floor().evaluate(latestSnapshotPosition, kind, hk.floor().scan());
    }

    /** A shadow puller counter by its metric name: the running puller's plus the startup pull's. */
    public static long pull(final CoreClusteredService service, final String metricName) {
        for (final com.openexchange.cluster.shadow.ShadowPuller.Counter c
                : com.openexchange.cluster.shadow.ShadowPuller.Counter.values()) {
            if (c.metricName().equals(metricName)) {
                return service.pullCounter(c);
            }
        }
        throw new IllegalArgumentException("no puller counter " + metricName);
    }

    /** {@code shadow_pull_refused_total{reason}}. */
    public static long pullRefused(final CoreClusteredService service, final String reason) {
        return service.pullRefused(reason);
    }

    /** The node's running shadow puller, null before the ADOPT, without sources or without a floor. */
    public static com.openexchange.cluster.shadow.ShadowPuller puller(final CoreClusteredService service) {
        final MemberShadowHousekeeping hk = (MemberShadowHousekeeping)field(service, "shadowHousekeeping");
        return hk == null ? null : hk.puller();
    }

    /** Which copies this node counts as straight from their producer's own archive. */
    public static com.openexchange.cluster.shadow.ShadowOrigins shadowOrigins(final CoreClusteredService service) {
        return ((MemberShadowHousekeeping)field(service, "shadowHousekeeping")).origins();
    }

    /** A floor, retention or housekeeping counter by its metric name; -1 while the floor is not wired. */
    public static long housekeeping(final CoreClusteredService service, final String metricName) {
        final MemberShadowHousekeeping hk = (MemberShadowHousekeeping)field(service, "shadowHousekeeping");
        for (final com.openexchange.cluster.shadow.ShadowHousekeeping.Counter c
                : com.openexchange.cluster.shadow.ShadowHousekeeping.Counter.values()) {
            if (c.metricName().equals(metricName)) {
                return hk == null ? -1 : hk.counters().get(c);
            }
        }
        throw new IllegalArgumentException("no housekeeping counter " + metricName);
    }

    /** The leader gate's negative control: the puller sees a role that never reads LEADER. */
    public static void pullLeaderGateOff(final CoreClusteredService service) {
        System.err.println("[SHADOW-PULL] NC: the leader gate reads a role that is never LEADER (test only)");
        service.pullLeaderGateOff = true;
    }

    /** Purge passes the node's {@code SnapshotLogPruner} ran (-1 when there is no pruner). */
    public static long prunesRun(final CoreClusteredService service) {
        final com.openexchange.cluster.SnapshotLogPruner p =
                (com.openexchange.cluster.SnapshotLogPruner)field(service, "logPruner");
        return p == null ? -1 : p.prunesRun();
    }

    /** {@code {termId, base, recordingId, nextBase}} of every valid term entry, as the restore reads them (6.1). */
    public static java.util.List<long[]> restoreTerms(final java.io.File clusterDir) {
        return MemberProbe.terms(clusterDir);
    }

    /** The 6.4 single-recording precondition over the term entries of {@code clusterDir}: null or the refusal text. */
    public static String singleRecording(final java.io.File clusterDir, final long lo, final long hi) {
        return MemberProbe.singleRecording(clusterDir, lo, hi);
    }

    /** The 7.1 precondition over {@code clusterDir}'s term entries and a log start: null or why not. */
    public static String virtualGenesisPrecondition(final java.io.File clusterDir, final long logStart, final long pCm) {
        return MemberProbe.virtualGenesisPrecondition(clusterDir, logStart, pCm);
    }

    // ------------------------------------------------------------------------------------------

    /** Config-status values this member handed to its writer (-1 when it has no writer). */
    public static long configStatusSubmitted(final CoreClusteredService service) {
        final com.openexchange.core.infrastructure.status.ConfigStatusWriter w = service.configStatusWriter();
        return w == null ? -1L : w.submitted();
    }

    /** Whether this member's config-status writer has nothing waiting or being written. */
    public static boolean configStatusIdle(final CoreClusteredService service) {
        final com.openexchange.core.infrastructure.status.ConfigStatusWriter w = service.configStatusWriter();
        return w != null && w.idle();
    }

    /** Whether the replicated money-journal switch is on in this member's engine. */
    public static boolean journalEnabled(final CoreClusteredService service) {
        return service.engine().isMoneyJournalEnabled();
    }

    /** Whether the service's money journal writer has connected to the archive (false when no journal is set). */
    public static boolean moneyJournalWriterConnected(final CoreClusteredService service) {
        return service.engine().moneyJournal() instanceof com.openexchange.core.infrastructure.journal.MoneyJournal journal
                && journal.writerConnected();
    }

    /** Claims a record in the service's money journal ring that is never committed; call it on the service thread. */
    static int claimMoneyJournalRecord(final CoreClusteredService service) {
        final int index = ((com.openexchange.core.infrastructure.journal.MoneyJournal)service.engine().moneyJournal())
                .ringBuffer().tryClaim(1, Long.BYTES);
        if (index < 0) {
            throw new IllegalStateException("no room in the money journal ring: " + index);
        }
        return index;
    }

    /**
     * {@code ShadowFaults.afterTailFrames(n, hook)}: the next {@code onStart}'s tail
     * runs {@code hook} on the service thread after its {@code n}-th applied frame.
     */
    public static void afterTailFrames(final CoreClusteredService service, final long n, final Runnable hook) {
        service.shadowFaults = ShadowFaults.afterTailFrames(n, hook);
    }

    /** Sessions with an egress queue on this service ({@code egressBySessionId.size()}). */
    public static int egressQueues(final CoreClusteredService service) {
        final Object map = field(service, "egressBySessionId");
        return ((org.agrona.collections.Long2ObjectHashMap<?>)map).size();
    }

    /** 11.13 Q9 drill: {@code hook} runs on the service thread right after each {@code onTakeSnapshot} returns. */
    public static void afterTakeSnapshot(final CoreClusteredService service, final Runnable hook) {
        final ShadowFaults f = service.shadowFaults == ShadowFaults.NONE
                ? ShadowFaults.testing() : service.shadowFaults;
        f.afterTakeSnapshot = hook;
        service.shadowFaults = f;
    }

    /** 11.2 100k leg: {@code observer} sees every applied tail frame (the egress-queue and heap sampler). */
    public static void tailObserver(final CoreClusteredService service, final java.util.function.LongConsumer observer) {
        final ShadowFaults f = service.shadowFaults == ShadowFaults.NONE
                ? ShadowFaults.testing() : service.shadowFaults;
        f.tailFrameObserver = observer;
        service.shadowFaults = f;
    }

    /** The node's snapshot cadence (the standby counters and the byte baseline). */
    public static com.openexchange.cluster.SnapshotCadence cadence(final CoreClusteredService service) {
        return (com.openexchange.cluster.SnapshotCadence)field(service, "snapshotCadence");
    }

    /** {@code core_backup_queries_denied_total} of this node (0 without ClusterConfig's table). */
    public static long backupQueriesDenied(final CoreClusteredService service) {
        final Object table = field(service, "sessionAuthorisation");
        return table == null ? 0 : ((com.openexchange.cluster.auth.ClassAuthorisationService)table)
                .deniedCount(com.openexchange.cluster.auth.ClassAuthorisationService.BACKUP_QUERY);
    }

    // ------------------------------------------------------------------------------------------------ follower producer

    private static MemberShadowProducer producer(final CoreClusteredService service) {
        return (MemberShadowProducer)field(service, "shadowProducer");
    }

    /** {@code shadow_producer_skipped_total{reason}} by its label ({@code leader_unknown}, {@code capacity}, ...). */
    public static long producerSkipped(final CoreClusteredService service, final String label) {
        for (final MemberShadowProducer.Skip s : MemberShadowProducer.Skip.values()) {
            if (s.label().equals(label)) {
                return MemberProbe.skipped(producer(service), s);
            }
        }
        throw new IllegalArgumentException("no producer skip reason " + label);
    }

    /** {@code shadow_producer_written_total}. */
    public static long producerWritten(final CoreClusteredService service) {
        return MemberProbe.written(producer(service));
    }

    /** {@code shadow_producer_serialize_total}. */
    public static long producerSerialized(final CoreClusteredService service) {
        return MemberProbe.serialized(producer(service));
    }

    /** Serializes that ran at callback depth 0 (outside {@code onTakeSnapshot}); 0 in production. */
    public static long producerSerializedOutsideCallback(final CoreClusteredService service) {
        return MemberProbe.serializedOutsideCallback(producer(service));
    }

    /** {@code shadow_producer_designated}: 1, 0 or -1 (leader unknown). */
    public static int producerDesignated(final CoreClusteredService service) {
        return MemberProbe.designated(producer(service));
    }

    /** {@code shadow_producer_aborted_leader_total}. */
    public static long producerAbortedLeader(final CoreClusteredService service) {
        return MemberProbe.abortedLeader(producer(service));
    }

    /** The last abort latency (role change to the writer's ABORTED result), ns; -1 none. */
    public static long producerAbortLatencyNs(final CoreClusteredService service) {
        return MemberProbe.abortLatencyNsLast(producer(service));
    }

    /** {@code shadow_producer_deferred_window_total}. */
    public static long producerDeferredWindow(final CoreClusteredService service) {
        return MemberProbe.deferredWindow(producer(service));
    }

    /** The guard's {@code W}: the log receiver window the producer read from the log channel URI. */
    public static long producerWindow(final CoreClusteredService service) {
        return MemberProbe.receiverWindow(producer(service));
    }

    /**
     * The window budget leg as the producer would decide it now, read on the service thread that samples the rate: null
     * when it lets a shadow pass, else the guard's own numbers.
     */
    public static String producerWindowDefers(final CoreClusteredService service) {
        return onServiceThread(service, () -> {
            final com.openexchange.cluster.shadow.ProducerWindowGuard guard =
                    (com.openexchange.cluster.shadow.ProducerWindowGuard)field(MemberShadowProducer.class,
                            producer(service), "guard");
            final long nowNs = System.nanoTime();
            final MemberShadowHousekeeping hk = (MemberShadowHousekeeping)field(service, "shadowHousekeeping");
            if (guard == null || MemberProbe.writer(hk) == null) {
                return null;
            }
            final long serializeNs = guard.serializeNs(MemberProbe.payloadCapacity(hk));
            return com.openexchange.cluster.shadow.ProducerWindowGuard.defer(guard.rateBytesPerSecond(nowNs),
                    serializeNs, guard.windowBytes(), guard.budgetPct())
                    ? guard.describe(nowNs, serializeNs, guard.budgetPct()) : null;
        }, 10_000);
    }

    /** {@code shadow_producer_skipped_total} of every reason. */
    public static java.util.Map<String, Long> producerSkips(final CoreClusteredService service) {
        final java.util.Map<String, Long> out = new java.util.LinkedHashMap<>();
        for (final MemberShadowProducer.Skip s : MemberShadowProducer.Skip.values()) {
            out.put(s.label(), MemberProbe.skipped(producer(service), s));
        }
        return out;
    }

    /** The log term event's leader as this process saw it: {@code {term, id}}, {@code {-1, -1}} before any frame. */
    public static long[] logTermLeader(final CoreClusteredService service) {
        return MemberProbe.logTermLeader(producer(service));
    }

    /** The kit writer's {@code shadow_write_total{kind}} on this node. */
    public static long shadowWriteTotal(final CoreClusteredService service,
                                        final com.openexchange.cluster.shadow.ShadowKind kind) {
        return ((com.openexchange.cluster.shadow.ShadowCounters)field(service, "shadowCounters")).writeTotal(kind);
    }

    /** A kit shadow counter of this node. */
    public static long shadowCounter(final CoreClusteredService service,
                                     final com.openexchange.cluster.shadow.ShadowCounters.Counter c) {
        return ((com.openexchange.cluster.shadow.ShadowCounters)field(service, "shadowCounters")).get(c);
    }

    /** {@code shadow_floor_witness_missing{kind}}. */
    public static int witnessMissing(final CoreClusteredService service,
                                     final com.openexchange.cluster.shadow.ProducerKind kind) {
        final MemberShadowHousekeeping hk = (MemberShadowHousekeeping)field(service, "shadowHousekeeping");
        return hk == null ? 0 : hk.witnessMissing(kind);
    }

    /** Whether the member's writer is armed. */
    public static boolean producerArmed(final CoreClusteredService service) {
        final MemberShadowHousekeeping hk = (MemberShadowHousekeeping)field(service, "shadowHousekeeping");
        return hk != null && MemberProbe.armed(hk);
    }

    /** {@code applicationCallbackFailed}: a callback threw on this node. */
    public static boolean applicationCallbackFailed(final CoreClusteredService service) {
        return (Boolean)field(service, "applicationCallbackFailed");
    }

    /**
     * Sets one producer seam of the service's faults before its launch ({@code ShadowFaults} field name; a
     * boolean, int or long value). The production instance is never modified: a fresh one is installed first.
     */
    public static void producerFault(final CoreClusteredService service, final String name, final Object value) {
        if (service.shadowFaults == ShadowFaults.NONE) {
            service.shadowFaults = ShadowFaults.testing();
        }
        try {
            final Field f = ShadowFaults.class.getDeclaredField(name);
            f.setAccessible(true);
            f.set(service.shadowFaults, value);
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError("no fault seam " + name, e);
        }
        System.err.println("[SHADOW-PRODUCER] NC: seam " + name + "=" + value + " (test only)");
    }

    /** The member's shadow writer has a write in flight. */
    public static boolean shadowWriteInFlight(final CoreClusteredService service) {
        return MemberProbe.writeInFlight((MemberShadowHousekeeping)field(service, "shadowHousekeeping"));
    }

    /** Aborts the shadow write in flight, as a role change to LEADER does. */
    public static void abortShadowWrite(final CoreClusteredService service) {
        MemberProbe.writer((MemberShadowHousekeeping)field(service, "shadowHousekeeping")).requestAbort();
    }

    /** Asks the member's archive to end the shadow writer's control session, as the archive does to an unread one. */
    public static void endWriterArchiveSession(final CoreClusteredService service) {
        final io.aeron.archive.client.AeronArchive archive = MemberProbe.writer(
                (MemberShadowHousekeeping)field(service, "shadowHousekeeping")).archive();
        if (!archive.archiveProxy().closeSession(archive.controlSessionId())) {
            throw new AssertionError("the archive took no close request");
        }
    }

    /** A writer that holds every chunk offer for {@code holdMs} (a slow write the role tests abort). */
    public static void slowWriter(final CoreClusteredService service, final long holdMs) {
        producerFault(service, "writerFactory", (MemberShadowHousekeeping.WriterFactory)(aeron, archive, producer,
                selfCheck, term, clock, c, o, r, seq, pos, counters) ->
                com.openexchange.cluster.shadow.SlowShadowWriters.slow(aeron, archive, producer, selfCheck, term, clock,
                        c, o, r, seq, pos, counters, holdMs));
    }

    /** The probe the node endpoint serves (readiness with the order journal's alarm and detail line). */
    public static com.openexchange.cluster.NodeReadiness.Probe probe(final CoreClusteredService service) {
        return service.probe();
    }

    /** Test seam: the restore-side order-journal hole is not declared (the detection's negative control). */
    public static void orderJournalDetectionOff(final boolean off) {
        OrderJournalRestoreRule.detectionOff = off;
    }

    /** Test seam: a snapshot does not wait for the journals (a negative control, and the way to a hole to restore on). */
    public static void snapshotIgnoresJournals(final boolean ignores) {
        CoreClusteredService.ncSnapshotIgnoresJournals = ignores;
    }
}
