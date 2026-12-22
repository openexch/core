// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

/**
 * And the 11.13 Q9 child leg: the {@code ShadowRestore.Faults} seams installed INSIDE a child engine JVM (the
 * production {@code Main} on an external media driver). The external-driver test calls these through JDWP at the
 * service's {@code onStart} breakpoint (the child's own service instance; the production entry point offers no other
 * handle). Test scope only; the production {@code Faults.NONE} is never touched.
 */
public final class ChildFaults {

    /** The journal writer agent's thread name ({@code MoneyJournalWriterAgent.roleName()}). */
    static final String WRITER_THREAD = "money-journal-writer";

    private ChildFaults() {
    }

    /**
     * Stands the child in for a jar whose highest supported money-schema version is {@code version}: its demuxer's
     * range and its config machine's node-local check, installed before the restore and the log replay.
     */
    public static void wireJar(final Object service, final long version) {
        CoreSbeDemuxerAccess.standInForJar((CoreClusteredService)service, (int)version);
        System.out.println("[restore-child] stands in for a money-schema " + version + " jar");
    }

    /**
     * Q9 drill (D6): {@code Runtime.halt(exitCode)} right after {@code onTakeSnapshot} returns, so Aeron's
     * own {@code awaitRecordingComplete} and the service ack to the consensus module never run (the window M Q9 is
     * about). A snapshot taken before this node is the leader (a replayed action during recovery) is let through, so
     * only the drill's own snapshot, requested on the live leader, halts.
     */
    public static void haltAfterTakeSnapshot(final Object service, final long exitCode) {
        final CoreClusteredService s = (CoreClusteredService)service;
        ServiceProbe.afterTakeSnapshot(s, () -> {
            if (!ServiceProbe.isLeader(s)) {
                System.out.println("[restore-child] onTakeSnapshot returned before this node led (recovery): not halting");
                return;
            }
            System.out.println("[restore-child] halting right after onTakeSnapshot returned (exit " + exitCode + ")");
            System.out.flush();
            Runtime.getRuntime().halt((int)exitCode);
        });
        System.out.println("[restore-child] installed Faults.afterTakeSnapshot(halt " + exitCode + ")");
    }

    /** Review F8: the tail pauses after {@code n} applied frames, forever (the driver is killed during the pause). */
    public static void pauseTailAfter(final Object service, final long n) {
        ServiceProbe.afterTailFrames((CoreClusteredService)service, n, () -> {
            System.out.println("[restore-child] tail paused after " + n + " frame(s) (Faults.afterTailFrames)");
            while (true) {
                try {
                    Thread.sleep(1_000);
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        System.out.println("[restore-child] installed Faults.afterTailFrames(" + n + ", pause)");
    }

    /**
     * Review F3: after {@code n} applied tail frames the journal writer stands still, so the ring fills and the tail
     * must hit {@code SNAPSHOT_TAIL_REPLAY_TIMEOUT_MS}. The service thread, the ring's only producer, claims a record
     * and never commits it; the writer's agent runs on and reads nothing past it.
     */
    public static void holdJournalWriterAfter(final Object service, final long n) {
        final CoreClusteredService svc = (CoreClusteredService)service;
        onceTheWriterIsConnected(svc, n, () -> System.out.println("[restore-child] journal writer held, at ring index "
                + ServiceProbe.claimMoneyJournalRecord(svc)));
    }

    /**
     * After {@code n} applied tail frames the journal writer's thread ends: {@code AgentRunner} leaves its loop on an
     * interrupt while idle.
     */
    public static void endJournalWriterAfter(final Object service, final long n) {
        onceTheWriterIsConnected((CoreClusteredService)service, n, () -> {
            for (final Thread t : Thread.getAllStackTraces().keySet()) {
                if (WRITER_THREAD.equals(t.getName())) {
                    t.interrupt();
                    System.out.println("[restore-child] journal writer interrupted: " + t.getName());
                }
            }
        });
    }

    /**
     * Runs {@code fault} on the service thread after {@code n} applied tail frames, once the writer reports connected:
     * an interrupt that lands inside its archive connect ends the shared Aeron client conductor instead (the node then
     * exits on "media driver lost", a different path from the ones these faults exercise).
     */
    private static void onceTheWriterIsConnected(final CoreClusteredService svc, final long n, final Runnable fault) {
        ServiceProbe.afterTailFrames(svc, n, () -> {
            final long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(60);
            while (!ServiceProbe.moneyJournalWriterConnected(svc)) {
                if (System.nanoTime() > deadline) {
                    System.out.println("[restore-child] journal writer never connected within 60 s: no fault");
                    System.out.flush();
                    Runtime.getRuntime().halt(97);
                }
                java.util.concurrent.locks.LockSupport.parkNanos(1_000_000L);
            }
            System.out.println("[restore-child] journal writer connected after " + n + " tail frame(s)");
            fault.run();
        });
        System.out.println("[restore-child] installed Faults.afterTailFrames(" + n + ", journal writer)");
    }

    /**
     * The follower producer's writer holds the first payload chunk of every ALIGNED write for {@code holdMs} (the slow
     * writer of the in-process rows), so a driver kill lands inside a write.
     */
    public static void slowShadowWriter(final Object service, final long holdMs) {
        ServiceProbe.slowWriter((CoreClusteredService)service, holdMs);
        System.out.println("[restore-child] installed a slow shadow writer (" + holdMs + " ms hold)");
    }
}
