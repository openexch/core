// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import io.aeron.ExclusivePublication;
import io.aeron.Image;
import io.aeron.cluster.codecs.CloseReason;
import io.aeron.cluster.service.ClientSession;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusteredService;
import io.aeron.logbuffer.Header;
import org.agrona.DirectBuffer;

import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;

/**
 * Test only: the service a rig hands to its member's container in place of the {@link CoreClusteredService}, delegating
 * every callback, so a test can run a task on that member's service thread between applies. The engine is
 * single-threaded state: its ordered traversals share scratch lists and cached map iterators, and the order event ring
 * allocates a chunk on first touch, so an image encoded from a test thread can write into the live engine.
 *
 * <p>Tasks run from {@link #doBackgroundWork} only while no callback is in progress (Aeron re-enters it from the idle
 * strategy inside a callback): an image is never encoded between a frame's first and last mutation.</p>
 *
 * <p>An armed capture ({@link #arm}) encodes the image right after the first log frame callback at or after a chosen
 * log position: on a log that never rests (the leader's sweep timer every 100 ms) it is how two members are read at
 * the same position.</p>
 */
public final class ServiceThreadProbes implements ClusteredService {

    private static final Map<CoreClusteredService, ServiceThreadProbes> BY_SERVICE = new ConcurrentHashMap<>();

    private final CoreClusteredService delegate;
    private final Queue<Runnable> tasks = new ConcurrentLinkedQueue<>();
    private final java.util.concurrent.atomic.AtomicReference<Capture> armed =
            new java.util.concurrent.atomic.AtomicReference<>();
    private Cluster cluster;
    private int depth;
    /** Every SessionClose this service applied, {@code <session id>@<log position>}, in log order. */
    private final java.util.List<String> closes = new java.util.concurrent.CopyOnWriteArrayList<>();

    /** A member's log position and its snapshot image, both read in one service-thread step. */
    public record At(long position, byte[] image) {
    }

    /** An armed capture: the image at the first log frame callback whose frame end is at or after {@code from}. */
    public record Armed(long from, java.util.concurrent.CompletableFuture<At> result) {
    }

    private record Capture(long from, java.util.concurrent.CompletableFuture<At> result) {
    }

    private ServiceThreadProbes(final CoreClusteredService delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    /** The wrapper to launch the member's container with; registers {@code service} for {@link #run}. */
    public static ClusteredService wrap(final CoreClusteredService service) {
        final ServiceThreadProbes probes = new ServiceThreadProbes(service);
        BY_SERVICE.put(service, probes);
        return probes;
    }

    /** Forget {@code service} (its container is closed). */
    public static void forget(final CoreClusteredService service) {
        BY_SERVICE.remove(service);
    }

    /**
     * {@code task}'s value, computed on {@code service}'s thread between callbacks. Throws when the service was not
     * launched through {@link #wrap}, or its thread did not run the task within {@code timeoutMs} (a member that is
     * not cycling).
     */
    static <T> T run(final CoreClusteredService service, final java.util.concurrent.Callable<T> task,
                     final long timeoutMs) {
        final ServiceThreadProbes probes = BY_SERVICE.get(service);
        if (probes == null) {
            throw new IllegalStateException("the service was not launched through ServiceThreadProbes.wrap: no service"
                    + " thread to run on");
        }
        final java.util.concurrent.FutureTask<T> future = new java.util.concurrent.FutureTask<>(task);
        probes.tasks.add(future);
        try {
            return future.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (final java.util.concurrent.TimeoutException notRun) {
            probes.tasks.remove(future);
            throw new IllegalStateException("the service thread did not run the probe within " + timeoutMs + " ms");
        } catch (final java.util.concurrent.ExecutionException failed) {
            final Throwable cause = failed.getCause();
            throw cause instanceof RuntimeException ? (RuntimeException)cause : new IllegalStateException(cause);
        } catch (final InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted awaiting the service-thread probe", interrupted);
        }
    }

    /** The member's log position (the frame end of the last log frame its service saw), read on its service thread. */
    static long logPosition(final CoreClusteredService service, final long timeoutMs) {
        final ServiceThreadProbes probes = probes(service);
        return run(service, probes::position, timeoutMs);
    }

    /** The member's log position and image, read together on its service thread between callbacks. */
    static At positionAndImage(final CoreClusteredService service, final long timeoutMs) {
        final ServiceThreadProbes probes = probes(service);
        return run(service, () -> new At(probes.position(), ServiceProbe.image(service)), timeoutMs);
    }

    /**
     * Arms a capture on the member's service thread: the image is encoded right after the first log frame callback
     * (session open, close or message, timer event) whose frame end is at or after
     * {@code from = max(atLeast, position + 1)}, {@code position} being the member's log position when the arm runs.
     * Every member applies the same log, so two members armed at the same {@code from} capture at the same frame.
     * Replaces any capture still armed on this member.
     */
    static Armed arm(final CoreClusteredService service, final long atLeast, final long timeoutMs) {
        final ServiceThreadProbes probes = probes(service);
        return run(service, () -> {
            final long from = Math.max(atLeast, probes.position() + 1);
            final Capture c = new Capture(from, new java.util.concurrent.CompletableFuture<>());
            final Capture before = probes.armed.getAndSet(c);
            if (before != null) {
                before.result.cancel(false);
            }
            return new Armed(from, c.result);
        }, timeoutMs);
    }

    /** Drops the member's armed capture, if any. */
    static void disarm(final CoreClusteredService service) {
        final ServiceThreadProbes probes = BY_SERVICE.get(service);
        if (probes != null) {
            final Capture c = probes.armed.getAndSet(null);
            if (c != null) {
                c.result.cancel(false);
            }
        }
    }

    /** The SessionClose entries {@code service} applied since it started, {@code <session id>@<log position>}. */
    public static java.util.List<String> sessionCloses(final CoreClusteredService service) {
        return java.util.List.copyOf(probes(service).closes);
    }

    private static ServiceThreadProbes probes(final CoreClusteredService service) {
        final ServiceThreadProbes probes = BY_SERVICE.get(service);
        if (probes == null) {
            throw new IllegalStateException("the service was not launched through ServiceThreadProbes.wrap: no service"
                    + " thread to run on");
        }
        return probes;
    }

    private long position() {
        if (cluster == null) {
            throw new IllegalStateException("the service has not started: no log position");
        }
        return cluster.logPosition();
    }

    /** After a log frame callback returned at depth 0: completes the armed capture once its frame is reached. */
    private void afterLogFrame() {
        if (depth != 0) {
            return;
        }
        final Capture c = armed.get();
        if (c == null) {
            return;
        }
        final long position = cluster.logPosition();
        if (position >= c.from && armed.compareAndSet(c, null)) {
            try {
                c.result.complete(new At(position, ServiceProbe.image(delegate)));
            } catch (final RuntimeException failed) {
                c.result.completeExceptionally(failed);
            }
        }
    }

    @Override
    public int doBackgroundWork(final long nowNs) {
        int work = 0;
        if (depth == 0) {
            for (Runnable task = tasks.poll(); task != null; task = tasks.poll()) {
                task.run(); // a FutureTask: a failing probe never throws into the service thread
                work++;
            }
        }
        return work + delegate.doBackgroundWork(nowNs);
    }

    @Override
    public void onStart(final Cluster cluster, final Image snapshotImage) {
        this.cluster = cluster;
        depth++;
        try {
            delegate.onStart(cluster, snapshotImage);
        } finally {
            depth--;
        }
    }

    @Override
    public void onSessionOpen(final ClientSession session, final long timestamp) {
        depth++;
        try {
            delegate.onSessionOpen(session, timestamp);
        } finally {
            depth--;
        }
        afterLogFrame();
    }

    @Override
    public void onSessionClose(final ClientSession session, final long timestamp, final CloseReason closeReason) {
        depth++;
        try {
            delegate.onSessionClose(session, timestamp, closeReason);
            closes.add(session.id() + "@" + cluster.logPosition());
        } finally {
            depth--;
        }
        afterLogFrame();
    }

    @Override
    public void onSessionMessage(final ClientSession session, final long timestamp, final DirectBuffer buffer,
                                 final int offset, final int length, final Header header) {
        depth++;
        try {
            delegate.onSessionMessage(session, timestamp, buffer, offset, length, header);
        } finally {
            depth--;
        }
        afterLogFrame();
    }

    @Override
    public void onTimerEvent(final long correlationId, final long timestamp) {
        depth++;
        try {
            delegate.onTimerEvent(correlationId, timestamp);
        } finally {
            depth--;
        }
        afterLogFrame();
    }

    @Override
    public void onTakeSnapshot(final ExclusivePublication snapshotPublication) {
        depth++;
        try {
            delegate.onTakeSnapshot(snapshotPublication);
        } finally {
            depth--;
        }
    }

    @Override
    public void onRoleChange(final Cluster.Role newRole) {
        depth++;
        try {
            delegate.onRoleChange(newRole);
        } finally {
            depth--;
        }
    }

    @Override
    public void onTerminate(final Cluster cluster) {
        depth++;
        try {
            delegate.onTerminate(cluster);
        } finally {
            depth--;
        }
    }

    @Override
    public void onNewLeadershipTermEvent(final long leadershipTermId, final long logPosition, final long timestamp,
                                         final long termBaseLogPosition, final int leaderMemberId,
                                         final int logSessionId, final TimeUnit timeUnit, final int appVersion) {
        depth++;
        try {
            delegate.onNewLeadershipTermEvent(leadershipTermId, logPosition, timestamp, termBaseLogPosition,
                    leaderMemberId, logSessionId, timeUnit, appVersion);
            term = new Term(leadershipTermId, leaderMemberId, System.nanoTime(), delegate.sweepTimerFires());
        } finally {
            depth--;
        }
    }

    /** The last term event a service applied: when, and how often its sweep timer had fired until then. */
    public record Term(long id, int leaderMemberId, long appliedAtNs, long sweepFires) {
    }

    private volatile Term term;

    /** The last term {@code service} applied, or null. */
    public static Term lastTerm(final CoreClusteredService service) {
        final ServiceThreadProbes probes = BY_SERVICE.get(service);
        return probes == null ? null : probes.term;
    }
}
