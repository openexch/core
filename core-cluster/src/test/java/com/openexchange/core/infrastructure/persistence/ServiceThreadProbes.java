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
 */
public final class ServiceThreadProbes implements ClusteredService {

    private static final Map<CoreClusteredService, ServiceThreadProbes> BY_SERVICE = new ConcurrentHashMap<>();

    private final CoreClusteredService delegate;
    private final Queue<Runnable> tasks = new ConcurrentLinkedQueue<>();
    private int depth;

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
    }

    @Override
    public void onSessionClose(final ClientSession session, final long timestamp, final CloseReason closeReason) {
        depth++;
        try {
            delegate.onSessionClose(session, timestamp, closeReason);
        } finally {
            depth--;
        }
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
    }

    @Override
    public void onTimerEvent(final long correlationId, final long timestamp) {
        depth++;
        try {
            delegate.onTimerEvent(correlationId, timestamp);
        } finally {
            depth--;
        }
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
        } finally {
            depth--;
        }
    }
}
