// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.archive;

import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import io.aeron.logbuffer.FragmentHandler;
import org.agrona.CloseHelper;
import org.agrona.ErrorHandler;
import org.agrona.concurrent.IdleStrategy;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * Parameterized attachment to an Aeron Archive that RECORDS a journal stream: discover the
 * recordings of a stream id, replay the stopped ones (older node incarnations) as far as they
 * count ({@link JournalRecordings}), then live-follow the active one (an unbounded archive replay
 * keeps streaming as the recording grows, which also works across hosts unchanged).
 *
 * Extracted verbatim from the settlement bridge's original JournalSource so the settlement
 * bridge (ME journal: control stream 4010, journal stream 4001) and the money projector
 * (core money journal: control stream 10, journal stream 4101) share ONE follow implementation
 * instead of copy-forking it. The only differences between the two are the connection
 * parameters passed at construction; the replay/liveness mechanics are identical.
 *
 * Deliberately epoch-scoped and disposable: any failure (source node dies, replay image
 * closes, purge race) is handled by the caller discarding this instance and building a new
 * one. The caller's dense-sequence dedupe makes re-reading from anywhere safe.
 *
 * Every instance, whoever uses it, runs one daemon thread ({@value #CONTROL_THREAD}) from its connection until
 * {@link #close()}: it reads the archive's messages once a second, so the archive keeps the session while the caller
 * is busy. The caller's calls and that thread share the archive client's lock.
 */
public final class ArchiveJournalSource implements AutoCloseable {

    /** Connection namespace: recording ids and byte positions are local to this archive. */
    public record SourceIdentity(String endpoint, int controlStreamId, int journalStreamId,
                                 String channelUri) { }

    /**
     * Catalog fields identifying a recording's publication history. Session id can change on
     * extension; that conservatively invalidates a memo. Stop timestamp/position are excluded:
     * an active recording keeps its incarnation when it stops. This is an operational identity,
     * not a content hash; restoring an exact catalog copy with edited segment bytes cannot be
     * detected from catalog metadata alone.
     */
    public record RecordingIncarnation(long startTimestamp, int initialTermId, int sessionId,
                                       int termBufferLength, int mtuLength, int streamId) { }

    /** @param originalChannel the channel it was recorded on, which carries its name ({@link JournalRecordings}) */
    public record Recording(long recordingId, long startPosition, long stopPosition,
                            RecordingIncarnation incarnation, String originalChannel) {
        public boolean isActive() {
            return stopPosition == AeronArchive.NULL_POSITION;
        }
    }

    static final String CONTROL_THREAD = "journal-archive-control";

    /**
     * How often the archive's messages are read. The archive pings every control session, by default once a second, and
     * ends one whose client reads none of the pings once they fill half a control term: 8.5 minutes at 64 KiB.
     */
    private static final long CONTROL_READ_NS = TimeUnit.SECONDS.toNanos(1);

    private final AeronArchive archive;
    private final Thread controlReader;
    private volatile boolean closed;
    /** Why the control session is over; null while it is not. */
    private volatile String controlLost;
    private final String endpoint;
    private final SourceIdentity identity;
    private final int journalStreamId;
    private final String channelUri;
    private final int replayStreamId;
    private final String replayHost;
    /** The archive client's idle strategy, also used by the replay endpoint wait; null = Aeron's default / spin. */
    private final IdleStrategy idleStrategy;

    private ArchiveJournalSource(final AeronArchive archive, final String endpoint,
                                 final int controlStreamId, final int journalStreamId, final String channelUri,
                                 final int replayStreamId, final String replayHost,
                                 final IdleStrategy idleStrategy) {
        this.archive = archive;
        this.endpoint = endpoint;
        this.identity = new SourceIdentity(endpoint, controlStreamId, journalStreamId, channelUri);
        this.journalStreamId = journalStreamId;
        this.channelUri = channelUri;
        this.replayStreamId = replayStreamId;
        this.replayHost = replayHost;
        this.idleStrategy = idleStrategy;
        this.controlReader = new Thread(this::readControl, CONTROL_THREAD);
        controlReader.setDaemon(true);
        controlReader.start();
    }

    /**
     * On a thread of its own, because the caller may wait for its database, or read one long recording, for longer than
     * the archive keeps a session whose pings nobody reads. The client's lock serialises it with the caller's calls.
     */
    private void readControl() {
        while (!closed) {
            LockSupport.parkNanos(CONTROL_READ_NS);
            archive.context().lock().lock();
            try {
                final Subscription control = archive.controlResponsePoller().subscription();
                String lost = null;
                long before;
                long after = position(control);
                do {
                    if (closed) {
                        return;
                    }
                    before = after;
                    lost = archive.pollForErrorResponse();
                    after = position(control);
                } while (lost == null && after != before);
                if (lost != null) {
                    controlLost = lost;
                    return;
                }
            } catch (final RuntimeException e) {
                controlLost = String.valueOf(e.getMessage());
                return;
            } finally {
                archive.context().lock().unlock();
            }
        }
    }

    private static long position(final Subscription control) {
        return control.imageCount() == 0 ? -1 : control.imageAtIndex(0).position();
    }

    /**
     * First reachable archive control endpoint. This checks connectivity, not replay health.
     * Replicas may contain the same logical events at different recording ids and byte positions.
     *
     * @param archiveEndpoints   archive control endpoints, tried in order (host:port each)
     * @param controlStreamId    the archive's control request stream id
     * @param journalStreamId    the recorded journal stream id to discover/replay
     * @param channelUri         the (stripped) channel the journal is recorded on
     * @param replayStreamId     the stream id to open the local replay subscription on
     * @param aeronDirectoryName the embedded media driver dir to connect the archive client through
     * @param replayHost         the address the REMOTE archive should send control responses and
     *                           replay data back to = THIS client's own routable host. "localhost"
     *                           is correct only when the archive is co-resident; a cross-host
     *                           deployment (settlement bridge on its own box) MUST pass its routable
     *                           IP, else the archive publishes to its own loopback and this client
     *                           receives nothing (control-response + replay both silently starve).
     */
    public static ArchiveJournalSource connectFirstHealthy(
            final List<String> archiveEndpoints,
            final int controlStreamId,
            final int journalStreamId,
            final String channelUri,
            final int replayStreamId,
            final String aeronDirectoryName,
            final String replayHost) {
        return connectFirstHealthy(archiveEndpoints, controlStreamId, journalStreamId, channelUri, replayStreamId,
                aeronDirectoryName, replayHost, null);
    }

    /**
     * As above, with {@code errorHandler} as the archive client's error handler: it receives the errors of the
     * Aeron client this source creates (driver loss included) instead of Aeron's default handler, which prints and
     * exits the JVM with -1 on a driver timeout. {@code null} keeps Aeron's default (the settlement bridge's path).
     * The money projector routes them through the kit's {@code EngineLifecycle}.
     */
    public static ArchiveJournalSource connectFirstHealthy(
            final List<String> archiveEndpoints,
            final int controlStreamId,
            final int journalStreamId,
            final String channelUri,
            final int replayStreamId,
            final String aeronDirectoryName,
            final String replayHost,
            final ErrorHandler errorHandler) {
        return connectFirstHealthy(archiveEndpoints, controlStreamId, journalStreamId, channelUri, replayStreamId,
                aeronDirectoryName, replayHost, errorHandler, null);
    }

    /**
     * As above, with {@code idleStrategy} as the archive client's idle strategy (its blocking calls wait on it;
     * Aeron's default is a backoff that spins and yields first) and as the wait of the replay endpoint resolution.
     * {@code null} keeps Aeron's default and a spin wait (the settlement bridge's path). The strategy is used on the
     * calling thread only.
     */
    public static ArchiveJournalSource connectFirstHealthy(
            final List<String> archiveEndpoints,
            final int controlStreamId,
            final int journalStreamId,
            final String channelUri,
            final int replayStreamId,
            final String aeronDirectoryName,
            final String replayHost,
            final ErrorHandler errorHandler,
            final IdleStrategy idleStrategy) {
        return connectFirstHealthy(archiveEndpoints, controlStreamId, journalStreamId, channelUri, replayStreamId,
                aeronDirectoryName, replayHost, errorHandler, idleStrategy, new io.aeron.security.NullCredentialsSupplier());
    }

    public static ArchiveJournalSource connectFirstHealthy(
            final List<String> archiveEndpoints,
            final int controlStreamId,
            final int journalStreamId,
            final String channelUri,
            final int replayStreamId,
            final String aeronDirectoryName,
            final String replayHost,
            final ErrorHandler errorHandler,
            final IdleStrategy idleStrategy,
            final io.aeron.security.CredentialsSupplier credentials) {
        final String host = replayHost == null || replayHost.isBlank() ? "localhost" : replayHost.trim();
        Exception last = null;
        for (final String endpoint : archiveEndpoints) {
            try {
                final AeronArchive.Context archiveContext = new AeronArchive.Context()
                        .credentialsSupplier(credentials)
                        .aeronDirectoryName(aeronDirectoryName)
                        .controlRequestChannel("aeron:udp?endpoint=" + endpoint.trim())
                        .controlRequestStreamId(controlStreamId)
                        .controlResponseChannel("aeron:udp?endpoint=" + host + ":0")
                        .errorHandler(errorHandler);
                if (idleStrategy != null) {
                    archiveContext.idleStrategy(idleStrategy);
                }
                final AeronArchive archive = AeronArchive.connect(archiveContext);
                return new ArchiveJournalSource(archive, endpoint.trim(), controlStreamId, journalStreamId,
                        channelUri, replayStreamId, host, idleStrategy);
            } catch (Exception e) {
                last = e;
            }
        }
        throw new IllegalStateException("no journal archive reachable from " + archiveEndpoints, last);
    }

    public String endpoint() {
        return endpoint;
    }

    public SourceIdentity identity() {
        return identity;
    }

    /** Every recording of the journal, ascending recordingId; {@link JournalRecordings#readable} says what to read. */
    public List<Recording> recordings() {
        return JournalRecordings.list(archive, channelUri, journalStreamId);
    }

    /**
     * Open a replay subscription over [recording.startPosition, ...): bounded for a stopped
     * recording, unbounded live-follow for the active one. Caller polls and closes.
     *
     * The archive CREATES a publication to the replay endpoint, so an ephemeral port must be
     * bound and resolved on our side FIRST: subscribe on port 0, wait for the OS-assigned
     * endpoint, then ask the archive to replay to the resolved address.
     */
    public Subscription openReplay(final Recording recording) {
        return openReplay(recording, recording.startPosition());
    }

    /**
     * Open a replay over [fromPosition, ...) instead of the recording's start, so the bridge can
     * resume a partially-drained recording without re-reading (and re-skipping) its head. The
     * head-rescan of an outage-inflated recording is what raced (and lost to) the core session
     * timeout in the 2026-09-02 settlement stall.
     *
     * <p>{@code fromPosition} must be a fragment-aligned position (an Aeron
     * {@link io.aeron.logbuffer.Header#position()} value is) from this exact source and recording
     * incarnation. Invalid ranges fail visibly; the archive validates actual frame boundaries.
     * The caller must advance past empty or fully consumed stopped recordings without opening
     * a zero-length replay. An active recording's current frontier is legal: the unbounded
     * replay waits there for new data.</p>
     */
    public Subscription openReplay(final Recording recording, final long fromPosition) {
        final long start = recording.startPosition();
        if (start < 0 || (!recording.isActive() && recording.stopPosition() < start)) {
            throw new IllegalArgumentException("invalid recording bounds: source=" + identity
                    + " recording=" + recording);
        }
        if (fromPosition < start || (!recording.isActive() && fromPosition >= recording.stopPosition())) {
            throw new IllegalArgumentException("replay start outside replayable recording range: source="
                    + identity + " recording=" + recording + " fromPosition=" + fromPosition);
        }
        final long length = recording.isActive()
                ? Long.MAX_VALUE
                : recording.stopPosition() - fromPosition;

        final Subscription sub = archive.context().aeron()
                .addSubscription("aeron:udp?endpoint=" + replayHost + ":0", replayStreamId);
        final long giveUpWallMs = System.currentTimeMillis() + 10_000;
        String resolved;
        while ((resolved = sub.resolvedEndpoint()) == null) {
            if (System.currentTimeMillis() > giveUpWallMs) {
                CloseHelper.quietClose(sub);
                throw new IllegalStateException("replay endpoint did not resolve within 10s");
            }
            if (idleStrategy != null) {
                idleStrategy.idle();
            } else {
                Thread.onSpinWait();
            }
        }
        try {
            archive.startReplay(recording.recordingId(), fromPosition, length,
                    "aeron:udp?endpoint=" + resolved, replayStreamId);
        } catch (RuntimeException e) {
            CloseHelper.quietClose(sub);
            throw e;
        }
        return sub;
    }

    /**
     * Poll one batch of journal fragments into the handler.
     *
     * @throws IllegalStateException the archive's control session is over: discard this source and connect again
     */
    public int poll(final Subscription replay, final FragmentHandler handler, final int limit) {
        final String lost = controlLost;
        if (lost != null) {
            throw new IllegalStateException("the control session with the archive at " + endpoint + " is over: " + lost);
        }
        return replay.poll(handler, limit);
    }

    /**
     * Current recorded position of an ACTIVE recording, or {@link AeronArchive#NULL_POSITION}
     * once it has stopped. Doubles as an archive liveness probe: throws when the archive
     * (the source node) is gone, which the caller turns into an epoch restart.
     */
    public long recordingPosition(final long recordingId) {
        return archive.getRecordingPosition(recordingId);
    }

    /** Final position of a stopped recording, or {@link AeronArchive#NULL_POSITION} while active. */
    public long stopPosition(final long recordingId) {
        return archive.getStopPosition(recordingId);
    }

    @Override
    public void close() {
        closed = true;
        LockSupport.unpark(controlReader);
        CloseHelper.quietClose(archive);
    }
}
