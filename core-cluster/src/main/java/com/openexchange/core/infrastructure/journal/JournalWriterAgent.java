// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.cluster.ArchiveSessions;
import com.openexchange.core.infrastructure.Logger;
import com.openexchange.core.infrastructure.archive.JournalRecordings;
import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.Publication;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.status.RecordingPos;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.Agent;
import org.agrona.concurrent.ControlledMessageHandler;
import org.agrona.concurrent.ringbuffer.OneToOneRingBuffer;
import org.agrona.concurrent.status.CountersReader;

import java.util.ArrayDeque;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Drains a journal's ring into a RECORDED exclusive publication on the member's own archive, on a thread of its own:
 * the one writer of the money journal ({@link MoneyJournalWriterAgent}) and the order journal
 * ({@link OrderJournalWriterAgent}).
 *
 * <p>Every recording says where it starts, from the moment it exists ({@link JournalRecordings}). The first one of a
 * process starts at the number the loaded state leaves off, so the writer opens it only once the service has loaded its
 * state, and then at once: a reader of a quiet member needs it. One that replaces a lost publication starts after the
 * last record that publication took. A record that does not fit the name is not written and ends the member.</p>
 *
 * <p>It never drops a record. A record leaves the ring only once the publication took it: a back-pressured offer leaves
 * it there for the next duty cycle, and a publication that is closed, at its maximum position or that throws is closed
 * and opened again, the record still in the ring. While the archive cannot be reached the ring absorbs the records;
 * when it is full the journal blocks the service thread ({@link JournalWait}). A graceful close drains the ring and
 * waits for the archive to record what was offered, for a bounded time.</p>
 *
 * <p>It tells the journal's {@link JournalWait} when every record it ever gave to a publication is in the archive: a
 * snapshot waits for that. A lost publication is part of it: what it took and the archive had not confirmed is checked
 * against the stopped recording over the next connection. An archive session that ended by then is replaced alone: the
 * recording of the publication in use goes on without one, and a second recording would only be one more to read.</p>
 *
 * <p>What the journal calls "written" or "recorded" is the subclass's: it hears of every record the publication took
 * ({@link #onOffered}) and of the position the archive has recorded up to ({@link #onRecordedTo}).</p>
 */
abstract class JournalWriterAgent implements Agent {

    /** Byte offset of journalSeq inside every journal message: SBE header (8) + the first field. */
    private static final int JOURNAL_SEQ_OFFSET = 8;
    static final int DRAIN_LIMIT = 64;
    private static final long CONNECT_RETRY_NS = TimeUnit.SECONDS.toNanos(1);
    /** Between two connect attempts of a close, which does not wait out the backoff. */
    private static final long CLOSE_CONNECT_RETRY_MS = 100;
    private static final long STATS_INTERVAL_NS = TimeUnit.SECONDS.toNanos(10);
    /** Between two looks at the recording of a lost publication. */
    private static final long LOSS_CHECK_NS = TimeUnit.MILLISECONDS.toNanos(10);
    /** Between two looks at the archive's responses: far below the time in which they fill the session's window. */
    private static final long RESPONSES_INTERVAL_NS = TimeUnit.SECONDS.toNanos(1);

    /** A lost publication whose last records the archive had not confirmed: up to where its recording must reach. */
    private record Loss(int sessionId, long position) {
    }

    private static final Predicate<String> ALWAYS = role -> true;
    /**
     * Drill seam, read when a writer is built: the writer of a role opens its recording and takes nothing while the gate
     * answers false.
     */
    private static volatile Predicate<String> drillGate = ALWAYS;

    /** Test scope only: the gate of the writers built from now on; null restores the default. No setting reaches it. */
    static void installGateForDrill(final Predicate<String> gate) {
        drillGate = gate == null ? ALWAYS : gate;
    }

    private final Logger log = Logger.getLogger(getClass());
    private final String title;
    private final String upperTitle;
    private final OneToOneRingBuffer ring;
    private final Supplier<AeronArchive.Context> archiveClientContext;
    private final String channel;
    private final int streamId;
    private final long closeDrainNs;
    private final Predicate<String> gate = drillGate;
    private final JournalWait writerWait;
    private final JournalStart start;
    /** {@link JournalRecordings#MONEY} or {@link JournalRecordings#ORDER}. */
    private final String namePrefix;
    /** Oldest first; empty but for the time after a publication was lost. */
    private final ArrayDeque<Loss> losses = new ArrayDeque<>();
    private long nextLossCheckNs = System.nanoTime();
    /** One handler for every poll: a method reference at the call would be a new object per poll, empty ones included. */
    private final ControlledMessageHandler handler = this::onRingMessage;

    /** The publication's client; the archive client below uses it and can be replaced without it. */
    private Aeron aeron;
    /** Null after its session ended, until it is needed and replaced ({@link #replaceSession}). */
    private AeronArchive archive;
    private AeronArchive.AsyncConnect sessionConnect;
    private long nextSessionNs = System.nanoTime();
    private ExclusivePublication publication;
    private CountersReader counters;
    private long archiveId;
    private int recordingCounterId = CountersReader.NULL_COUNTER_ID;
    /** The publication's position after the last record it took, and the part of it the archive has recorded. */
    private long offered;
    private long recorded;
    private String lostReason;
    private long nextResponsesNs;
    /** The number after the last record a publication took, and the genesis of that record; 0: nothing known yet. */
    private long nextSeq;
    private long genesisId;
    /** The publication took its first record. */
    private boolean begun;
    /** The archive lists the publication's recording, and the journal knows it. */
    private boolean listed;
    private boolean refused;
    private long attempts;
    /** Monotonic, as every time here: a wall clock that is set back would hold the writer off for as long. */
    private long nextConnectNs = System.nanoTime();
    private long nextStatsNs = nextConnectNs;
    private volatile long journalPosition;

    JournalWriterAgent(final String title, final OneToOneRingBuffer ring, final JournalWait writerWait,
                       final JournalStart start, final String namePrefix,
                       final Supplier<AeronArchive.Context> archiveClientContext, final String channel, final int streamId,
                       final long closeDrainMs) {
        JournalRecordings.channel(channel, namePrefix, new JournalRecordings.Name(1, 0)); // refuses a channel with an alias
        this.start = start;
        this.namePrefix = namePrefix;
        this.title = title;
        this.upperTitle = title.toUpperCase(Locale.ROOT);
        this.ring = ring;
        this.writerWait = writerWait;
        this.archiveClientContext = archiveClientContext;
        this.channel = channel;
        this.streamId = streamId;
        this.closeDrainNs = TimeUnit.MILLISECONDS.toNanos(closeDrainMs);
    }

    // ------------------------------------------------------------------ the journal's side

    /** Every duty cycle, before anything else. */
    void onDutyCycle() {
    }

    /** A recorded publication is open (true), or there is none any more (false). */
    void onConnected(final boolean connected) {
    }

    /** A connect attempt failed; returns how many have. */
    abstract long onConnectFailed();

    /** False: no record is offered now, the ring keeps them. */
    boolean mayOffer() {
        return true;
    }

    /** The genesis of a record in the ring. */
    abstract long genesisOf(DirectBuffer buffer, int index);

    /** The publication took the record of {@code journalSeq} and stands at {@code position}. */
    abstract void onOffered(long journalSeq, long position);

    /** The offer was not taken: back pressure, or the recording is not there yet. The record stays in the ring. */
    void onNotTaken() {
    }

    /** The archive has recorded up to {@code position}; returns the work this was (0: none). */
    int onRecordedTo(final long position) {
        return 0;
    }

    /** The publication is lost; what it took and the archive did not confirm stays unconfirmed. */
    abstract void onPublicationLost();

    /** Offered and not confirmed recorded, for a log line. */
    abstract String unconfirmed();

    /** The periodic stats line. */
    abstract void logStats(Logger log);

    // ------------------------------------------------------------------ the writer

    @Override
    public final int doWork() {
        writerWait.writerRuns();
        onDutyCycle();
        if (publication == null) {
            return tryConnect() ? 1 : 0;
        }
        final int confirmed = confirmLosses() + confirmRecorded();
        tellListed();
        final int work = confirmed + drain();
        if (lostReason != null) {
            dropPublication();
            return 1;
        }
        final long nowNs = System.nanoTime();
        readArchiveResponses(nowNs);
        if (nowNs - nextStatsNs >= 0) {
            nextStatsNs = nowNs + STATS_INTERVAL_NS;
            logStats(log);
        }
        return work;
    }

    /**
     * Reads the archive's responses about once a second: this client asks for nothing between its connect and a lost
     * publication, and a session whose responses stay unread is ended by the archive. The recording belongs to the
     * publication and goes on without the session, so an ended one is replaced only when it is needed
     * ({@link #confirmLosses}).
     */
    private void readArchiveResponses(final long nowNs) {
        if (archive == null || nowNs - nextResponsesNs < 0) {
            return;
        }
        nextResponsesNs = nowNs + RESPONSES_INTERVAL_NS;
        if (!ArchiveSessions.read(archive)) {
            log.error("%s archive session ended; the recording goes on", title);
            CloseHelper.quietClose(archive);
            archive = null;
        }
    }

    private int drain() {
        return gate.test(roleName()) ? ring.controlledRead(handler, DRAIN_LIMIT) : 0;
    }

    private boolean tryConnect() {
        if (nextSeq == 0) {
            final JournalRecordings.Name first = start.first();
            if (first == null) {
                return false; // the service loads its state
            }
            nextSeq = first.firstSeq();
            genesisId = first.genesisId();
        }
        final long nowNs = System.nanoTime();
        if (nowNs - nextConnectNs < 0) {
            return false;
        }
        nextConnectNs = nowNs + CONNECT_RETRY_NS;
        onConnected(false);
        if (attempts++ == 0) {
            writerWait.connection("its writer waits for the archive's answer");
        }
        try {
            archive = AeronArchive.connect(archiveClientContext.get());
            aeron = archive.context().aeron();
            archive.context().ownsAeronClient(false);
            final String named = JournalRecordings.channel(channel, namePrefix,
                    new JournalRecordings.Name(nextSeq, genesisId));
            publication = archive.addRecordedExclusivePublication(named, streamId);
            begun = false;
            counters = aeron.countersReader();
            archiveId = archive.archiveId();
            offered = publication.position();
            recorded = offered;
            nextResponsesNs = System.nanoTime() + RESPONSES_INTERVAL_NS;
            onConnected(true);
            writerWait.connection("its writer asked for one, the archive has made none");
            log.info("%s writer connected: channel=%s stream=%d session=%d", title, named, streamId,
                    publication.sessionId());
            return true;
        } catch (final Exception e) {
            closeClients();
            writerWait.connection("its writer got none from the archive in " + attempts + " attempts, the last answer: "
                    + e.getMessage());
            log.error("%s archive connect failed (attempt %d): %s", title, onConnectFailed(), e.getMessage());
            return false;
        }
    }

    private ControlledMessageHandler.Action onRingMessage(final int msgTypeId, final MutableDirectBuffer buffer,
                                                          final int index, final int length) {
        if (!mayOffer()) {
            return ControlledMessageHandler.Action.ABORT;
        }
        final long seq = buffer.getLong(index + JOURNAL_SEQ_OFFSET);
        final long genesis = genesisOf(buffer, index);
        if (refused || !begun && (seq != nextSeq || genesisId != 0 && genesis != genesisId)) {
            if (!refused) {
                refused = true;
                writerWait.refused("NUMBER MISMATCH: the recording is named from " + nextSeq + " of genesis " + genesisId
                        + ", its first record is " + seq + " of genesis " + genesis
                        + "; nothing is written to it and this member stops");
            }
            return ControlledMessageHandler.Action.ABORT;
        }
        final long result;
        try {
            result = publication.offer(buffer, index, length);
        } catch (final RuntimeException failed) {
            // thrown on, it would take the record out of the ring
            lostReason = "offer failed: " + failed;
            return ControlledMessageHandler.Action.ABORT;
        }
        if (result > 0) {
            begun = true;
            nextSeq = seq + 1;
            genesisId = genesis;
            offered = result;
            journalPosition = result;
            writerWait.offered();
            onOffered(seq, result);
            return ControlledMessageHandler.Action.COMMIT;
        }
        if (result == Publication.CLOSED) {
            lostReason = "closed";
        } else if (result == Publication.MAX_POSITION_EXCEEDED) {
            lostReason = "max position exceeded";
        } else {
            onNotTaken();
        }
        return ControlledMessageHandler.Action.ABORT;
    }

    /**
     * Says once that the archive lists the recording in use: its position counter is there, which the archive makes after
     * the entry in its catalog. Not while the recording of a lost publication may still lack records this one goes past.
     */
    private void tellListed() {
        if (listed || !losses.isEmpty()) {
            return;
        }
        if (recordingCounterId == CountersReader.NULL_COUNTER_ID) {
            recordingCounterId = RecordingPos.findCounterIdBySession(counters, publication.sessionId(), archiveId);
            if (recordingCounterId == CountersReader.NULL_COUNTER_ID) {
                return;
            }
        }
        listed = true;
        writerWait.recordingListed();
    }

    /** Reads how far the archive has recorded this publication and tells the journal when that moved. */
    private int confirmRecorded() {
        if (recorded == offered) {
            return 0;
        }
        if (recordingCounterId == CountersReader.NULL_COUNTER_ID) {
            recordingCounterId = RecordingPos.findCounterIdBySession(counters, publication.sessionId(), archiveId);
            if (recordingCounterId == CountersReader.NULL_COUNTER_ID) {
                return 0;
            }
        }
        if (counters.getCounterState(recordingCounterId) != CountersReader.RECORD_ALLOCATED
                || counters.getCounterTypeId(recordingCounterId) != RecordingPos.RECORDING_POSITION_TYPE_ID) {
            recordingCounterId = CountersReader.NULL_COUNTER_ID;
            return 0;
        }
        final long position = counters.getCounterValue(recordingCounterId);
        if (position <= recorded) {
            return 0;
        }
        recorded = Math.min(position, offered);
        final int work = onRecordedTo(position);
        writerWait.recorded(recorded == offered && losses.isEmpty());
        return work;
    }

    /**
     * What a lost publication took and the archive had not confirmed: its recording goes on to the end of what the
     * publication holds and then stops, so it is asked for until it reached the position or stopped short of it.
     */
    private int confirmLosses() {
        if (losses.isEmpty() || System.nanoTime() - nextLossCheckNs < 0) {
            return 0;
        }
        if (archive == null) {
            return replaceSession();
        }
        nextLossCheckNs = System.nanoTime() + LOSS_CHECK_NS;
        final Loss loss = losses.peek();
        final long reached;
        final boolean stopped;
        try {
            final long recordingId = archive.findLastMatchingRecording(0, "aeron:ipc", streamId, loss.sessionId());
            final long stop = recordingId == Aeron.NULL_VALUE ? 0 : archive.getStopPosition(recordingId);
            stopped = stop != AeronArchive.NULL_POSITION;
            reached = stopped ? stop : archive.getRecordingPosition(recordingId);
        } catch (final RuntimeException failed) {
            log.error("%s archive session replaced, the publication in use goes on: the recording of a lost publication could"
                    + " not be read: %s", title, failed);
            CloseHelper.quietClose(archive);
            archive = null;
            return 0;
        }
        if (reached < loss.position() && !stopped) {
            return 0;
        }
        losses.poll();
        if (reached < loss.position()) {
            final String why = "the recording of a lost publication stopped at " + reached + ", the publication took"
                    + " records up to " + loss.position();
            log.error("%s RECORDS MISSING: %s; the next restart that replays them writes them again", upperTitle, why);
            writerWait.missing(why);
        }
        writerWait.recorded(recorded == offered && losses.isEmpty());
        return 1;
    }

    /** One step of a new archive session over the same client; never waits, as the records go on meanwhile. */
    private int replaceSession() {
        if (aeron.isClosed()) {
            lostReason = "the client is closed";
            return 0;
        }
        try {
            if (sessionConnect == null) {
                if (System.nanoTime() - nextSessionNs < 0) {
                    return 0;
                }
                nextSessionNs = System.nanoTime() + CONNECT_RETRY_NS;
                sessionConnect = AeronArchive.asyncConnect(archiveClientContext.get().aeron(aeron).ownsAeronClient(false));
            }
            archive = sessionConnect.poll();
            if (archive == null) {
                return 0;
            }
            sessionConnect = null;
            ArchiveSessions.reopened();
            log.info("%s archive session connected again", title);
            return 1;
        } catch (final RuntimeException failed) {
            CloseHelper.quietClose(sessionConnect);
            sessionConnect = null;
            log.error("%s archive session could not be connected again: %s", title, failed);
            return 0;
        }
    }

    /**
     * The publication is unusable: close it and the archive client and connect again on a later duty cycle. The record
     * that found it so is still in the ring; what the publication took stays with the old recording, which the archive
     * writes to its end.
     */
    private void dropPublication() {
        log.error("%s PUBLICATION LOST (%s) at position %d, %s offered but not confirmed recorded; reconnecting",
                upperTitle, lostReason, journalPosition, unconfirmed());
        lostReason = null;
        if (recorded < offered) {
            losses.add(new Loss(publication.sessionId(), offered));
        }
        closeClients();
        onConnected(false);
        onPublicationLost();
    }

    private void closeClients() {
        listed = false;
        writerWait.recordingLost(); // first: no reader of the tail goes by a recording that is about to end
        CloseHelper.quietClose(publication);
        CloseHelper.quietClose(sessionConnect);
        CloseHelper.quietClose(archive);
        CloseHelper.quietClose(aeron);
        publication = null;
        sessionConnect = null;
        archive = null;
        aeron = null;
        counters = null;
        recordingCounterId = CountersReader.NULL_COUNTER_ID;
        offered = 0;
        recorded = 0;
    }

    /** Recorded publication position = journal bytes written by this process's recording. */
    public final long journalPosition() {
        return journalPosition;
    }

    /** Bytes the publication took and the archive has not confirmed. */
    final long unconfirmedBytes() {
        return offered - recorded;
    }

    /**
     * A graceful stop: drain the ring and wait for the archive to record what was offered, both within the close drain;
     * what is left is named in one ERROR line. A kill skips this: the restart regenerates what lies above its snapshot.
     */
    @Override
    public final void onClose() {
        final long deadline = System.nanoTime() + closeDrainNs;
        try {
            nextConnectNs = System.nanoTime(); // a close does not wait out the connect backoff
            while (System.nanoTime() - deadline < 0 && (ring.size() > 0 || unconfirmedBytes() > 0)) {
                if (publication == null) {
                    if (!tryConnect()) {
                        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(CLOSE_CONNECT_RETRY_MS));
                        nextConnectNs = System.nanoTime();
                    }
                    continue;
                }
                final int work = confirmRecorded() + drain();
                if (lostReason != null) {
                    dropPublication();
                    nextConnectNs = System.nanoTime();
                } else if (work == 0) {
                    LockSupport.parkNanos(TimeUnit.MICROSECONDS.toNanos(100));
                }
            }
            if (ring.size() > 0 || unconfirmedBytes() > 0) {
                log.error("%s CLOSED UNDRAINED after %d ms: %d ring bytes not offered, %s offered but not confirmed"
                        + " recorded", upperTitle, TimeUnit.NANOSECONDS.toMillis(closeDrainNs), ring.size(),
                        unconfirmed());
            }
        } catch (final RuntimeException drainFailed) {
            log.error("%s close drain failed: %s", title, drainFailed.toString());
        } finally {
            closeClients();
            onConnected(false);
        }
    }
}
