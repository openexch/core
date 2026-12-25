// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import io.aeron.Aeron;
import io.aeron.archive.status.RecordingPos;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.status.CountersReader;

/**
 * Waits on the service thread until the archive recorded a snapshot publication up to a position, by the recording's
 * position counter alone. It holds no archive session: a session kept between snapshots is ended by the archive when its
 * responses stay unread, and since every member takes a snapshot at the same log position, all of them would then fail
 * the same one.
 */
final class SnapshotRecordingWait {

    private SnapshotRecordingWait() {
    }

    /**
     * Returns once the archive {@code archiveId} recorded session {@code sessionId} up to {@code writtenPosition}. One
     * deadline covers both steps, finding the counter and waiting for the position.
     *
     * <p>The position reached is success, whether or not the recording is still active; inactive before it is an error,
     * because the publication is closed only after this wait. The value is read before the counter's owner is checked:
     * a freed counter keeps its last value until its slot is given to a new counter, so a value seen in a freed slot is
     * this recording's final position, and a value in a slot that holds another counter proves nothing.</p>
     *
     * @param archiveId the id of the member's own archive; {@link Aeron#NULL_VALUE} is refused (Aeron's lookup takes it
     *                  as "any archive", and a session id is unique per driver and stream only)
     * @throws IllegalStateException the counter did not appear or the position was not reached in {@code timeoutMs}, or
     *                               the recording stopped before the position
     */
    static void await(final CountersReader counters, final long archiveId, final String channel, final int streamId,
                      final int sessionId, final long writtenPosition, final long timeoutMs, final IdleStrategy idle) {
        if (archiveId == Aeron.NULL_VALUE) {
            throw new IllegalStateException("the id of this member's archive is unknown: the core snapshot recording"
                    + " cannot be looked up (channel=" + channel + " stream=" + streamId + " session=" + sessionId + ")");
        }
        final long startNs = System.nanoTime();
        final long timeoutNs = timeoutMs * 1_000_000L;
        int counterId;
        idle.reset();
        while ((counterId = RecordingPos.findCounterIdBySession(counters, sessionId, archiveId))
                == CountersReader.NULL_COUNTER_ID) {
            if (System.nanoTime() - startNs > timeoutNs) {
                throw new IllegalStateException("core snapshot recording not registered within " + timeoutMs
                        + "ms (channel=" + channel + " stream=" + streamId + " session=" + sessionId + ")");
            }
            idle.idle();
        }
        final long recordingId = RecordingPos.getRecordingId(counters, counterId);
        while (true) {
            final long observed = counters.getCounterValue(counterId);
            if (!RecordingPos.isActive(counters, counterId, recordingId)) {
                // read again: the recording may have reached the position and stopped between the two reads above
                final long last = counters.getCounterValue(counterId);
                if (last >= writtenPosition
                        && counters.getCounterState(counterId) == CountersReader.RECORD_RECLAIMED) {
                    return;
                }
                throw new IllegalStateException("core snapshot recording stopped before its end: recordingId="
                        + recordingId + " written=" + writtenPosition + " recorded=" + last);
            }
            if (observed >= writtenPosition) {
                return;
            }
            if (System.nanoTime() - startNs > timeoutNs) {
                throw new IllegalStateException("core snapshot archive ingestion stalled: recordingId=" + recordingId
                        + " written=" + writtenPosition + " recorded=" + observed);
            }
            idle.idle();
        }
    }
}
