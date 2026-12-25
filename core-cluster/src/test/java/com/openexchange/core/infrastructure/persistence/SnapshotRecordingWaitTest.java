// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import io.aeron.Aeron;
import io.aeron.archive.status.RecordingPos;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.CountersManager;
import org.agrona.concurrent.status.CountersReader;
import org.junit.Test;

import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** The snapshot wait over a real counters file layout; what the archive does meanwhile happens in the idle call. */
public class SnapshotRecordingWaitTest {

    private static final long OWN_ARCHIVE = 7;
    private static final int SESSION = 42;
    private static final long WRITTEN = 1_000;

    private final UnsafeBuffer metadata = new UnsafeBuffer(new byte[8 * CountersReader.METADATA_LENGTH]);
    private final UnsafeBuffer values = new UnsafeBuffer(new byte[8 * CountersReader.COUNTER_LENGTH]);
    /** The two-argument constructor frees a slot for reuse at once: the worst case for a reader. */
    private final CountersManager counters = new CountersManager(metadata, values);

    private int recording(final long recordingId, final int session, final long archiveId) {
        // the key as RecordingPos writes it: recording id, session id, length of the source identity (none), archive id
        final UnsafeBuffer key = new UnsafeBuffer(new byte[24]);
        key.putLong(0, recordingId);
        key.putInt(8, session);
        key.putInt(12, 0);
        key.putLong(16, archiveId);
        return counters.allocate(RecordingPos.RECORDING_POSITION_TYPE_ID, key, 0, 24, new UnsafeBuffer(new byte[0]), 0, 0);
    }

    private void await(final long archiveId, final Runnable onIdle) {
        SnapshotRecordingWait.await(counters, archiveId, "aeron:ipc", 1, SESSION, WRITTEN, 200, new IdleStrategy() {
            @Override
            public void idle(final int workCount) {
                onIdle.run();
            }

            @Override
            public void idle() {
                onIdle.run();
            }

            @Override
            public void reset() {
            }
        });
    }

    private void fails(final String text, final long archiveId, final Runnable onIdle) {
        final IllegalStateException e = assertThrows(IllegalStateException.class, () -> await(archiveId, onIdle));
        assertTrue(e.getMessage(), e.getMessage().contains(text));
    }

    @Test
    public void thePositionReachedEndsTheWait() {
        final int id = recording(3, SESSION, OWN_ARCHIVE);
        await(OWN_ARCHIVE, () -> counters.setCounterValue(id, counters.getCounterValue(id) + 250));
    }

    @Test
    public void aRecordingThatRegistersLateIsWaitedFor() {
        final int[] idles = {0};
        await(OWN_ARCHIVE, () -> {
            if (++idles[0] == 3) {
                counters.setCounterValue(recording(3, SESSION, OWN_ARCHIVE), WRITTEN);
            }
        });
        assertTrue("it waited for the counter: " + idles[0], idles[0] >= 3);
    }

    @Test
    public void aRecordingThatCompletedAndStoppedIsNotAnError() {
        final int id = recording(3, SESSION, OWN_ARCHIVE);
        await(OWN_ARCHIVE, () -> {
            counters.setCounterValue(id, WRITTEN);
            counters.free(id);
        });
    }

    @Test
    public void aRecordingThatStoppedEarlyFails() {
        final int id = recording(3, SESSION, OWN_ARCHIVE);
        fails("stopped before its end: recordingId=3 written=1000 recorded=999", OWN_ARCHIVE, () -> {
            counters.setCounterValue(id, WRITTEN - 1);
            counters.free(id);
        });
    }

    @Test
    public void aReusedSlotIsNeverTakenForTheRecording() {
        final int id = recording(3, SESSION, OWN_ARCHIVE);
        fails("stopped before its end", OWN_ARCHIVE, () -> {
            counters.free(id);
            final int other = recording(4, SESSION + 1, OWN_ARCHIVE);
            assertTrue("the test needs the same slot", other == id);
            counters.setCounterValue(other, 10 * WRITTEN);
        });
    }

    @Test
    public void aRecordingOfAnotherArchiveIsNotOurs() {
        counters.setCounterValue(recording(3, SESSION, OWN_ARCHIVE + 1), WRITTEN);
        fails("not registered within 200ms", OWN_ARCHIVE, Thread::yield);
    }

    @Test
    public void anUnknownArchiveIdIsRefused() {
        counters.setCounterValue(recording(3, SESSION, OWN_ARCHIVE), WRITTEN);
        fails("archive is unknown", Aeron.NULL_VALUE, Thread::yield);
    }

    @Test
    public void aStalledRecordingFailsAtTheDeadline() {
        recording(3, SESSION, OWN_ARCHIVE);
        fails("ingestion stalled: recordingId=3 written=1000 recorded=0", OWN_ARCHIVE, Thread::yield);
    }
}
