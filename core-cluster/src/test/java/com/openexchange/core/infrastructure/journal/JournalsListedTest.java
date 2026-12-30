// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import org.agrona.concurrent.AgentTerminationException;
import org.agrona.concurrent.NoOpIdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.ringbuffer.OneToOneRingBuffer;
import org.agrona.concurrent.ringbuffer.RingBufferDescriptor;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** The wait at the end of a start, on a clock of the test's. */
public class JournalsListedTest {

    private long nowNs;
    private int looks;
    private final JournalWait money = writer("MONEY JOURNAL");
    private final JournalWait order = writer("ORDER JOURNAL");
    private final JournalsListed listed = new JournalsListed(() -> nowNs, 1_000).journal("money", money)
            .journal("order", order);

    private JournalWait writer(final String title) {
        return new JournalWait(title, new OneToOneRingBuffer(new UnsafeBuffer(java.nio.ByteBuffer.allocateDirect(1024
                + RingBufferDescriptor.TRAILER_LENGTH))), 1_000, 1_000, () -> "", () -> nowNs);
    }

    private String await(final Runnable step, final java.util.concurrent.Callable<Void> force) {
        return listed.await(NoOpIdleStrategy.INSTANCE, () -> {
            looks++;
            nowNs += TimeUnit.MILLISECONDS.toNanos(10);
            step.run();
        }, force);
    }

    @Test
    public void bothJournalsAndThenTheCatalog() {
        final AtomicInteger forced = new AtomicInteger();
        assertNull(await(() -> {
            if (looks == 5) {
                money.recordingListed();
            }
            if (looks == 9) {
                assertEquals("not before the last one is listed", 0, forced.get());
                order.recordingListed();
            }
            nowNs -= looks > 9 ? TimeUnit.MILLISECONDS.toNanos(10) : 0; // the force runs on the real clock
        }, () -> {
            forced.incrementAndGet();
            return null;
        }));
        assertEquals(1, forced.get());
    }

    @Test
    public void theLineNamesTheOneThatIsMissingAndItsWritersLastWord() {
        money.recordingListed();
        order.connection("its writer got none from the archive in 3 attempts, the last answer: no space");
        assertEquals("the archive did not list the recording of the order journal (its writer got none from the archive in"
                + " 3 attempts, the last answer: no space) within 1000 ms", await(() -> { }, () -> null));
        assertEquals(100, looks);
    }

    @Test
    public void aRecordingThatWasLostAgainDoesNotCount() {
        money.recordingListed();
        order.recordingListed();
        money.recordingLost();
        assertTrue(await(() -> { }, () -> null).contains("the money journal"));
    }

    @Test
    public void aDiskThatDoesNotAnswerEndsTheWaitToo() {
        money.recordingListed();
        order.recordingListed();
        final CountDownLatch never = new CountDownLatch(1);
        assertEquals("the archive's catalog was not on the disk within 1000 ms: the disk did not answer",
                await(() -> { }, () -> {
                    never.await();
                    return null;
                }));
        never.countDown();
    }

    @Test
    public void aFailedForceIsNamed() {
        money.recordingListed();
        order.recordingListed();
        assertEquals("the archive's catalog could not be brought to the disk: java.io.IOException: Input/output error",
                await(() -> nowNs -= TimeUnit.MILLISECONDS.toNanos(10), () -> {
                    throw new java.io.IOException("Input/output error");
                }));
    }

    @Test
    public void aStoppedMachineIsNotASlowArchive() {
        assertNull(await(() -> {
            if (looks == 3) {
                nowNs += TimeUnit.HOURS.toNanos(1);
            }
            if (looks == 5) {
                money.recordingListed();
                order.recordingListed();
            }
            nowNs -= looks > 5 ? TimeUnit.MILLISECONDS.toNanos(10) : 0;
        }, () -> null));
    }

    @Test
    public void aCloseEndsTheWait() {
        try {
            assertThrows(AgentTerminationException.class, () -> await(() -> Thread.currentThread().interrupt(),
                    () -> null));
        } finally {
            Thread.interrupted();
        }
    }
}
