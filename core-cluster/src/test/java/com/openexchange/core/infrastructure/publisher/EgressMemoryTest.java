// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.publisher;

import static com.openexchange.core.infrastructure.publisher.EgressMemory.CHUNK;
import static com.openexchange.core.infrastructure.publisher.EgressMemory.SEGMENT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

/** The bounds, the order and the return of the memory of the egress queues. */
public class EgressMemoryTest {

    private static final int MIB = 1 << 20;

    private static UnsafeBuffer frame(final int length, final int seed) {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[length]);
        for (int i = 0; i < length; i++) {
            b.putByte(i, (byte) (seed * 31 + i));
        }
        return b;
    }

    /** Random queues against a plain model: every frame comes out whole and in order, and what is held is what the queues hold. */
    @Test
    public void framesOfEverySizeComeOutInOrderAndTheHeldBytesAreThoseOfTheQueues() {
        final EgressMemory memory = new EgressMemory(MIB, 2 * MIB);
        final EgressFrames[] queues = new EgressFrames[5];
        @SuppressWarnings("unchecked")
        final ArrayDeque<int[]>[] model = new ArrayDeque[queues.length];
        for (int i = 0; i < queues.length; i++) {
            queues[i] = new EgressFrames(memory);
            model[i] = new ArrayDeque<>();
        }
        final Random random = new Random(11);
        int refused = 0;
        for (int step = 0; step < 60_000; step++) {
            final int q = random.nextInt(queues.length);
            if (random.nextInt(100) < 80) {
                final int length = random.nextInt(50) == 0 ? 1 + random.nextInt(3 * SEGMENT) : 1 + random.nextInt(600);
                if (queues[q].full(length) || !queues[q].append(frame(length, step), 0, length)) {
                    refused++;
                } else {
                    model[q].add(new int[] {length, step});
                }
            } else if (random.nextInt(400) == 0) {
                queues[q].clear();
                model[q].clear();
            } else {
                final int[] budget = {random.nextInt(5)};
                queues[q].consume((b, offset, length) -> {
                    if (budget[0]-- == 0) {
                        return false;
                    }
                    final int[] expected = model[q].poll();
                    assertEquals(expected[0], length);
                    assertEquals(0, frame(length, expected[1]).compareTo(new UnsafeBuffer(b, offset, length)));
                    return true;
                }, 100);
            }
            long held = 0;
            for (int i = 0; i < queues.length; i++) {
                assertEquals(model[i].isEmpty(), queues[i].isEmpty());
                assertTrue(queues[i].size() <= queues[i].held() && queues[i].held() <= memory.sessionLimitBytes());
                held += queues[i].held();
            }
            assertEquals(held, memory.heldBytes());
            assertTrue(held <= memory.totalLimitBytes() && memory.touchedBytes() <= memory.totalLimitBytes());
        }
        assertTrue("the bounds were met: " + refused, refused > 100);
        for (final EgressFrames q : queues) {
            q.clear();
        }
        assertEquals(0, memory.heldBytes());
    }

    /**
     * The process itself gets smaller again, three times over: what the C library would keep is not enough. In a JVM of its
     * own: one that ran other tests holds memory they freed, and the queues would use that first.
     */
    @Test
    public void theMachineHasTheMemoryBackAfterTheQueuesDrained() throws Exception {
        final Process p = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-ea", "-Xmx256m",
                "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED",
                "-cp", System.getProperty("java.class.path"), OwnJvm.class.getName()).redirectErrorStream(true).start();
        try {
            final String said = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertTrue("the child JVM did not end", p.waitFor(60, TimeUnit.SECONDS));
            assertEquals(said, 0, p.exitValue());
            assertTrue(said, said.contains("ROUNDS 3"));
        } finally {
            p.destroyForcibly();
        }
    }

    /** Fills and drains the queues to the bound and holds the process's size to it. */
    public static final class OwnJvm {

        private OwnJvm() {
        }

        public static void main(final String[] args) throws Exception {
            final EgressMemory memory = new EgressMemory(64 * MIB, 256 * MIB);
            final EgressFrames[] queues = new EgressFrames[4];
            for (int i = 0; i < queues.length; i++) {
                queues[i] = new EgressFrames(memory);
            }
            final UnsafeBuffer frame = frame(200, 1);
            for (int round = 0; round < 3; round++) {
                final long before = residentMib();
                boolean more = true;
                while (more) {
                    more = false;
                    for (final EgressFrames q : queues) {
                        more |= !q.full(200) && q.append(frame, 0, 200);
                    }
                }
                assertEquals(256L * MIB, memory.heldBytes());
                final long full = residentMib();
                assertTrue("used: " + before + " -> " + full, full - before > 230);
                for (final EgressFrames q : queues) {
                    while (q.consume((b, offset, length) -> true, 256) > 0) {
                        // until it is empty
                    }
                }
                assertEquals(0L, memory.heldBytes());
                assertEquals(0L, memory.touchedBytes());
                final long after = residentMib();
                assertTrue("given back: " + full + " -> " + after, full - after > 230);
            }
            System.out.println("ROUNDS 3");
        }
    }

    /** One frame for every session and a drain, again and again: the queues use the chunk they have. */
    @Test
    public void aFrameForAHundredSessionsMapsNothingAfterTheFirstRound() {
        final EgressMemory memory = new EgressMemory(64 * MIB, 256 * MIB);
        final EgressFrames[] queues = new EgressFrames[EgressMemory.KEEP_SEGMENTS];
        for (int i = 0; i < queues.length; i++) {
            queues[i] = new EgressFrames(memory);
        }
        assertTrue(queues.length >= 100);
        final UnsafeBuffer frame = frame(200, 1);
        for (int sessions : new int[] {1, 16, 17, 100, queues.length}) {
            for (int round = 0; round < 1_000; round++) {
                for (int i = 0; i < sessions; i++) {
                    assertTrue(queues[i].append(frame, 0, 200));
                }
                for (int i = 0; i < sessions; i++) {
                    queues[i].consume((b, offset, length) -> true, 256);
                }
                assertEquals(0L, memory.heldBytes());
            }
            assertEquals(sessions + " sessions", 1L, memory.chunksMapped());
        }
    }

    /** The machine says no before the bound does: the answer is the same, the reason is not. */
    @Test
    public void aRefusedMappingIsNamedAndTheNextTakeTriesAgain() {
        final boolean[] refuse = {false};
        final EgressMemory memory = new EgressMemory(64 * MIB, 256 * MIB, size -> {
            if (refuse[0]) {
                throw new OutOfMemoryError("test");
            }
            return org.agrona.UnsafeApi.allocateMemory(size);
        });
        final EgressFrames q = new EgressFrames(memory);
        final UnsafeBuffer whole = frame(SEGMENT - 8, 2);
        for (int i = 0; i < CHUNK / SEGMENT; i++) {
            assertTrue(q.append(whole, 0, whole.capacity()));
        }
        refuse[0] = true;
        assertFalse(q.append(whole, 0, whole.capacity()));
        assertEquals("the machine has no memory: 33554432B refused while all sessions together hold 33554432B of 268435456B",
                memory.noRoom());
        refuse[0] = false;
        assertTrue(q.append(whole, 0, whole.capacity()));
        assertEquals("all sessions together at 268435456B", memory.noRoom());
        q.clear();
    }

    /** One slow frame pins its chunk only, and what comes next goes to the lowest one. */
    @Test
    public void anEmptyChunkIsFreedWhileAnotherIsInUse() {
        final EgressMemory memory = new EgressMemory(3L * CHUNK, 3L * CHUNK);
        final EgressFrames slow = new EgressFrames(memory);
        final EgressFrames big = new EgressFrames(memory);
        assertTrue(slow.append(frame(8, 1), 0, 8));
        final UnsafeBuffer whole = frame(SEGMENT - 8, 2);
        for (int i = 0; i < 2 * (CHUNK / SEGMENT); i++) {
            assertTrue(big.append(whole, 0, whole.capacity()));
        }
        assertEquals(2L * CHUNK + SEGMENT, memory.touchedBytes());
        big.clear();
        assertEquals("the first chunk stays: a frame waits in it", CHUNK, memory.touchedBytes());
        slow.clear();
        assertEquals(0L, memory.touchedBytes());
        assertTrue(slow.append(frame(8, 1), 0, 8));
        slow.clear();
        assertEquals("a small use of the first chunk keeps it for the next frame", SEGMENT, memory.touchedBytes());
        assertEquals(0L, memory.heldBytes());
    }

    @Test
    public void boundsThatCannotBeMeantAreRefused() {
        refused(SEGMENT - 1, 256L * MIB, "core.egress.max.capacity.bytes=65535");
        refused(1L << 31, 1L << 33, "core.egress.max.capacity.bytes=2147483648");
        refused(64L * MIB, 64L * MIB - 1, "must be at least core.egress.max.capacity.bytes=67108864");
        System.setProperty(EgressMemory.TOTAL_SETTING, "256m");
        try {
            EgressMemory.fromSettings();
        } catch (final IllegalArgumentException e) {
            assertEquals("core.egress.total.capacity.bytes=256m: not a number of bytes", e.getMessage());
            return;
        } finally {
            System.clearProperty(EgressMemory.TOTAL_SETTING);
        }
        assertFalse("taken", true);
    }

    @Test
    public void theDefaultsAre64And256() {
        final EgressMemory memory = EgressMemory.fromSettings();
        assertEquals(64L * MIB, memory.sessionLimitBytes());
        assertEquals(256L * MIB, memory.totalLimitBytes());
    }

    private static void refused(final long session, final long total, final String text) {
        try {
            new EgressMemory(session, total);
        } catch (final IllegalArgumentException e) {
            assertTrue(e.getMessage(), e.getMessage().contains(text));
            return;
        }
        assertFalse("taken: " + text, true);
    }

    private static long residentMib() throws Exception {
        for (final String line : Files.readAllLines(Path.of("/proc/self/status"))) {
            if (line.startsWith("VmRSS")) {
                return Long.parseLong(line.replaceAll("[^0-9]", "")) / 1024;
            }
        }
        throw new AssertionError("no VmRSS");
    }
}
