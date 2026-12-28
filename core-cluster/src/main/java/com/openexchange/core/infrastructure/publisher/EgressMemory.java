// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.publisher;

import java.util.ArrayDeque;
import java.util.BitSet;
import java.util.function.LongUnaryOperator;
import org.agrona.UnsafeApi;

/**
 * The off-heap memory of all egress queues of a member, with one bound for all of them and one for a single session.
 *
 * <p>Memory is handed out in segments of {@link #SEGMENT} bytes and {@link #heldBytes} counts whole segments, also a half
 * empty one: that is what a queue holds, not what is queued in it. A queue gives a segment back as soon as its last frame has
 * left.</p>
 *
 * <p>The segments are cut from chunks of {@link #CHUNK} bytes, the lowest free one first, so the upper chunks run empty first.
 * An empty chunk is freed. The size is chosen for that: the C library keeps what is freed in smaller pieces for itself (measured:
 * all 256 MiB of 64 KiB buffers stayed with the process), and hands a piece of this size back to the machine at once. A page
 * of a chunk that no segment has used costs nothing. The process therefore never uses more than the bound here.</p>
 *
 * <p>Transport state of one member: never replicated and never in a snapshot. Only the service thread touches it.</p>
 */
public final class EgressMemory {

    public static final int SEGMENT = 1 << 16;
    /** The C library maps every piece of this size or more on its own (DEFAULT_MMAP_THRESHOLD_MAX, 32 MiB on 64 bit). */
    static final int CHUNK = 1 << 25;
    /**
     * An empty first chunk is kept while no more than this was used of it. One frame for all sessions takes a segment in every
     * queue and the drain empties them all, so this must be at least the sessions of a member, else every message maps the
     * chunk again (measured: 1 us a message became 60). 128 covers the 100 sessions members are configured for; it does not
     * cover a CORE_MAX_CLIENT_SESSIONS above 128. It is 8 MiB that a member may keep, and what a larger burst took goes back.
     */
    static final int KEEP_SEGMENTS = 128;

    public static final String SESSION_SETTING = "core.egress.max.capacity.bytes";
    public static final String TOTAL_SETTING = "core.egress.total.capacity.bytes";
    static final long SESSION_DEFAULT = 64L << 20;
    public static final long TOTAL_DEFAULT = 256L << 20;

    private final class Chunk {
        final int segments;
        final long address;
        final BitSet used = new BitSet();
        int usedCount;
        int highest;

        Chunk(final int segments) {
            this.segments = segments;
            this.address = allocator.applyAsLong((long) segments * SEGMENT);
            chunksMapped++;
        }
    }

    /** One piece of memory in a queue: frames from {@link #read} to {@link #write}. */
    static final class Piece {
        long address;
        int segments;
        int read;
        int write;
        Piece next;
        private Chunk chunk;

        int capacity() {
            return segments * SEGMENT;
        }
    }

    private final long sessionLimit;
    private final int totalSegments;
    private final Chunk[] chunks;
    private final ArrayDeque<Piece> spare = new ArrayDeque<>();
    private final LongUnaryOperator allocator;
    private int heldSegments;
    private long chunksMapped;
    /** The size of the chunk the machine refused at the last {@link #take}, 0 when that was not the cause. */
    private long refusedBytes;

    public EgressMemory(final long sessionLimitBytes, final long totalLimitBytes) {
        this(sessionLimitBytes, totalLimitBytes, UnsafeApi::allocateMemory);
    }

    /** {@code allocator} answers a size with an address or throws OutOfMemoryError. */
    EgressMemory(final long sessionLimitBytes, final long totalLimitBytes, final LongUnaryOperator allocator) {
        if (sessionLimitBytes < SEGMENT || sessionLimitBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(SESSION_SETTING + "=" + sessionLimitBytes + ": must be from " + SEGMENT + " to "
                    + Integer.MAX_VALUE);
        }
        if (totalLimitBytes < sessionLimitBytes || totalLimitBytes / SEGMENT > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(TOTAL_SETTING + "=" + totalLimitBytes + ": must be at least " + SESSION_SETTING
                    + "=" + sessionLimitBytes);
        }
        this.allocator = allocator;
        this.sessionLimit = sessionLimitBytes;
        this.totalSegments = (int) (totalLimitBytes / SEGMENT);
        this.chunks = new Chunk[(totalSegments + CHUNK / SEGMENT - 1) / (CHUNK / SEGMENT)];
    }

    /** With the two system properties, or 64 MiB for a session and 256 MiB for all. Anything that is not a number is refused. */
    public static EgressMemory fromSettings() {
        return new EgressMemory(setting(SESSION_SETTING, SESSION_DEFAULT), setting(TOTAL_SETTING, TOTAL_DEFAULT));
    }

    private static long setting(final String name, final long otherwise) {
        final String v = System.getProperty(name);
        if (v == null) {
            return otherwise;
        }
        try {
            return Long.parseLong(v);
        } catch (final NumberFormatException e) {
            throw new IllegalArgumentException(name + "=" + v + ": not a number of bytes");
        }
    }

    public long sessionLimitBytes() {
        return sessionLimit;
    }

    public long totalLimitBytes() {
        return (long) totalSegments * SEGMENT;
    }

    /** What all queues hold together, in whole segments. */
    public long heldBytes() {
        return (long) heldSegments * SEGMENT;
    }

    /** What is taken from the machine at most now: the used part of every chunk that is not freed. */
    long touchedBytes() {
        long n = 0;
        for (final Chunk c : chunks) {
            n += c == null ? 0 : c.highest;
        }
        return n * SEGMENT;
    }

    /** Chunks taken from the machine since the start. */
    long chunksMapped() {
        return chunksMapped;
    }

    /** Why the last frame found no room although its session is within its own bound, for the log. */
    public String noRoom() {
        return refusedBytes == 0 ? "all sessions together at " + totalLimitBytes() + "B"
                : "the machine has no memory: " + refusedBytes + "B refused while all sessions together hold " + heldBytes() + "B of "
                        + totalLimitBytes() + "B";
    }

    static int segmentsFor(final int bytes) {
        return (int) (((long) bytes + SEGMENT - 1) / SEGMENT);
    }

    /** A piece of {@code n} segments in a row, or null when there is no room for it: {@link #noRoom} says why. */
    Piece take(final int n) {
        refusedBytes = 0;
        if (n > totalSegments - heldSegments) {
            return null;
        }
        for (int i = 0; i < chunks.length; i++) {
            Chunk c = chunks[i];
            if (c == null) {
                final int size = Math.min(CHUNK / SEGMENT, totalSegments - i * (CHUNK / SEGMENT));
                if (n > size) {
                    continue;
                }
                try {
                    c = chunks[i] = new Chunk(size);
                } catch (final OutOfMemoryError none) {
                    refusedBytes = (long) size * SEGMENT;
                    return null; // the machine has less than the bound: the same answer as at the bound
                }
            }
            final int at = c.segments - c.usedCount < n ? -1 : firstRun(c, n);
            if (at >= 0) {
                c.used.set(at, at + n);
                c.usedCount += n;
                c.highest = Math.max(c.highest, at + n);
                heldSegments += n;
                final Piece p = spare.isEmpty() ? new Piece() : spare.pop();
                p.address = c.address + (long) at * SEGMENT;
                p.segments = n;
                p.read = p.write = 0;
                p.next = null;
                p.chunk = c;
                return p;
            }
        }
        return null;
    }

    private static int firstRun(final Chunk c, final int n) {
        for (int at = c.used.nextClearBit(0); at + n <= c.segments; ) {
            final int end = c.used.nextSetBit(at);
            if (end < 0 || end - at >= n) {
                return at;
            }
            at = c.used.nextClearBit(end);
        }
        return -1;
    }

    void give(final Piece p) {
        final Chunk c = p.chunk;
        final int at = (int) ((p.address - c.address) / SEGMENT);
        c.used.clear(at, at + p.segments);
        c.usedCount -= p.segments;
        heldSegments -= p.segments;
        if (c.usedCount == 0 && (c != chunks[0] || c.highest > KEEP_SEGMENTS)) {
            for (int i = 0; i < chunks.length; i++) {
                if (chunks[i] == c) {
                    chunks[i] = null;
                }
            }
            UnsafeApi.freeMemory(c.address);
        }
        p.address = 0;
        p.next = null;
        p.chunk = null;
        if (spare.size() < 1_024) {
            spare.push(p);
        }
    }
}
