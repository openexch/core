// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.publisher;

import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * The frames of one session in order, in pieces of {@link EgressMemory}. A frame is copied in, is never split, and stays until
 * a consumer has taken it; an empty queue holds nothing. Only the service thread touches it.
 */
final class EgressFrames {

    /** Takes the frame, or returns false: it and every frame behind it stay. The bytes are valid during the call only. */
    interface Consumer {
        boolean onFrame(MutableDirectBuffer buffer, int offset, int length);
    }

    private static final int HEAD = Integer.BYTES;

    private final EgressMemory memory;
    private final UnsafeBuffer in = new UnsafeBuffer(0, 0);
    private final UnsafeBuffer out = new UnsafeBuffer(0, 0);
    private EgressMemory.Piece first;
    private EgressMemory.Piece last;
    private long held;
    private long size;

    EgressFrames(final EgressMemory memory) {
        this.memory = memory;
    }

    boolean isEmpty() {
        return first == null;
    }

    /** Bytes of the queued frames, each with its length and rounded up to 8. */
    long size() {
        return size;
    }

    /** Bytes of the memory it holds, in whole segments. */
    long held() {
        return held;
    }

    /** Whether a frame of {@code length} would take this queue over the bound of one session. */
    boolean full(final int length) {
        return needs(length) && held + newBytes(length) > memory.sessionLimitBytes();
    }

    /** @return false when the memory of all sessions has no room for it; nothing changed. */
    boolean append(final DirectBuffer buffer, final int offset, final int length) {
        final int record = BitUtil.align(HEAD + length, Long.BYTES);
        if (needs(length)) {
            final EgressMemory.Piece p = memory.take(EgressMemory.segmentsFor(record));
            if (p == null) {
                return false;
            }
            held += p.capacity();
            if (last == null) {
                first = p;
            } else {
                last.next = p;
            }
            last = p;
            in.wrap(p.address, p.capacity());
        }
        in.putInt(last.write, length);
        in.putBytes(last.write + HEAD, buffer, offset, length);
        last.write += record;
        size += record;
        return true;
    }

    private boolean needs(final int length) {
        return last == null || last.write + BitUtil.align(HEAD + length, Long.BYTES) > last.capacity();
    }

    private static long newBytes(final int length) {
        return (long) EgressMemory.segmentsFor(BitUtil.align(HEAD + length, Long.BYTES)) * EgressMemory.SEGMENT;
    }

    /** Hand over up to {@code limit} frames, oldest first. @return the bytes that left, counted as in {@link #size}. */
    int consume(final Consumer consumer, final int limit) {
        int bytes = 0;
        for (int i = 0; i < limit && first != null; i++) {
            final EgressMemory.Piece p = first;
            if (out.addressOffset() != p.address || out.capacity() != p.capacity()) {
                out.wrap(p.address, p.capacity());
            }
            final int length = out.getInt(p.read);
            if (!consumer.onFrame(out, p.read + HEAD, length)) {
                break;
            }
            final int record = BitUtil.align(HEAD + length, Long.BYTES);
            p.read += record;
            size -= record;
            bytes += record;
            if (p.read == p.write) {
                dropFirst();
            }
        }
        return bytes;
    }

    void clear() {
        while (first != null) {
            dropFirst();
        }
        size = 0;
    }

    private void dropFirst() {
        final EgressMemory.Piece p = first;
        first = p.next;
        if (first == null) {
            last = null;
        }
        held -= p.capacity();
        memory.give(p);
    }
}
