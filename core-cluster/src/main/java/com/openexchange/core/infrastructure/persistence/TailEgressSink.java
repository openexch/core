// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import org.agrona.MutableDirectBuffer;

/**
 * The tail's egress: events the applier emits while the tail runs are counted and dropped,
 * exactly what a follower does with CM-replayed frames; nothing reaches {@code egressBySessionId} or a publication.
 */
final class TailEgressSink implements CoreEventPublisher.Egress {
    private long discarded;
    private long bytes;

    @Override
    public void emit(final MutableDirectBuffer buffer, final int offset, final int length, final int channel,
                     final CoreEventPublisher.Routing routing) {
        discarded++;
        bytes += length;
    }

    long discarded() {
        return discarded;
    }

    long bytes() {
        return bytes;
    }
}
