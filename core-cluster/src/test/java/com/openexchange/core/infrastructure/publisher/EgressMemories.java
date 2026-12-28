// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.publisher;

/** Egress memory for the service tests of the other package. */
public final class EgressMemories {

    private EgressMemories() {
    }

    /** The default bounds on a machine that refuses the chunk after the first {@code given} ones, that one time. */
    public static EgressMemory refusingAfter(final int given) {
        final int[] calls = {0};
        return new EgressMemory(EgressMemory.SESSION_DEFAULT, EgressMemory.TOTAL_DEFAULT, size -> {
            if (calls[0]++ == given) {
                throw new OutOfMemoryError("test");
            }
            return org.agrona.UnsafeApi.allocateMemory(size);
        });
    }
}
