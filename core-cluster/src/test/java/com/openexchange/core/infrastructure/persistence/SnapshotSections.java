// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import org.agrona.DirectBuffer;

/** Finds a section of a snapshot payload by its id, for tests that change one field of an image. */
public final class SnapshotSections {

    private SnapshotSections() {
    }

    /** Where the body of section {@code id} starts in the payload at {@code payload}. */
    public static int body(final DirectBuffer image, final int payload, final short id) {
        int p = payload + 8 * 8 + 1 + 1; // tag, seven scalars, flags, cluster time unit
        final int sections = image.getInt(p);
        p += 4;
        for (int i = 0; i < sections; i++) {
            if (image.getShort(p) == id) {
                return p + 6;
            }
            p += 6 + image.getInt(p + 2);
        }
        throw new AssertionError("no section " + id + " in the image");
    }

    /** The first account's available amount of asset 0; its locked amount follows. */
    public static int firstAvailable(final DirectBuffer image, final int payload) {
        return body(image, payload, BalanceSnapshotCodec.SECTION_ACCOUNTS) + 4 + 8 + 4; // count, userId, asset count
    }
}
