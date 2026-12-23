// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

/** Why one entry of a ReferencePrices frame was refused, in the order the rules are judged. Codes are wire codes. */
public enum ReferencePriceRefusal {
    /** Accepted. */
    NONE(0),
    UNKNOWN_MARKET(1),
    OFF(2),
    WRONG_SOURCE(3),
    OUT_OF_BAND(4),
    AHEAD_OF_TIME(5),
    TOO_OLD(6),
    NOT_FOLLOWED(7),
    NOT_NEWER(8),
    /** The price is more than one step from the stored one and waits for its confirmations. */
    STEP_PENDING(9);

    private final int code;

    ReferencePriceRefusal(final int code) {
        this.code = code;
    }

    public int code() {
        return code;
    }
}
