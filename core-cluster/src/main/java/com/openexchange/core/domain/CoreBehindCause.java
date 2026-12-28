// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

/** What proved that this core lost a part of its log (money-schema CoreBehindCause). Codes equal the wire values. */
public enum CoreBehindCause {
    NONE(0),
    /** A match entry names an order id this core skipped or has not given out yet. */
    UNKNOWN_ORDER(1),
    /**
     * The match engine executed a command of a known order that this core has not sent: an outcome carries a higher attempt,
     * or its last attempt with another kind, or a trade names a newer leg while no create or amend of the order is pending.
     */
    NEWER_ATTEMPT(2),
    /** The money database holds a record from before a check that this core never wrote. */
    MONEY_AHEAD(3),
    /** The match engine reports the book of a market that this core does not have, or has with another row. */
    UNKNOWN_MARKET(4);

    private final int code;

    CoreBehindCause(final int code) {
        this.code = code;
    }

    public int code() {
        return code;
    }

    /** The value for a code, or null when the code is outside this build's range. */
    public static CoreBehindCause fromCode(final int code) {
        for (final CoreBehindCause v : values()) {
            if (v.code == code) {
                return v;
            }
        }
        return null;
    }
}
