// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

/** What proved that this core lost a part of its log (money-schema CoreBehindCause). Codes equal the wire values. */
public enum CoreBehindCause {
    NONE(0),
    /** A match entry names an order id this core skipped or has not given out yet. */
    UNKNOWN_ORDER(1),
    /** An outcome of a known order carries a higher attempt than this core has sent. */
    NEWER_ATTEMPT(2),
    /** The money database holds a record from before a check that this core never wrote. */
    MONEY_AHEAD(3);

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
