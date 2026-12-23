// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

/** Who tripped a market's circuit breaker; {@link #NONE} exactly while it is not tripped. Codes are wire codes. */
public enum HaltedBy {
    NONE(0),
    OPERATOR(1),
    /** Reserved: nothing sets it yet. */
    AUTOMATIC(2);

    private static final HaltedBy[] BY_CODE = values();

    private final int code;

    HaltedBy(final int code) {
        this.code = code;
    }

    public int code() {
        return code;
    }

    /** The value of a code, or null for one this build does not know. */
    public static HaltedBy fromCode(final int code) {
        return code >= 0 && code < BY_CODE.length ? BY_CODE[code] : null;
    }
}
