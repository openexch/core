// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

/** Whether the exchange is held or sealed (money-schema ExchangeState); the codes equal the wire values. */
public enum ExchangeState {
    OPEN(0),
    HELD(1),
    SEALED(2);

    private final int code;

    ExchangeState(final int code) {
        this.code = code;
    }

    public int code() {
        return code;
    }

    public static ExchangeState fromCode(final int code) {
        for (final ExchangeState v : values()) {
            if (v.code == code) {
                return v;
            }
        }
        return null;
    }
}
