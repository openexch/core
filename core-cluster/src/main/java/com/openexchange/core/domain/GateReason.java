// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

/**
 * Why an order-entry gate is in its state (money-schema GateReason). Codes equal the wire values, so the publisher maps by
 * {@link #code()}. v7 adds ME_LEG_LIVE 7 and ME_BEHAVIOR 8, set by the release
 * rules under behaviour v3; below v3 nothing sets them. v14 adds the three reasons of the start check and
 * NO_MATCHING.
 */
public enum GateReason {
    ADMIN(0),
    RETENTION_BUDGET(1),
    BRIDGE_HALT(2),
    RECOVERY(3),
    ME_CAPACITY(4),
    GENESIS(5),
    APPLY_FAULT(6),
    /** v7: set under behaviour v3. */
    ME_LEG_LIVE(7),
    /** v7: set under behaviour v3. */
    ME_BEHAVIOR(8),
    /** v14, global gate only: a check after a leader change is open. */
    START_CHECK(9),
    /** v14, global gate only: this core lost a part of its log that its match engine or money database still has. */
    CORE_BEHIND(10),
    /** v14, global gate only: the match engine reports a journal head below this core's cursor. */
    MATCH_BEHIND(11),
    /** v14, global gate only: no forwarder or no bridge has been registered for a while. 12 is reserved. */
    NO_MATCHING(13);

    private final int code;

    GateReason(final int code) {
        this.code = code;
    }

    public int code() {
        return code;
    }

    public static GateReason fromCode(final int code) {
        for (final GateReason v : values()) {
            if (v.code == code) {
                return v;
            }
        }
        return null;
    }
}
