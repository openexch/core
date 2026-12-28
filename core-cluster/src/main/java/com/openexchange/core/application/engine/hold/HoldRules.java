// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.hold;

import com.openexchange.core.domain.ExchangeState;

/**
 * What a held and what a sealed exchange does with each ingress template: the one table. A template without a row is
 * refused in both, so a new command cannot move money there by being forgotten; a test fails on it.
 *
 * <p>While HELD the entries of the match engine are applied. A command sent before the hold cannot be called back, its
 * trades have changed the book, and the feed admits no gap. Nothing new is sent, so they come to an end.</p>
 */
public final class HoldRules {

    public enum Verdict {
        /** As in an open exchange. */
        SERVE,
        /** The engine decides: it repeats a stored decision, or takes a part of the command, before it refuses. */
        ENGINE,
        /** Refused with an answer. */
        REFUSE,
        /** Counted, without an answer. */
        DROP
    }

    private static final int TEMPLATES = 256;
    private static final Verdict[] HELD = new Verdict[TEMPLATES];
    private static final Verdict[] SEALED = new Verdict[TEMPLATES];
    /** Commands answered by AdminAck; every other refusal is an OrderReject that names the template. */
    private static final boolean[] ADMIN_ACK = new boolean[TEMPLATES];

    static {
        // money and orders: a repeat of a decided request id keeps its answer
        for (final int t : new int[] {1, 2, 50, 51, 52, 90}) {
            row(t, Verdict.ENGINE, Verdict.ENGINE);
        }
        // the match engine's entries
        for (final int t : new int[] {61, 62, 63, 64, 67, 68, 69}) {
            row(t, Verdict.SERVE, Verdict.DROP);
        }
        // quotes and outside prices: they move nothing, and no order fires while a gate reason is set
        row(60, Verdict.SERVE, Verdict.DROP);
        row(81, Verdict.SERVE, Verdict.DROP);
        // the ways out of what keeps a seal waiting
        row(66, Verdict.SERVE, Verdict.REFUSE);
        row(76, Verdict.SERVE, Verdict.REFUSE);
        row(84, Verdict.SERVE, Verdict.REFUSE);
        row(83, Verdict.SERVE, Verdict.SERVE); // may prove that this core is older, also after the seal
        // operation
        row(73, Verdict.ENGINE, Verdict.REFUSE); // SUSPENDED only closes further; OPEN is refused
        row(70, Verdict.ENGINE, Verdict.ENGINE); // an equal config stays DUPLICATE
        for (final int t : new int[] {71, 72, 79, 82}) { // 79: a lock moves no money, and is decided before the lift
            row(t, Verdict.SERVE, Verdict.REFUSE);
        }
        row(77, Verdict.ENGINE, Verdict.REFUSE); // higher bounds only: a full exchange gets room before the lift
        for (final int t : new int[] {32, 74, 78}) {
            row(t, Verdict.REFUSE, Verdict.REFUSE);
        }
        // sessions and queries
        for (final int t : new int[] {7, 53, 54, 55, 56, 65, 80, 85, 86, 89}) {
            row(t, Verdict.SERVE, Verdict.SERVE);
        }
        // the hold and the seal answer for themselves
        row(87, Verdict.ENGINE, Verdict.ENGINE);
        row(88, Verdict.ENGINE, Verdict.ENGINE);
        for (final int t : new int[] {66, 70, 71, 72, 73, 74, 76, 77, 78, 79, 82, 84, 87, 88}) {
            ADMIN_ACK[t] = true;
        }
    }

    private HoldRules() {
    }

    private static void row(final int templateId, final Verdict held, final Verdict sealed) {
        HELD[templateId] = held;
        SEALED[templateId] = sealed;
    }

    /** Does the table name {@code templateId}? */
    public static boolean hasRow(final int templateId) {
        return HELD[templateId] != null;
    }

    public static Verdict verdict(final ExchangeState state, final int templateId) {
        if (state == ExchangeState.OPEN) {
            return Verdict.SERVE;
        }
        final Verdict v = (state == ExchangeState.HELD ? HELD : SEALED)[templateId];
        return v == null ? Verdict.REFUSE : v;
    }

    public static boolean answeredByAdminAck(final int templateId) {
        return ADMIN_ACK[templateId];
    }
}
