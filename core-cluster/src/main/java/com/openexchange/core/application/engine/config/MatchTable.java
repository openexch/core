// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.config;

/**
 * What the size of the matching engine's table ({@code commandLedgerCapacity}, recorded at its genesis and never changed)
 * allows here. The matching engine bounds two things with that one number:
 *
 * <ul>
 *   <li><b>Resting orders.</b> One for each order in a book. An iceberg has only its visible slice there, an amend takes the
 *       old leg out in the command that places the new one, and an armed stop is not there at all. A create that finds no
 *       place is refused for good (BOOK_FULL), also a stop that has just fired: its user loses the order.</li>
 *   <li><b>Command numbers.</b> One for each create, cancel and amend, from its answer until this core releases it. A command
 *       that finds no place is answered CAPACITY and waits; nothing is lost.</li>
 * </ul>
 *
 * <p>Every order that can rest there has a place of {@code maxOpenOrders} here, from its create until the matching engine has
 * confirmed that it forgot the order ({@code OrderEngine.openOrderPlaces}). So {@code maxOpenOrders} up to the size of the
 * table is enough for the first. The bound is lower because of the second: order entry closes for everybody at the high mark
 * (gate reason ME_CAPACITY), and one trade can fire every stop at once, each with one command. With {@code maxOpenOrders}
 * below that same mark, one command for every open order does not close it. When it closes, nothing is lost, and it
 * opens again by itself.</p>
 */
public final class MatchTable {

    /** The high mark, 80 percent: the one number for the gate and for the limits record. */
    private static final long HIGH_PARTS = 4;
    private static final long HIGH_OF = 5;

    private MatchTable() {
    }

    /** Whether {@code used} places of a table of {@code capacity} are at the mark that closes order entry, or above it. */
    public static boolean high(final long used, final long capacity) {
        return HIGH_OF * used >= HIGH_PARTS * capacity;
    }

    /** Whether a limits record may name {@code maxOpenOrders} beside a table of {@code capacity}. */
    public static boolean holds(final int maxOpenOrders, final long capacity) {
        return !high(maxOpenOrders, capacity);
    }
}
