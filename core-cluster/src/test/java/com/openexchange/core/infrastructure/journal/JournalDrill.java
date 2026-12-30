// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import java.io.File;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;

/**
 * Test scope only: a journal writer that has its recording and stands still while its thread lives (the effect of an
 * archive that stopped taking the journal; one that opens no recording ends the start), and journals with a stuck limit of their own. As a main class it runs the production entry point
 * with the writers held while the file named by {@code -Djournal.drill.hold} exists: both, or the one whose role name
 * contains {@code -Djournal.drill.writer}.
 */
public final class JournalDrill {

    private JournalDrill() {
    }

    /** Writers built from now on take nothing while {@code gate} answers false; null restores the default. */
    public static void gate(final BooleanSupplier gate) {
        gateByRole(gate == null ? null : role -> gate.getAsBoolean());
    }

    /** As above, asked with the role name of the writer. */
    public static void gateByRole(final Predicate<String> gate) {
        JournalWriterAgent.installGateForDrill(gate);
    }

    /** A money journal that gives its writer {@code stuckLimitMs} on a full ring. */
    public static MoneyJournal money(final int ringBytes, final long stuckLimitMs) {
        return new MoneyJournal(ringBytes, stuckLimitMs);
    }

    /** An order journal that gives its writer {@code stuckLimitMs}. */
    public static OrderJournal order(final OrderJournalSettings settings, final long stuckLimitMs) {
        return new OrderJournal(settings, stuckLimitMs);
    }

    public static void main(final String[] args) {
        final File hold = new File(System.getProperty("journal.drill.hold"));
        final String writer = System.getProperty("journal.drill.writer", "");
        gateByRole(role -> !role.contains(writer) || !hold.exists());
        System.out.println("[journal drill] writers *" + writer + "* held while " + hold + " exists");
        com.openexchange.core.Main.main(args);
    }
}
