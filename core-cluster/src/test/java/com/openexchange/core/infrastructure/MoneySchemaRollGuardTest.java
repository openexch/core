// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure;

import com.openexchange.core.infrastructure.generated.OrderEventBatchEncoder;
import com.openexchange.core.infrastructure.generated.OrderEventEncoder;
import com.openexchange.core.infrastructure.generated.OrderEventsPageEncoder;
import com.openexchange.core.infrastructure.journal.OrderJournal;
import com.openexchange.core.infrastructure.orderjournal.generated.OrderJournalEventEncoder;
import com.openexchange.core.infrastructure.persistence.CoreMemberCompat;
import com.openexchange.core.infrastructure.publisher.OrderEventRecordCodec;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;

/**
 * The replay ring and the order journal write bytes whose length follows this jar's OrderEvent, not the recorded wire
 * ceiling: two jars whose OrderEvent differs write different replicated bytes for one log. Until the ring and the
 * journal are encoded at the recorded ceiling, a schema bump that changes OrderEvent or the order journal record
 * cannot roll: it is a genesis bump. This test makes that a build failure unless the bump is declared, which is done
 * by exactly two edits in the same commit: a new member-compat generation ({@link CoreMemberCompat#MEMBER_COMPAT})
 * and its row in {@link #PINS}.
 *
 * <p>Each row pins, in order: the OrderEvent block, the OrderEventBatch (103) and OrderEventsPage (115) entries, the
 * order journal block, the ring record and the journal's body copy length.</p>
 */
public class MoneySchemaRollGuardTest {

    /** One row per member-compat generation. */
    static final Map<Integer, int[]> PINS = Map.of(
            1, new int[] {167, 167, 167, 208, 167, 151},
            2, new int[] {192, 192, 192, 232, 192, 151},
            3, new int[] {192, 192, 192, 232, 192, 151},
            4, new int[] {192, 192, 192, 232, 192, 151},
            6, new int[] {192, 192, 192, 232, 192, 151},
            7, new int[] {192, 192, 192, 232, 192, 151},
            8, new int[] {192, 192, 192, 232, 192, 151},
            9, new int[] {192, 192, 192, 232, 192, 151},
            10, new int[] {192, 192, 192, 232, 192, 151});

    private static final String[] NAMES = {"OrderEvent", "the OrderEventBatch entry", "the OrderEventsPage entry",
            "the order journal record", "the replay ring record", "the order journal body copy"};

    /** The lengths this build compiles, in the order of a {@link #PINS} row. */
    static int[] build() {
        return new int[] {OrderEventEncoder.BLOCK_LENGTH, OrderEventBatchEncoder.EventsEncoder.sbeBlockLength(),
                OrderEventsPageEncoder.EventsEncoder.sbeBlockLength(), OrderJournalEventEncoder.BLOCK_LENGTH,
                OrderEventRecordCodec.RECORD_BYTES, OrderJournal.BODY_COPY_LENGTH};
    }

    /** The failures of {@code built} against the row of {@code generation}, empty when they agree. */
    static List<String> failures(final int generation, final int[] built) {
        final int[] pinned = PINS.get(generation);
        if (pinned == null) {
            return List.of("member-compat generation " + generation + " has no row: a bump that changes OrderEvent or"
                    + " the order journal record is a genesis bump; add the generation's row");
        }
        final List<String> out = new ArrayList<>();
        for (int i = 0; i < pinned.length; i++) {
            if (built[i] != pinned[i]) {
                out.add(NAMES[i] + " is " + built[i] + " bytes, generation " + generation + " pins " + pinned[i]
                        + ": a bump that changes OrderEvent or the order journal record is a genesis bump until"
                        + " rolling schema bumps are supported; declare it (new member-compat generation and a new row)"
                        + " or revert the change");
            }
        }
        return out;
    }

    @Test
    public void theBuildEqualsTheRowOfItsGeneration() {
        final List<String> f = failures(CoreMemberCompat.MEMBER_COMPAT.generation(), build());
        assertEquals(String.join("\n", f), List.of(), f);
    }

    /** Negative control: this build with the generation left at 1 fails, naming the OrderEvent length first. */
    @Test
    public void negativeControlTheChangeWithTheGenerationLeftAtOneFails() {
        final List<String> f = failures(1, build());
        assertEquals(f.toString(), 5, f.size());
        assertEquals("OrderEvent is 192 bytes, generation 1 pins 167: a bump that changes OrderEvent or the order"
                + " journal record is a genesis bump until rolling schema bumps are supported; declare it (new"
                + " member-compat generation and a new row) or revert the change", f.get(0));
    }

    /** Negative control: a generation with no row fails by name. */
    @Test
    public void negativeControlAGenerationWithoutARowFails() {
        assertEquals(List.of("member-compat generation 999 has no row: a bump that changes OrderEvent or the order"
                + " journal record is a genesis bump; add the generation's row"), failures(999, build()));
    }
}
