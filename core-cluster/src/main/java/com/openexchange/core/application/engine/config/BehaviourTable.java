// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.config;

import java.util.Arrays;

/**
 * The one table of what each core behaviour writes, and which member level brought it. A frame or a journal record is
 * written in the version of the RECORDED behaviour, never in the newest version this build happens to carry: during a
 * rolling update two builds apply the same log and must write the same bytes until the switch is in the log.
 *
 * <p>A new behaviour is a new row at the end: its number is one above the last, its level the release that carries it
 * for the first time. Each version named here needs its own writer ({@code CoreEventPublisher}, {@code OrderJournal},
 * {@code MoneyJournal}); a version without one is refused when it is selected.</p>
 *
 * <p>Inside one member generation a row, behaviour or wire version, is never dropped: a build takes a value it does not
 * know for one that a higher level brought.</p>
 *
 * <p>Instances are immutable. The production table is {@link #CURRENT}; a test passes its own through a
 * package-private seam of {@link CoreConfigStateMachine}, nothing in the environment can.</p>
 */
public final class BehaviourTable {

    /** The member generation of this build: changes only with a clean genesis. */
    public static final int MEMBER_GENERATION = 10;
    /** The member level of this build inside its generation. */
    public static final int MEMBER_LEVEL = 0;

    /**
     * One behaviour.
     *
     * @param behaviour    the behaviour version a CoreConfig records
     * @param sinceLevel   the member level of the first build that runs it
     * @param moneyEgress  the money schema version its egress frames are written in; also the highest wire ceiling
     *                     that a build of that level decodes
     * @param orderJournal the order journal schema version of its records
     * @param moneyJournal the money journal schema version of its records
     */
    public record Row(int behaviour, int sinceLevel, int moneyEgress, int orderJournal, int moneyJournal) {
    }

    /** What this build runs. */
    public static final BehaviourTable CURRENT = new BehaviourTable(MEMBER_LEVEL, new Row(5, 0, 15, 2, 3));

    private final int memberLevel;
    private final Row[] rows;

    /** @param memberLevel the level of the build that carries these rows */
    BehaviourTable(final int memberLevel, final Row... rows) {
        if (rows.length == 0) {
            throw new IllegalArgumentException("a build runs at least one behaviour");
        }
        for (int i = 0; i < rows.length; i++) {
            final Row r = rows[i];
            if (r.sinceLevel() < 0 || r.sinceLevel() > memberLevel) {
                throw new IllegalArgumentException("behaviour " + r.behaviour() + " since level " + r.sinceLevel()
                        + " in a build of level " + memberLevel);
            }
            if (i > 0 && (r.behaviour() != rows[i - 1].behaviour() + 1 || r.sinceLevel() < rows[i - 1].sinceLevel()
                    || r.moneyEgress() < rows[i - 1].moneyEgress())) {
                throw new IllegalArgumentException("behaviour " + r.behaviour() + " does not follow "
                        + rows[i - 1].behaviour());
            }
        }
        this.memberLevel = memberLevel;
        this.rows = rows.clone();
    }

    public int memberLevel() {
        return memberLevel;
    }

    public Row newest() {
        return rows[rows.length - 1];
    }

    public Row oldest() {
        return rows[0];
    }

    public boolean runs(final long behaviour) {
        return behaviour >= oldest().behaviour() && behaviour <= newest().behaviour();
    }

    /**
     * The row of a recorded behaviour; 0 (nothing recorded yet) is the oldest, which every build of the generation has:
     * members on two builds write the same before a genesis, and a sender that answers in the version it received is
     * understood by all of them.
     *
     * @throws IllegalStateException for a behaviour this build does not run
     */
    public Row row(final long behaviour) {
        if (behaviour == 0) {
            return oldest();
        }
        if (!runs(behaviour)) {
            throw new IllegalStateException("core behaviour " + behaviour + " is not in this build's table "
                    + Arrays.toString(behaviours()));
        }
        return rows[(int) (behaviour - oldest().behaviour())];
    }

    /** The highest money wire version this build decodes. */
    public int maxWire() {
        return newest().moneyEgress();
    }

    /** The member level that brought money wire version {@code wire} (at most {@link #maxWire()}). */
    int wireSinceLevel(final long wire) {
        for (final Row r : rows) {
            if (r.moneyEgress() >= wire) {
                return r.sinceLevel();
            }
        }
        throw new IllegalStateException("money wire version " + wire + " is above this build's " + maxWire());
    }

    /** The behaviours this build runs, ascending. */
    public int[] behaviours() {
        final int[] out = new int[rows.length];
        for (int i = 0; i < out.length; i++) {
            out[i] = rows[i].behaviour();
        }
        return out;
    }

    /** Every row, ascending. */
    public Row[] rows() {
        return rows.clone();
    }
}
