// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.config;

/**
 * The match engine behaviours this build can follow, and the member level of the core that brought each one. A new match
 * behaviour is a new level here, at the release whose core knows its outcomes for the first time.
 *
 * <p>The match engine switches through its journal, so every member judges the same entry, and two builds of one rolling
 * update must judge it alike. What is judged is therefore the build that leads the term, which is in the log, and never
 * only this one. Immutable.</p>
 */
public final class MatchBehaviours {

    /** What this build follows. */
    public static final MatchBehaviours CURRENT = new MatchBehaviours(BehaviourTable.MEMBER_LEVEL, 2, 0);

    /** What to do with a record that begins a behaviour. */
    public enum Verdict {
        ACCEPT,
        /** No member of this term may take it. */
        REFUSE,
        /** Not known here, while the term's leader is a newer build: this member cannot know what the others do. */
        STOP
    }

    private final int memberLevel;
    private final int oldest;
    private final int[] sinceLevel;

    /**
     * @param memberLevel the level of the build that carries this table
     * @param oldest      the first behaviour it follows
     * @param sinceLevel  the level that brought {@code oldest}, and each one after it
     */
    public MatchBehaviours(final int memberLevel, final int oldest, final int... sinceLevel) {
        if (sinceLevel.length == 0) {
            throw new IllegalArgumentException("a build follows at least one match behaviour");
        }
        this.memberLevel = memberLevel;
        this.oldest = oldest;
        this.sinceLevel = sinceLevel.clone();
    }

    public boolean knows(final long behaviour) {
        return behaviour >= oldest && behaviour < oldest + (long) sinceLevel.length;
    }

    /** The behaviours this build follows, as a bitmask: bit v-1 for version v. */
    public long bitmask() {
        long mask = 0;
        for (int i = 0; i < sinceLevel.length; i++) {
            mask |= 1L << (oldest + i - 1);
        }
        return mask;
    }

    /** The verdict on a record that begins {@code behaviour} in a term led by a build of {@code termLevel}. */
    public Verdict judge(final long behaviour, final int termLevel) {
        if (!knows(behaviour)) {
            return termLevel > memberLevel ? Verdict.STOP : Verdict.REFUSE;
        }
        return termLevel >= sinceLevel[(int) (behaviour - oldest)] ? Verdict.ACCEPT : Verdict.REFUSE;
    }
}
