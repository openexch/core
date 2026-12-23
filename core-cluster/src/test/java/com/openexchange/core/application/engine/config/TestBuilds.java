// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.config;

import com.openexchange.cluster.MemberCompat;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.order.TestDispatchRules;

/** Stand-ins for a later build, through the package-private seam of the config machine; nothing in production reaches it. */
public final class TestBuilds {

    /** The release after this one: it brings behaviour 6, with the wire of 5. */
    public static final BehaviourTable NEXT = new BehaviourTable(1, row(5, 0, 14), row(6, 1, 14));
    /** The release after this one, when it also brings money wire 15. */
    public static final BehaviourTable NEXT_WIRE = new BehaviourTable(1, row(5, 0, 14), row(6, 1, 15));

    private TestBuilds() {
    }

    public static BehaviourTable.Row row(final int behaviour, final int sinceLevel, final int wire) {
        return new BehaviourTable.Row(behaviour, sinceLevel, wire, 2, 2);
    }

    /** The build whose newest money wire version is {@code wire}: this one's 14, or the next one's 15. */
    public static BehaviourTable ofWire(final int wire) {
        return switch (wire) {
            case 14 -> BehaviourTable.CURRENT;
            case 15 -> NEXT_WIRE;
            default -> throw new IllegalArgumentException("no stand-in build of money wire " + wire);
        };
    }

    /** {@code engine} runs in a build with {@code table}; a later one also has a dispatch rule for its behaviour. */
    public static void install(final CoreEngine engine, final BehaviourTable table) {
        engine.coreConfig().useTable(table);
        if (table != BehaviourTable.CURRENT) {
            TestDispatchRules.sixSendsWhatFiveDoes(engine);
        }
    }

    /** The next term event of the log: a leader of this generation at {@code level}. */
    public static void term(final CoreConfigStateMachine sm, final int level) {
        sm.leadershipTerm(sm.termLogPosition() + 1, appVersion(level));
    }

    /** {@code engine} runs in a build with {@code table}, in a term led by the same build. */
    public static void standIn(final CoreEngine engine, final BehaviourTable table) {
        install(engine, table);
        term(engine.coreConfig(), table.memberLevel());
    }

    public static int appVersion(final int level) {
        return MemberCompat.of(BehaviourTable.MEMBER_GENERATION, level).appVersion();
    }
}
