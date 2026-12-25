// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;

/** The dispatch rules of a stand-in later build, through the package-private seam of the order engine. */
public final class TestDispatchRules {

    private TestDispatchRules() {
    }

    /** Behaviour 6 sends the commands of behaviour 5; every other behaviour as this build has it. */
    public static void sixSendsWhatFiveDoes(final CoreEngine engine) {
        engine.orders().useDispatchRules(behaviour -> DispatchRule.of(behaviour == 6 ? 5 : behaviour));
    }
}
