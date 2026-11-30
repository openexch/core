// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import org.junit.Test;

/**
 * The rows of the v3 AMEND outcome table that exist only under behaviour 3 (RELEASED, INVALID): a replace that names a
 * new clientOrderId aborts through them like through REJECTED. The fixture is {@link ReplaceClientIdLifecycleTest}'s.
 */
public class ReplaceClientIdV3RowsTest {

    @Test
    public void abortedByReleasedOrInvalid() {
        new ReplaceClientIdLifecycleTest(3).abortedByReleasedOrInvalid();
    }
}
