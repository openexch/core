// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import org.junit.Test;

import java.lang.reflect.Field;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** The service tells the session lines and the watch on the match engine's clock when it is live. */
public class LiveMemberTest {

    private static Field field(final Object owner, final String name) throws ReflectiveOperationException {
        final Field f = owner.getClass().getDeclaredField(name);
        f.setAccessible(true);
        return f;
    }

    @Test
    public void bothFollowTheService() throws Exception {
        final CoreClusteredService service = new CoreClusteredService();
        final Object log = service.engine().sessionLog();
        final Object clock = service.engine().orders().matchClock();
        for (final Object watched : new Object[] {log, clock}) {
            field(service, "isLeader").setBoolean(service, false);
            assertFalse("no election seen: it replays", ((BooleanSupplier) field(watched, "live").get(watched)).getAsBoolean());
            field(service, "isLeader").setBoolean(service, true);
            assertTrue(((BooleanSupplier) field(watched, "live").get(watched)).getAsBoolean());
        }
    }
}
