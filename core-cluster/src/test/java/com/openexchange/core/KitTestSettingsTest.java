// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core;

import org.junit.Test;

import java.util.Map;

import static org.junit.Assert.assertEquals;

/**
 * The surefire system properties of the root pom (what the in-JVM members read) equal {@link KitTestSettings} (what
 * the child processes get as environment), and {@link KitTestSettings#restore} puts a changed one back.
 */
public class KitTestSettingsTest {

    @Test
    public void theSurefirePropertiesAreTheKitTestSettings() {
        for (final Map.Entry<String, String> e : KitTestSettings.MEMBER.entrySet()) {
            if (KitTestSettings.MEMBER_AUTH.contains(e.getKey())) {
                continue; // the member's auth, not a kit setting: TestAuth.memberEnv() holds it for in-JVM members
            }
            assertEquals(e.getKey(), e.getValue(), System.getProperty(KitTestSettings.property(e.getKey())));
        }
        assertEquals("cluster.port.stride", "0", System.getProperty("cluster.port.stride"));
    }

    @Test
    public void restorePutsTheTestValueBack() {
        System.setProperty("journal.retention.order", "readers");
        System.setProperty("cluster.port.stride", "100");
        System.setProperty("core.kit.test.settings.other", "x");
        KitTestSettings.restore("journal.retention.order");
        KitTestSettings.restore("cluster.port.stride");
        KitTestSettings.restore("core.kit.test.settings.other");
        assertEquals("off", System.getProperty("journal.retention.order"));
        assertEquals("0", System.getProperty("cluster.port.stride"));
        assertEquals(null, System.getProperty("core.kit.test.settings.other"));
    }
}
