// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import org.junit.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** The core session's settings: a missing or unusable one is refused by its name, and no message shows the secret. */
public class CoreSessionSettingsTest {

    private static final String SECRET = "cd".repeat(32);

    private static CoreSessionSettings from(final String endpoints, final String credential) {
        final Map<String, String> env = new HashMap<>();
        env.put(CoreSessionSettings.INGRESS_ENV, endpoints);
        env.put(CoreSessionSettings.CREDENTIAL_ENV, credential);
        return CoreSessionSettings.from(env::get);
    }

    private static String refusal(final String endpoints, final String credential) {
        final IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> from(endpoints, credential));
        assertFalse("never the secret: " + e.getMessage(), e.getMessage().contains(SECRET));
        assertEquals("no cause that could show it", null, e.getCause());
        return e.getMessage();
    }

    @Test
    public void aProjectorKeyAndTheMembersEndpointsAreTaken() {
        final CoreSessionSettings s = from(" 0=core-0:9302, 1=core-1:9402 ,2=[::1]:9502", "9001:PROJECTOR:" + SECRET);
        assertEquals("0=core-0:9302,1=core-1:9402,2=[::1]:9502", s.ingressEndpoints);
        assertEquals(9001, s.credential.keyId());
    }

    @Test
    public void aMissingOrForeignKeyIsRefusedByName() {
        for (final String missing : new String[] {null, "", "  "}) {
            assertTrue(refusal("0=a:1", missing).startsWith("PROJECTOR_CORE_SESSION_CREDENTIAL is not set"));
        }
        for (final String other : new String[] {"GATEWAY", "BRIDGE", "ADMIN", "FORWARDER", "PRICE"}) {
            assertTrue(refusal("0=a:1", "9001:" + other + ":" + SECRET)
                    .startsWith("PROJECTOR_CORE_SESSION_CREDENTIAL claims class " + other));
        }
        assertTrue(refusal("0=a:1", "9001:PROJECTOR:" + SECRET + "0").contains("PROJECTOR_CORE_SESSION_CREDENTIAL"));
    }

    @Test
    public void aKeyOnTheCommandLineIsRefused() {
        System.setProperty(CoreSessionSettings.CREDENTIAL_PROPERTY, "9001:PROJECTOR:" + SECRET);
        try {
            assertTrue(refusal("0=a:1", "9001:PROJECTOR:" + SECRET)
                    .startsWith("-Dprojector.core.session.credential is set"));
        } finally {
            System.clearProperty(CoreSessionSettings.CREDENTIAL_PROPERTY);
        }
    }

    @Test
    public void endpointsThatAreMissingOrMalformedAreRefusedByName() {
        for (final String missing : new String[] {null, "", " "}) {
            assertTrue(refusal(missing, "9001:PROJECTOR:" + SECRET)
                    .startsWith("PROJECTOR_CORE_INGRESS_ENDPOINTS is required"));
        }
        for (final String bad : new String[] {"a:1", "0=a", "0=:1", "0=a:0", "0=a:65536", "x=a:1", "-1=a:1", "0=a:1,",
                "0=a:1,0=b:1", "=a:1"}) {
            assertTrue(bad, refusal(bad, "9001:PROJECTOR:" + SECRET)
                    .startsWith("PROJECTOR_CORE_INGRESS_ENDPOINTS=" + bad + ": not memberId=host:port"));
        }
    }
}
