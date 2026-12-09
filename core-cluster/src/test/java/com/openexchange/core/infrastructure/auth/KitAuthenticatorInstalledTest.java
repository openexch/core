// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.auth;

import com.openexchange.core.auth.CoreAuth;
import com.openexchange.core.cluster.TestAuth;
import com.openexchange.core.infrastructure.persistence.CoreClusteredService;
import com.openexchange.core.infrastructure.persistence.ClusterConfig;
import com.openexchange.cluster.auth.ClusterAuthenticator;
import io.aeron.security.Authenticator;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/** The core's consensus module runs the kit authenticator with the core policy (one copy, both engines). */
public class KitAuthenticatorInstalledTest {

    /** A state directory the configuration names; these tests never launch anything in it. */
    private static final java.io.File CONFIG_ONLY_DIR =
            new java.io.File(System.getProperty("java.io.tmpdir"), "core-config-test");

    @Test
    public void theConsensusModuleAuthenticatorIsTheKitCopyWithTheCorePolicy() {
        TestAuth.install();
        final ClusterConfig cfg = ClusterConfig.create(TestAuth.memberEnv(), 0, List.of("localhost"), 29_100, CONFIG_ONLY_DIR, new CoreClusteredService());
        final Authenticator a = cfg.consensusModuleContext().authenticatorSupplier().get();
        assertTrue("installed: " + a.getClass().getName(), a instanceof ClusterAuthenticator);
        final ClusterAuthenticator kit = (ClusterAuthenticator) a;
        assertSame(CoreAuth.POLICY, kit.keys().policy());
        assertEquals("the test table's nine keys (the replica's REPLICA key 8 and the members' REPLICA key 9)", 9,
                kit.keys().size());
    }
}
