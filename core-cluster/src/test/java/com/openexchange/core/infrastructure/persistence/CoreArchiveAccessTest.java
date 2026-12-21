// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.auth.*;
import com.openexchange.core.auth.CoreAuth;
import io.aeron.security.SessionProxy;
import io.aeron.archive.codecs.*;
import org.junit.Test;
import static org.junit.Assert.*;

public class CoreArchiveAccessTest {
    static final String MONEY = CoreAuth.MONEY_READER_ID + ":GATEWAY:" + "bc".repeat(32);
    static final String OTHER = "44:GATEWAY:" + "ac".repeat(32);
    static final AuthKeyTable KEYS = AuthKeyTable.fromSpec(MONEY + "::users=*;" + OTHER + "::users=*", CoreAuth.POLICY);
    final CoreArchiveAccess access = new CoreArchiveAccess(KEYS, Integer.toString(CoreAuth.MONEY_READER_ID));

    static class Proxy implements SessionProxy {
        boolean rejected;
        byte[] principal;
        byte[] challenge;
        public long sessionId() { return 10; }
        public boolean challenge(byte[] c) { challenge = c; return true; }
        public boolean authenticate(byte[] p) { principal = p; return true; }
        public void reject() { rejected = true; }
    }

    @Test public void moneyReaderHasReadOnlyAccess() {
        var client = ClusterCredentials.fromSpec(MONEY).archiveSupplier();
        Proxy proxy = new Proxy();
        access.onConnectRequest(10, client.encodedCredentials(), 0);
        access.onConnectedSession(proxy, 1);
        assertNull(proxy.principal);
        access.onChallengeResponse(10, client.onChallenge(proxy.challenge), 2);
        access.onChallengedSession(proxy, 3);
        assertTrue(access.allowed(MessageHeaderDecoder.SCHEMA_ID, ReplayRequestDecoder.TEMPLATE_ID, null, proxy.principal));
        assertFalse(access.allowed(MessageHeaderDecoder.SCHEMA_ID, PurgeRecordingRequestDecoder.TEMPLATE_ID, null, proxy.principal));
    }

    @Test public void rejectsUnlistedAndLegacyConnections() {
        for (byte[] hello : new byte[][]{null, new byte[0], ClusterCredentials.fromSpec(MONEY).encode(),
                ClusterCredentials.fromSpec(OTHER).archiveSupplier().encodedCredentials()}) {
            Proxy proxy = new Proxy();
            access.onConnectRequest(10, hello, 0);
            access.onConnectedSession(proxy, 1);
            assertTrue(proxy.rejected);
        }
    }
}
