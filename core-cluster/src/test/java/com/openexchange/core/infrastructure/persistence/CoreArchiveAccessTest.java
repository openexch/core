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
    static final String TABLE = MONEY + "::users=*;" + OTHER + "::users=*";
    static final AuthKeyTable KEYS = AuthKeyTable.fromSpec(TABLE, CoreAuth.POLICY);
    final CoreArchiveAccess access = new CoreArchiveAccess(KEYS, TABLE, Integer.toString(CoreAuth.MONEY_READER_ID));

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

    private static void assertRefusedLimitedKey(String table, String readers, int keyId, String setting) {
        try {
            new CoreArchiveAccess(AuthKeyTable.fromSpec(table, CoreAuth.POLICY), table, readers);
        } catch (IllegalArgumentException refused) {
            assertTrue(refused.getMessage(), refused.getMessage().startsWith(setting));
            assertTrue(refused.getMessage(), refused.getMessage().contains("keyId " + keyId + " "));
            assertTrue(refused.getMessage(), refused.getMessage().contains("users=*"));
            return;
        }
        fail("a key limited to some users was taken as an archive reader");
    }

    /** An archive reader replays every user's records: its key has to be written with users=*. */
    @Test public void aReaderKeyLimitedToSomeUsersIsRefused() {
        assertRefusedLimitedKey(MONEY + "::users=*;" + OTHER + "::users=1|2", CoreAuth.MONEY_READER_ID + ",44", 44,
                "CORE_ARCHIVE_READER_KEY_IDS");
        assertRefusedLimitedKey(TABLE + "; 8 :REPLICA:" + "ad".repeat(32) + "::users=1", "44", 8, "CORE_AUTH_KEYS");
        // a GATEWAY key that is not a reader may stay limited
        String limited = MONEY + "::users=*;" + OTHER + "::users=1;8:REPLICA:" + "ad".repeat(32) + "::users=*;";
        new CoreArchiveAccess(AuthKeyTable.fromSpec(limited, CoreAuth.POLICY), limited,
                Integer.toString(CoreAuth.MONEY_READER_ID));
        new CoreArchiveAccess(AuthKeyTable.fromSpec(null, CoreAuth.POLICY), null, null);
    }
}
