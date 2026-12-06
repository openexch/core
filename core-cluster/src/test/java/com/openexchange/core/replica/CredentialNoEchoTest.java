// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.replica;

import com.openexchange.cluster.auth.AuthKeyTable;
import com.openexchange.core.auth.CoreAuth;
import org.junit.Test;

import java.io.PrintWriter;
import java.io.StringWriter;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * A credential or key table entry with its fields in the wrong order puts the secret where another field is expected.
 * The refusal (its message, every cause's message and the printed stack trace) must carry no piece of the secret,
 * and the replica's refusal names the setting once, as the kit's message already does.
 */
public class CredentialNoEchoTest {

    /** Mixed letters and digits, no repeated 12-character window. */
    static final String SECRET = "3f9a0c7be15d42a8c6e0b97f1d3a5c2e8b4f60d917ac3e5b20f8d6c4a1e7b953";

    static final String[] PERMUTED_CREDENTIALS = {
        SECRET + ":REPLICA:9",
        "REPLICA:9:" + SECRET,
        "9:" + SECRET + ":REPLICA",
        SECRET + ":9:REPLICA",
        "REPLICA:" + SECRET + ":9",
        "9:REPLICA:" + SECRET.substring(0, 20) + ":" + SECRET.substring(20), // a separator inside the secret
        "9:REPLICA:" + SECRET + "zz",                                       // not hex
        "9:REPLICA:" + SECRET.substring(2),                                 // 31 bytes
    };

    static final String[] PERMUTED_KEY_ENTRIES = {
        SECRET + ":REPLICA:9::users=*",
        "9:" + SECRET + ":REPLICA::users=*",
        "REPLICA:9:" + SECRET + "::users=*",
        "9:REPLICA:" + SECRET + ":" + SECRET + ":users=*",
        "9:REPLICA:" + SECRET + "::" + SECRET,
        "9:REPLICA:" + SECRET + "::users=1|" + SECRET,
        "9:REPLICA:" + SECRET.substring(0, 30) + ":" + SECRET.substring(30) + ":users=*",
    };

    static void assertNoPieceOfSecret(final String label, final Throwable t) {
        final StringWriter trace = new StringWriter();
        t.printStackTrace(new PrintWriter(trace));
        final StringBuilder all = new StringBuilder(trace.toString());
        for (Throwable c = t; c != null; c = c.getCause()) {
            all.append('\n').append(c.getMessage()).append('\n').append(c);
        }
        final String text = all.toString().toLowerCase(java.util.Locale.ROOT);
        for (int i = 0; i + 12 <= SECRET.length(); i++) {
            final String piece = SECRET.substring(i, i + 12);
            if (text.contains(piece)) {
                fail(label + ": the refusal carries " + piece + " of the secret:\n" + trace);
            }
        }
    }

    @Test
    public void replicaCredentialRefusalNeverEchoesTheSecretAndNamesTheSettingOnce() {
        final String setting = "CORE_AUTH_CREDENTIAL (-Dcore.auth.credential)";
        for (final String spec : PERMUTED_CREDENTIALS) {
            final IllegalStateException e = assertThrows(IllegalStateException.class,
                    () -> ReplicaSettingsTest.with("CORE_AUTH_CREDENTIAL", spec));
            assertNoPieceOfSecret(spec, e);
            final String message = e.getMessage().substring(ReplicaSettings.PREFIX.length());
            assertTrue(message, message.startsWith(setting + " is malformed: "));
            assertEquals(message, 1, message.split("is malformed", -1).length - 1);
            assertEquals(message, 1, message.split("CORE_AUTH_CREDENTIAL", -1).length - 1);
        }
    }

    /** The table ClusterConfig loads at boot ({@code AuthKeyTable.fromEnvironment} with the core policy). */
    @Test
    public void keyTableRefusalNeverEchoesTheSecret() {
        for (final String entry : PERMUTED_KEY_ENTRIES) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> AuthKeyTable.fromSpec(entry, CoreAuth.POLICY));
            assertNoPieceOfSecret(entry, e);
            assertTrue(e.getMessage(), e.getMessage().startsWith(CoreAuth.POLICY.keysEnv() + " entry 1"));
        }
    }
}
