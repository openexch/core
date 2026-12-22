// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.auth;

import com.openexchange.core.auth.CoreAuth;
import com.openexchange.core.auth.CoreSessionClasses;
import com.openexchange.core.auth.CoreCredentials;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.cluster.auth.AuthKeyTable;
import com.openexchange.cluster.auth.ClusterAuthenticator;
import com.openexchange.cluster.auth.ClusterPrincipal;
import io.aeron.security.CredentialsSupplier;
import io.aeron.security.SessionProxy;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The consensus-module authenticator, driven the way SessionManager drives it. The core now
 * installs the kit's {@link ClusterAuthenticator} with the core policy; these are the cases against it (the
 * credentials are built with the CoreCredentials shim, as the core's clients build them).
 */
public class CoreAuthenticatorTest {

    private static final String SECRET = "ab".repeat(32);

    /** Records the challenge a session was sent and what the authenticator decided. */
    private static final class Proxy implements SessionProxy {
        final long id;
        byte[] challenge;
        byte[] principal;
        boolean rejected;
        boolean refuseAuthenticateOnce;

        Proxy(final long id) {
            this.id = id;
        }

        public long sessionId() { return id; }

        public boolean challenge(final byte[] c) {
            challenge = c;
            return true;
        }

        public boolean authenticate(final byte[] encodedPrincipal) {
            if (refuseAuthenticateOnce) {
                refuseAuthenticateOnce = false;
                return false;
            }
            principal = encodedPrincipal;
            return true;
        }

        public void reject() { rejected = true; }
    }

    private static ClusterAuthenticator authenticator(final AuthKeyTable keys) {
        return ClusterAuthenticator.forSessions(keys, ClusterAuthenticator.DEFAULT_MAX_PENDING,
                () -> ClusterAuthenticator.DEFAULT_BACKUP_REQUEST_WINDOW_MS);
    }

    private static ClusterAuthenticator authenticator() {
        return authenticator(AuthKeyTable.fromSpec("1:ADMIN:" + SECRET + "::users=*;2:TREASURY:" + SECRET
                + ":9:users=7", CoreAuth.POLICY));
    }

    /** One client session: hello, challenge, the client's answer, the challenged cycle. */
    private static void connect(final ClusterAuthenticator a, final Proxy p, final String spec, final long now) {
        final CredentialsSupplier client = CoreCredentials.fromSpec(spec).sessionSupplier();
        a.onConnectRequest(p.id, client.encodedCredentials(), now);
        a.onConnectedSession(p, now);
        if (p.challenge != null) {
            a.onChallengeResponse(p.id, client.onChallenge(p.challenge), now);
            a.onChallengedSession(p, now);
        }
    }

    @Test
    public void aKnownKeyMintsItsPrincipalIntoTheSession() {
        final ClusterAuthenticator a = authenticator();
        final Proxy p = new Proxy(11);
        connect(a, p, "2:TREASURY:" + SECRET, 1_000);
        assertFalse(p.rejected);
        final ClusterPrincipal minted = ClusterPrincipal.decode(p.principal);
        assertEquals(SessionClass.TREASURY, CoreSessionClasses.of(minted.classCode()));
        assertEquals(9, minted.identity());
        assertTrue(minted.allowsUser(7));
        assertFalse(minted.allowsUser(8));
        assertEquals(1, a.acceptedCount());
    }

    @Test
    public void unknownKeyWrongSecretMissingCredentialsAndTheKeyFrameAreRejected() {
        final ClusterAuthenticator a = authenticator();
        final Proxy unknown = new Proxy(1);
        connect(a, unknown, "5:ADMIN:" + SECRET, 0);
        assertTrue(unknown.rejected);
        assertNull("an unknown key is never challenged", unknown.challenge);
        final Proxy wrong = new Proxy(2);
        connect(a, wrong, "1:ADMIN:" + "cd".repeat(32), 0);
        assertNotNull("a known key id is challenged", wrong.challenge);
        assertNull("a wrong proof gives no principal", wrong.principal);
        assertFalse("the login waits for the right proof, 3 s at most", wrong.rejected);
        assertEquals(1, a.wrongProofCount());
        final Proxy none = new Proxy(3);
        a.onConnectRequest(3, new byte[0], 0); // Aeron's NullCredentialsSupplier
        a.onConnectedSession(none, 0);
        assertTrue(none.rejected);
        final Proxy frame = new Proxy(4);
        a.onConnectRequest(4, CoreCredentials.fromSpec("1:ADMIN:" + SECRET).encode(), 0);
        a.onConnectedSession(frame, 0);
        assertTrue("the encoded key itself opens no session", frame.rejected);
        assertNull(frame.challenge);
        assertEquals(3, a.rejectedCount());
        assertEquals(0, a.acceptedCount());
        assertNull(unknown.principal);
        assertNull(wrong.principal);
    }

    @Test
    public void anAuthenticateThatIsNotYetPossibleIsRetriedOnTheNextCycle() {
        final ClusterAuthenticator a = authenticator();
        final Proxy p = new Proxy(5);
        p.refuseAuthenticateOnce = true;
        connect(a, p, "1:ADMIN:" + SECRET, 0);
        assertNull("not yet", p.principal);
        assertFalse(p.rejected);
        a.onChallengedSession(p, 1);
        assertEquals(SessionClass.ADMIN, CoreSessionClasses.of(ClusterPrincipal.decode(p.principal).classCode()));
        assertEquals(1, a.acceptedCount());
    }

    @Test
    public void anEmptyTableRejectsEveryoneInsteadOfDegrading() {
        final ClusterAuthenticator a = authenticator(AuthKeyTable.empty(CoreAuth.POLICY));
        final Proxy p = new Proxy(6);
        connect(a, p, "1:ADMIN:" + SECRET, 0);
        assertTrue(p.rejected);
    }
}
