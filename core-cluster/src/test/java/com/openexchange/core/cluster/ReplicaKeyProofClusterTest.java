// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.LogExtent;
import com.openexchange.cluster.auth.ClusterAuthenticator;
import com.openexchange.cluster.replica.ReplicaConfig;
import com.openexchange.cluster.replica.ReplicaReadiness;
import com.openexchange.cluster.shadow.ShadowKind;
import com.openexchange.core.auth.CoreCredentials;
import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.infrastructure.generated.SessionClass;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.client.ArchiveException;
import io.aeron.security.Authenticator;
import io.aeron.security.CredentialsSupplier;
import org.junit.Test;

import java.util.HexFormat;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * A replica and its members prove their keys to each other. Three members with the production {@code ClusterConfig}
 * and the production replica ({@code ReplicaProcess}, core binding):
 *
 * <ul>
 *   <li>with the REPLICA key of the members' table, the replica's backup queries pass the members' challenge: it
 *       follows from genesis, writes a VERIFIED image of the members' snapshot, and after a stop restores from that
 *       image and catches up;</li>
 *   <li>the replica's archive lists for a member's REPLICA key and rejects a GATEWAY key and a wrong secret;</li>
 *   <li>a replica with the right key id and class and another secret gets no backup response: every query is rejected
 *       by the queried member, nothing is recorded and it never bootstraps.</li>
 * </ul>
 */
public class ReplicaKeyProofClusterTest {

    private static final int PORT_BASE = 13400; // members 13400/13500/13600, replicas at slots 3 and 4

    @Test(timeout = 600_000)
    public void theRightKeyFollowsAndRestoresAndAWrongKeyIsRefused() throws Exception {
        try (ReplicaRig r = new ReplicaRig(PORT_BASE, "replica-key-proof")) {
            final Map<Integer, ClusterAuthenticator> auth = new ConcurrentHashMap<>();
            for (final Member m : r.rig.members) {
                m.afterConfig = mm -> {
                    final Supplier<Authenticator> production = mm.cfg.consensusModuleContext().authenticatorSupplier();
                    mm.cfg.consensusModuleContext().authenticatorSupplier(() -> {
                        final Authenticator a = production.get();
                        auth.put(mm.id, (ClusterAuthenticator)a);
                        return a;
                    });
                };
            }
            r.bootAll();
            final Member host = r.rig.followerOtherThan(r.rig.awaitLeader(null), null);
            r.story(host, 2);

            // the right key: follow from genesis
            long accepted = accepted(auth);
            final ReplicaConfig cfg = r.builder(ReplicaRig.SLOT, "replica").build();
            r.startReplica(cfg);
            r.awaitBootstrapped(ReplicaRig.WAIT_MS);
            assertEquals(ReplicaReadiness.RestorePath.GENESIS, r.replica.readiness().restorePath());
            r.awaitCaughtUp(60_000);
            assertTrue("no member accepted a backup query", accepted(auth) > accepted);
            final long pCm = r.rig.snapshotAll();
            r.awaitVerified(pCm, ShadowKind.ALIGNED, 90_000);

            // the replica archive's readers
            try (AeronArchive member = reader(r, cfg, TestAuth.memberCredentials().archiveSupplier())) {
                assertTrue("a member lists the replica's recordings",
                        member.listRecordings(0, 100, (a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p) -> { }) > 0);
            }
            assertRejected(r, cfg, "a GATEWAY key", TestAuth.credentialsOf(SessionClass.GATEWAY).archiveSupplier());
            assertRejected(r, cfg, "a wrong secret", wrongSecret().archiveSupplier());

            // restore from the replica's own image and catch up
            r.stopReplica();
            r.traffic(20, 4);
            r.windowGap();
            accepted = accepted(auth);
            r.startReplica(r.builder(ReplicaRig.SLOT, "replica").build());
            r.awaitBootstrapped(ReplicaRig.WAIT_MS);
            assertEquals(ReplicaReadiness.RestorePath.LOCAL_SHADOW, r.replica.readiness().restorePath());
            assertEquals(pCm, r.replica.follower().restoredPosition());
            r.awaitCaughtUp(60_000);
            assertTrue("no member accepted the restarted replica's query", accepted(auth) > accepted);
            r.stopReplica();
            r.windowGap();

            // the same key id and class, another secret
            accepted = accepted(auth);
            final long rejected = rejected(auth);
            r.startReplica(r.builder(ReplicaRig.SLOT + 1, "wrong-key").credentials(wrongSecret().backupSupplier())
                    .archiveCredentials(wrongSecret().archiveSupplier()).build());
            r.rig.await(() -> rejected(auth) > rejected && r.replica.events().authRejected() > 0, 60_000,
                    () -> "the wrong key was not rejected: queries=" + r.replica.events().queries() + " lastFailure="
                            + r.replica.events().lastFailure());
            r.rig.pumpMs(15_000); // past the cool-down: a retry is judged too
            assertEquals("a wrong key was accepted", accepted, accepted(auth));
            assertEquals("a wrong key got a backup response", 0, r.replica.events().responses());
            assertFalse("a wrong key bootstrapped", r.replica.follower().bootstrapDone());
            assertTrue("no log position may reach a wrong key: " + r.replica.events().liveLogPosition(),
                    r.replica.events().liveLogPosition() <= 0);
        }
    }

    /** The replica's key id and class with a secret the members do not hold. */
    private static CoreCredentials wrongSecret() {
        return new CoreCredentials(SessionClass.REPLICA, TestAuth.credentialsOf(SessionClass.REPLICA).keyId(),
                HexFormat.of().parseHex("ab".repeat(32)));
    }

    /** A remote session on the replica's archive over its UDP control endpoint, as a member opens it. */
    private static AeronArchive reader(final ReplicaRig r, final ReplicaConfig cfg, final CredentialsSupplier key) {
        return AeronArchive.connect(LogExtent.remoteContext(r.replica.aeron(), null, cfg.archiveControlEndpoint(),
                "localhost", TimeUnit.SECONDS.toMillis(5), key, t -> { }));
    }

    private static void assertRejected(final ReplicaRig r, final ReplicaConfig cfg, final String what,
                                       final CredentialsSupplier key) {
        final ArchiveException e = assertThrows(what, ArchiveException.class, () -> reader(r, cfg, key).close());
        assertEquals(what + ": " + e, ArchiveException.AUTHENTICATION_REJECTED, e.errorCode());
    }

    private static long accepted(final Map<Integer, ClusterAuthenticator> auth) {
        return auth.values().stream().mapToLong(ClusterAuthenticator::acceptedCount).sum();
    }

    private static long rejected(final Map<Integer, ClusterAuthenticator> auth) {
        return auth.values().stream().mapToLong(ClusterAuthenticator::rejectedCount).sum();
    }
}
