// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.auth;

import com.openexchange.cluster.auth.AuthKeyTable;
import com.openexchange.cluster.auth.AuthPolicy;
import com.openexchange.cluster.auth.ClassAuthorisationService;
import com.openexchange.cluster.auth.ClusterCredentials;
import com.openexchange.cluster.auth.ClusterSessionClass;

/**
 * The core's use of the shared K6 v1 authority: the node-local key table is
 * {@code -Dcore.auth.keys} / {@code CORE_AUTH_KEYS}, clients present {@code CORE_AUTH_CREDENTIAL}
 * (the names, unchanged; the credential in the environment only, a {@code -D} property puts the secret on the command
 * line). Every class 1..7 may hold a key; a key's users
 * field is {@code users=*} (any user) or an explicit id list (TREASURY, per-firm GATEWAY). Decision A16: a key
 * line with no users field or an empty {@code users=} fails the load naming the key; it never grants any-user.
 */
public final class CoreAuth {

    public static final AuthPolicy POLICY = AuthPolicy.of("core",
            "core.auth.keys", "CORE_AUTH_KEYS",
            "core.auth.credential", "CORE_AUTH_CREDENTIAL",
            true,
            ClusterSessionClass.GATEWAY, ClusterSessionClass.FORWARDER, ClusterSessionClass.BRIDGE,
            ClusterSessionClass.ADMIN, ClusterSessionClass.TOOL, ClusterSessionClass.TREASURY,
            ClusterSessionClass.REPLICA);

    /**
     * The consensus-module authorisation table: REPLICA
     * may send BackupQuery; every other (class, action), HeartbeatRequest, StandbySnapshot and AdminRequest included,
     * is denied. Without it Aeron's default allows BackupQuery, HeartbeatRequest and StandbySnapshot for any
     * authenticated class (ABS:39-48). A new instance per call: {@code ClusterConfig} installs ONE and exports its
     * denial counters.
     */
    public static ClassAuthorisationService authorisationService() {
        return ClassAuthorisationService.builder()
                .allow(ClusterSessionClass.REPLICA, ClassAuthorisationService.CLUSTER_PROTOCOL_ID,
                        ClassAuthorisationService.BACKUP_QUERY)
                .build();
    }

    /**
     * The member's own credential: {@code CORE_AUTH_CREDENTIAL}, class REPLICA, required (no default). Set it in the
     * environment only (the member's {@code secrets.env}): a {@code -D} property would put the secret on the command
     * line, so the core's own message names the environment variable only. The read is the kit's ({@code AuthPolicy}:
     * the property {@code core.auth.credential} first, then the environment) and its refusals still name the property;
     * both are a cluster-kit follow-up.
     * A member presents it to its peers' archives: the replication of their log and snapshots, the log-start reads of
     * the boot, the catch-up watchdog and the retention floor, and the shadow puller and the leader's remote floor. It
     * must authenticate against this member's own table ({@code keys}), the table every member carries; each member
     * has a key of its own.
     *
     * @throws IllegalArgumentException unset, malformed, another class, or not a key of {@code keys}; the message
     *                                  names the setting and at most the keyId, never the secret
     */
    public static ClusterCredentials requireMemberCredential(final AuthKeyTable keys) {
        final ClusterCredentials c;
        try {
            c = ClusterCredentials.requireFromEnvironment(POLICY, ClusterSessionClass.REPLICA);
        } catch (final IllegalStateException refused) {
            // the kit's message names the setting and never the value; no cause, a printed trace shows nothing more
            throw new IllegalArgumentException(refused.getMessage() + " (a member presents its REPLICA credential to"
                    + " its peers' archives)");
        }
        if (keys.authenticate(c) == null) {
            throw new IllegalArgumentException(POLICY.credentialEnv() + " (keyId " + c.keyId()
                    + ") does not authenticate against this member's "
                    + POLICY.keysEnv() + ": a member presents it to its peers' archives, which judge it by the same"
                    + " table");
        }
        return c;
    }

    private CoreAuth() {
    }
}
