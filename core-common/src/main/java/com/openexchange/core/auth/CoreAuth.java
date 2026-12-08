// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.auth;

import com.openexchange.cluster.auth.AuthKeyTable;
import com.openexchange.cluster.auth.AuthPolicy;
import com.openexchange.cluster.auth.ClassAuthorisationService;
import com.openexchange.cluster.auth.ClusterCredentials;
import com.openexchange.cluster.auth.ClusterSessionClass;

/**
 * The core's use of the shared K6 v1 authority: the node-local key table is
 * {@code -Dcore.auth.keys} / {@code CORE_AUTH_KEYS}, clients present {@code -Dcore.auth.credential} /
 * {@code CORE_AUTH_CREDENTIAL} (the names, unchanged). Every class 1..7 may hold a key; a key's users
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
     * The member's own credential: {@code CORE_AUTH_CREDENTIAL} / {@code -Dcore.auth.credential} (the property first,
     * the kit's order), class REPLICA, required (no default). A member presents it to its peers' archives: the
     * replication of their log and snapshots, the log-start reads of the boot, the catch-up watchdog and the
     * retention floor, and the shadow puller and the leader's remote floor. It must authenticate against this
     * member's own table ({@code keys}), the table every member carries; each member has a key of its own.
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
            throw new IllegalArgumentException(POLICY.credentialEnv() + " (-D" + POLICY.credentialProperty()
                    + ", keyId " + c.keyId() + ") does not authenticate against this member's "
                    + POLICY.keysEnv() + ": a member presents it to its peers' archives, which judge it by the same"
                    + " table");
        }
        return c;
    }

    private CoreAuth() {
    }
}
