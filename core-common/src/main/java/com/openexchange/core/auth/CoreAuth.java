// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.auth;

import com.openexchange.cluster.auth.AuthKeyTable;
import com.openexchange.cluster.auth.AuthPolicy;
import com.openexchange.cluster.auth.ClassAuthorisationService;
import com.openexchange.cluster.auth.ClusterCredentials;
import com.openexchange.cluster.auth.ClusterPrincipal;
import com.openexchange.cluster.auth.ClusterSessionClass;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

/**
 * The core's use of the shared K6 v1 authority: the node-local key table is
 * {@code CORE_AUTH_KEYS} (environment only), clients present {@code CORE_AUTH_CREDENTIAL}
 * (environment only: a set {@code -Dcore.auth.credential} is refused, it would put the secret on the command line). Every class 1..9 may hold a key; a key's users
 * field is {@code users=*} (any user) or an explicit id list (TREASURY, per-firm GATEWAY). Decision A16: a key
 * line with no users field or an empty {@code users=} fails the load naming the key; it never grants any-user.
 */
public final class CoreAuth {
    /** Reserved for the read-only Money Projector. Never a cluster session. */
    public static final int MONEY_READER_ID = Integer.MAX_VALUE;

    public static final AuthPolicy POLICY = AuthPolicy.of("core",
            "core.auth.keys", "CORE_AUTH_KEYS",
            "core.auth.credential", "CORE_AUTH_CREDENTIAL",
            true,
            ClusterSessionClass.GATEWAY, ClusterSessionClass.FORWARDER, ClusterSessionClass.BRIDGE,
            ClusterSessionClass.ADMIN, ClusterSessionClass.TOOL, ClusterSessionClass.TREASURY,
            ClusterSessionClass.REPLICA, ClusterSessionClass.PRICE, ClusterSessionClass.PROJECTOR);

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
     * A client's credential: {@code CORE_AUTH_CREDENTIAL} from {@code env}, claiming one of {@code expected} (any class
     * when none is given). The environment is a parameter: production passes {@code System::getenv}, an in-process test
     * a map of its own. A set {@code -Dcore.auth.credential} is refused (the kit's rule: a property puts the secret on
     * the command line); so are an unset or malformed value and another class.
     *
     * @throws IllegalStateException the kit's message: names the setting and at most the keyId, never the secret
     */
    public static ClusterCredentials requireCredential(final Function<String, String> env,
                                                       final ClusterSessionClass... expected) {
        return ClusterCredentials.requireFrom(env, POLICY.credentialProperty(), POLICY.credentialEnv(), POLICY.engine(),
                expected);
    }

    /**
     * The member's own credential: {@code CORE_AUTH_CREDENTIAL} from {@code env}, class REPLICA, required (no default).
     * Production passes {@code System::getenv} (the member's {@code secrets.env}); an in-process test member passes a
     * map of its own. A set {@code -Dcore.auth.credential} is refused.
     * A member presents it to its peers' archives: the replication of their log and snapshots, the log-start reads of
     * the boot, the catch-up watchdog and the retention floor, and the shadow puller and the leader's remote floor. It
     * must authenticate against this member's own table ({@code keys}), the table every member carries; each member
     * has a key of its own.
     *
     * @throws IllegalArgumentException unset, malformed, another class, not a key of {@code keys}, or the property set;
     *                                  the message names the setting and at most the keyId, never the secret
     */
    public static ClusterCredentials requireMemberCredential(final Function<String, String> env,
                                                             final AuthKeyTable keys) {
        final ClusterCredentials c;
        try {
            c = requireCredential(env, ClusterSessionClass.REPLICA);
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

    /**
     * A market follows one price sender by its identity, so two keys must never count as one sender: the identity of a
     * PRICE key (a blank field is the key id) belongs to no other key of the table, of any class.
     *
     * @param table the text {@code keys} was parsed from, null when unset: the parsed table lists no key ids
     * @throws IllegalArgumentException naming the two key ids and the identity, never a secret
     */
    public static void requirePriceKeysOfTheirOwn(final AuthKeyTable keys, final String table) {
        if (table == null) {
            return;
        }
        final Map<Integer, ClusterPrincipal> byIdentity = new HashMap<>();
        final Map<Integer, Integer> firstKey = new HashMap<>();
        for (final String entry : table.split(";")) {
            if (entry.isBlank()) {
                continue;
            }
            final int id = Integer.parseInt(entry.trim().split(":")[0].trim());
            final ClusterPrincipal key = keys.principalOf(id);
            final ClusterPrincipal other = byIdentity.get(key.identity());
            if (other != null && (key.sessionClass() == ClusterSessionClass.PRICE
                    || other.sessionClass() == ClusterSessionClass.PRICE)) {
                throw new IllegalArgumentException(POLICY.keysEnv() + " keyId " + firstKey.get(key.identity()) + " ("
                        + other.sessionClass() + ") and keyId " + id + " (" + key.sessionClass() + ") share identity "
                        + key.identity() + ": a PRICE key needs an identity no other key has, or two senders count as one");
            }
            // keeping the first is enough: a PRICE key beside it, before or after, is refused above
            byIdentity.putIfAbsent(key.identity(), key);
            firstKey.putIfAbsent(key.identity(), id);
        }
    }

    private CoreAuth() {
    }
}
