// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core;

import com.openexchange.core.infrastructure.persistence.AeronCluster;
import com.openexchange.core.infrastructure.persistence.ClusterMembership;
import com.openexchange.core.replica.CoreShadowReplicaMain;

import java.util.Arrays;
import java.util.Locale;

/**
 * Entry point of the core jar. {@code java -jar core-cluster.jar member} starts a cluster node: a media driver + archive
 * + consensus module + clustered service, all config env-var-first (see {@code AeronCluster}).
 * {@code java -jar core-cluster.jar replica} starts the shadow replica, a fourth process that is not a member.
 *
 * <p>The role has no default. {@code CORE_ROLE} ({@code -Dcore.role}) is an alias for images that cannot pass
 * arguments; no role at all, {@code CORE_ROLE} and {@code -Dcore.role} that disagree, an argument and an alias that
 * disagree, an unknown role or a second argument are refused with exit 78 before anything starts. So is any
 * {@code CORE_*} environment variable or {@code core.*} system property the jar does not read
 * ({@link CoreSettingNames}).</p>
 */
public final class Main {

    /** What this process runs. */
    enum Role { MEMBER, REPLICA }

    static final String ROLE_ENV = "CORE_ROLE";
    static final String ROLE_PROPERTY = "core.role";

    private Main() {
    }

    public static void main(String[] args) {
        // First, for the member and the replica: every line this process writes starts with its priority in the systemd
        // journal and with its time (ISO-8601, UTC, milliseconds) elsewhere, whoever writes it: the logger, the [TAG]
        // lines on System.out and System.err, a library.
        com.openexchange.cluster.LogTimestamps.install();
        // Then: a deployment written for the retired names refuses before any setting is read.
        com.openexchange.core.config.RetiredSettings.refuseRetired("core-cluster.jar");
        // Then: a CORE_* variable or core.* property this jar does not read (a misspelt name, another process's
        // setting) refuses, naming it, before any setting is read.
        com.openexchange.cluster.UnknownSettings.refuseUnknown("core-cluster.jar", CoreSettingNames.ENV_PREFIXES,
                CoreSettingNames.PROPERTY_PREFIXES, CoreSettingNames.accepted());
        final Role role;
        try {
            // a setting this jar no longer reads, whichever role: the two share one settings file
            com.openexchange.core.infrastructure.TransportConfig.refuseRemovedSettings();
            // the members' check: CORE_ROLE and -Dcore.role both set and different is refused
            role = role(args, ClusterMembership.agreed(ROLE_ENV, System.getenv(ROLE_ENV), ROLE_PROPERTY,
                    System.getProperty(ROLE_PROPERTY)));
        } catch (final IllegalArgumentException refused) {
            System.err.println("FATAL: core-cluster.jar refused to start: " + refused.getMessage());
            // a refused setting: exit 78, which the units never restart
            System.exit(com.openexchange.cluster.EngineLifecycle.EXIT_CONFIG);
            return;
        }
        if (role == Role.REPLICA) {
            CoreShadowReplicaMain.run();
        } else {
            new AeronCluster();
        }
    }

    /**
     * The role from the subcommand and the {@code CORE_ROLE} alias.
     *
     * @throws IllegalArgumentException naming the missing role, the conflict, the unknown value or the extra argument
     */
    static Role role(final String[] args, final String alias) {
        if (args.length > 1) {
            throw new IllegalArgumentException("expected at most one argument (member|replica), got " + args.length
                    + ": " + Arrays.toString(args));
        }
        final Role fromArg = args.length == 0 ? null : parse(args[0], "argument '" + args[0] + "'");
        final boolean aliasSet = alias != null && !alias.isBlank();
        final Role fromAlias = aliasSet ? parse(alias, ROLE_ENV + "='" + alias + "'") : null;
        if (fromArg != null && fromAlias != null && fromArg != fromAlias) {
            throw new IllegalArgumentException(ROLE_ENV + "=" + alias.trim() + " conflicts with the argument '"
                    + args[0].trim() + "'");
        }
        if (fromArg != null) {
            return fromArg;
        }
        if (fromAlias == null) {
            throw new IllegalArgumentException("the role is required: pass member or replica as the argument, or set "
                    + ROLE_ENV);
        }
        return fromAlias;
    }

    private static Role parse(final String value, final String what) {
        switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "member":
                return Role.MEMBER;
            case "replica":
                return Role.REPLICA;
            default:
                throw new IllegalArgumentException("unknown role " + what + " (expected member|replica)");
        }
    }
}
