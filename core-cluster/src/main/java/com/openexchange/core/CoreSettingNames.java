// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core;

import com.openexchange.core.infrastructure.journal.OrderJournalSettings;
import com.openexchange.core.infrastructure.persistence.ElectionTimingSettings;

import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * The settings {@code core-cluster.jar} (the member and the replica) reads under the prefixes it owns: the environment
 * prefix {@code CORE_} and the system property prefix {@code core.}. Any other name under them refuses the boot with
 * exit 78 before a setting is read (the kit's {@code UnknownSettings}). Adding a setting under these prefixes means
 * adding it here; {@code CoreSettingNamesTest} scans the module sources and fails on a name it finds that is neither
 * accepted nor listed as a non-setting.
 *
 * <p>Names under other prefixes ({@code CLUSTER_}, {@code SNAPSHOT_}, {@code TRANSPORT_}, the kit's and Aeron's) are
 * not judged here. The launch script's own {@code CORE_JAR} never reaches the JVM: {@code core-launch} unsets it.</p>
 */
public final class CoreSettingNames {

    /** The environment prefixes {@code core-cluster.jar} owns. */
    public static final List<String> ENV_PREFIXES = List.of("CORE_");
    /** The system property prefixes {@code core-cluster.jar} owns. */
    public static final List<String> PROPERTY_PREFIXES = List.of("core.");

    private CoreSettingNames() {
    }

    /** Every environment variable and system property under the prefixes that the member or the replica reads. */
    public static Set<String> accepted() {
        final TreeSet<String> names = new TreeSet<>(List.of(
                Main.ROLE_ENV, Main.ROLE_PROPERTY,
                com.openexchange.core.infrastructure.persistence.ClusterConfig.NODE_PORT_SETTING, "core.node.port",
                com.openexchange.core.infrastructure.persistence.ClusterConfig.MAX_CLIENT_SESSIONS_SETTING,
                "core.max.client.sessions",
                // the key table (members) and the REPLICA credential, both read from the environment only: the
                // properties are listed so a set one reaches its own named refusal (exit 78), not this list's
                "CORE_ARCHIVE_READER_KEY_IDS", "CORE_AUTH_KEYS", "core.auth.keys", "CORE_AUTH_CREDENTIAL", "core.auth.credential",
                "CORE_APPLY_SAMPLE_SHIFT", "core.apply.sample.shift",
                com.openexchange.core.infrastructure.TransportConfig.DRIVER_DIR_ACTIVE_MS,
                com.openexchange.core.infrastructure.publisher.EgressMemory.SESSION_SETTING,
                com.openexchange.core.infrastructure.publisher.EgressMemory.TOTAL_SETTING));
        for (final ElectionTimingSettings.Key k : ElectionTimingSettings.Key.values()) {
            names.add(k.name());
            names.add(k.property());
        }
        for (final OrderJournalSettings.Key k : OrderJournalSettings.Key.values()) {
            names.add(k.name());
            names.add(k.property());
        }
        return Set.copyOf(names);
    }
}
