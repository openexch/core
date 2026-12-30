// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.member.SnapshotModeSettings;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Leader liveness and election timing of a core member. These decide how long the cluster goes without a leader
 * after a leader dies (detection plus election) and how often load or a GC pause on a healthy leader is mistaken for
 * a dead one. No client is acked for a command before it is committed by a quorum and applied, so a failover never
 * loses an acked command; during the leaderless window ingress is refused and clients retry.
 *
 * <p>Every member of one cluster must run with the same values. They are read once at boot, before any Aeron
 * component exists; a bad value refuses boot.</p>
 */
public final class ElectionTimingSettings {

    /** A setting: env name, property name, default text. */
    public enum Key {
        CORE_LEADER_HEARTBEAT_INTERVAL_MS("core.leader.heartbeat.interval.ms", "100"),
        CORE_LEADER_HEARTBEAT_TIMEOUT_MS("core.leader.heartbeat.timeout.ms", "1000"),
        CORE_ELECTION_TIMEOUT_MS("core.election.timeout.ms", "1000");

        private final String property;
        private final String defaultText;

        Key(final String property, final String defaultText) {
            this.property = property;
            this.defaultText = defaultText;
        }

        public String property() {
            return property;
        }

        public String defaultText() {
            return defaultText;
        }
    }

    /** A heartbeat timeout must cover at least this many heartbeat intervals, so one lost heartbeat is not a death. */
    public static final int MIN_INTERVALS_PER_TIMEOUT = 3;

    /**
     * How long a member that starts waits for the others before it stands for election. The consensus module refuses to
     * start when the heartbeat timeout does not fit into it {@link #MIN_TIMEOUTS_PER_CANVASS} times.
     */
    public static final long STARTUP_CANVASS_TIMEOUT_MS = 2_000;

    /** Aeron's rule ({@code ConsensusModule.Context.conclude}), an integer division: 700 ms fits twice into 2000 ms. */
    static final int MIN_TIMEOUTS_PER_CANVASS = 2;

    private static final long MAX_MS = 600_000L;

    private final long heartbeatIntervalMs;
    private final long heartbeatTimeoutMs;
    private final long electionTimeoutMs;

    private ElectionTimingSettings(final SnapshotModeSettings.Source source) {
        this.heartbeatIntervalMs = range(source, Key.CORE_LEADER_HEARTBEAT_INTERVAL_MS, 10, MAX_MS);
        this.heartbeatTimeoutMs = range(source, Key.CORE_LEADER_HEARTBEAT_TIMEOUT_MS, 100, MAX_MS);
        this.electionTimeoutMs = range(source, Key.CORE_ELECTION_TIMEOUT_MS, 100, MAX_MS);
        if (heartbeatTimeoutMs < MIN_INTERVALS_PER_TIMEOUT * heartbeatIntervalMs) {
            throw new IllegalArgumentException(Key.CORE_LEADER_HEARTBEAT_TIMEOUT_MS.name() + "=" + heartbeatTimeoutMs
                    + " must be at least " + MIN_INTERVALS_PER_TIMEOUT + " x "
                    + Key.CORE_LEADER_HEARTBEAT_INTERVAL_MS.name() + " (" + heartbeatIntervalMs + ")");
        }
        if (STARTUP_CANVASS_TIMEOUT_MS / heartbeatTimeoutMs < MIN_TIMEOUTS_PER_CANVASS) {
            throw new IllegalArgumentException(Key.CORE_LEADER_HEARTBEAT_TIMEOUT_MS.name() + "=" + heartbeatTimeoutMs
                    + " must be at most " + STARTUP_CANVASS_TIMEOUT_MS / MIN_TIMEOUTS_PER_CANVASS + ": it must fit "
                    + MIN_TIMEOUTS_PER_CANVASS + " times into the " + STARTUP_CANVASS_TIMEOUT_MS
                    + " ms a starting member waits for the others");
        }
    }

    /** The settings of this process. @throws IllegalArgumentException naming the first bad setting */
    public static ElectionTimingSettings fromEnv() {
        return parse(SnapshotModeSettings.Source.ENVIRONMENT);
    }

    /** @throws IllegalArgumentException naming the first bad setting (table order) */
    public static ElectionTimingSettings parse(final SnapshotModeSettings.Source source) {
        return new ElectionTimingSettings(Objects.requireNonNull(source, "source"));
    }

    /**
     * A follower joining a leader that is gone leaves that join by itself after the heartbeat timeout; the rejoin
     * watchdog ends a member whose join does not end within the peer window, so the window must be the longer one.
     *
     * @throws IllegalArgumentException when the peer window does not exceed the heartbeat timeout
     */
    void requireWithinPeerWindow(final long rejoinPeerWindowMs) {
        if (heartbeatTimeoutMs >= rejoinPeerWindowMs) {
            throw new IllegalArgumentException(Key.CORE_LEADER_HEARTBEAT_TIMEOUT_MS.name() + "=" + heartbeatTimeoutMs
                    + " must be below " + com.openexchange.cluster.EngineLifecycle.REJOIN_PEER_WINDOW_ENV + " ("
                    + rejoinPeerWindowMs + ")");
        }
    }

    /** Defaults with the given overrides ({@code Key -> text}); test convenience. */
    public static ElectionTimingSettings with(final Map<Key, String> values) {
        final Map<Key, String> copy = Map.copyOf(values);
        return parse((env, prop) -> copy.get(Key.valueOf(env)));
    }

    public long heartbeatIntervalNs() {
        return TimeUnit.MILLISECONDS.toNanos(heartbeatIntervalMs);
    }

    public long heartbeatTimeoutNs() {
        return TimeUnit.MILLISECONDS.toNanos(heartbeatTimeoutMs);
    }

    public long startupCanvassTimeoutNs() {
        return TimeUnit.MILLISECONDS.toNanos(STARTUP_CANVASS_TIMEOUT_MS);
    }

    public long electionTimeoutNs() {
        return TimeUnit.MILLISECONDS.toNanos(electionTimeoutMs);
    }

    @Override
    public String toString() {
        return "heartbeatIntervalMs=" + heartbeatIntervalMs + " heartbeatTimeoutMs=" + heartbeatTimeoutMs
                + " electionTimeoutMs=" + electionTimeoutMs;
    }

    private static long range(final SnapshotModeSettings.Source source, final Key key, final long min, final long max) {
        final String raw = source.get(key.name(), key.property());
        final String v = raw == null ? key.defaultText() : raw.trim();
        final long value;
        try {
            value = Long.parseLong(v);
        } catch (final NumberFormatException notANumber) {
            throw new IllegalArgumentException(key.name() + "='" + v + "' is not an integer");
        }
        if (value < min || value > max) {
            throw new IllegalArgumentException(key.name() + "=" + value + " out of range [" + min + "," + max + "]");
        }
        return value;
    }
}
