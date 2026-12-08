// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.openexchange.core.config.IntegerSetting;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * Env-driven projector configuration. The projector is stateless with respect to journal
 * position: everything here is connection shape. The resume high-water is read from Postgres
 * (MAX(journal_seq)) on every epoch, never from a file and never from the core.
 *
 * The money-journal stream id (4101) and the IPC channel are pinned literal (mirroring how the
 * settlement bridge pins the ME journal's 4001 / 4010) so the projector never has to depend on
 * core-cluster.
 *
 * <p>No connection setting has a default: the archive endpoints, the archive control stream id, the database URL and
 * user, the metrics port and the local host are required, and a missing or malformed one refuses the start (exit
 * 78). A number that does not parse is refused as {@code <NAME>=<value>: not an integer}.</p>
 */
public final class ProjectorConfig {

    /** The core money journal is recorded on this node-local IPC stream (InfrastructureConstants). */
    public static final int MONEY_JOURNAL_STREAM_ID = 4101;
    /** Channel fragment for listRecordingsForUri; a prefix that matches "aeron:ipc?term-length=4m". */
    public static final String MONEY_JOURNAL_CHANNEL = "aeron:ipc";
    /** Local replay stream id: distinct from the bridge's 9101, so the two never collide on a shared driver. */
    public static final int REPLAY_STREAM_ID = 9161;

    /** Core consensus-archive control endpoints, first-healthy-wins (every node journals identically). */
    public final List<String> journalArchiveEndpoints;
    /** The core consensus archive's control request stream id (Aeron default 10). */
    public final int archiveControlStreamId;
    public final String postgresUrl;
    public final String postgresUser;
    public final String postgresPassword;
    /** Latch HALT on a dense journalSeq gap (production default true; false = operator override). */
    public final boolean haltOnGap;
    /** Port for the /metrics + /health HTTP endpoint (0 = ephemeral, for tests). */
    public final int metricsPort;
    /**
     * The projector's own routable host: where the REMOTE core archive sends control responses +
     * replay data. "localhost" only works co-resident with the core; a cross-host projector MUST
     * set PROJECTOR_LOCAL_HOST to its routable IP or the archive replay silently starves.
     */
    public final String localHost;
    /**
     * How long a gap that one source showed may stay unfilled while no other source delivers anything (empty, quiet
     * at the high-water, or unreachable) before the projector parks on it. Default
     * {@link #DEFAULT_GAP_UNFILLED_PARK_MS}; PROJECTOR_GAP_UNFILLED_PARK_MS.
     */
    public final long gapUnfilledParkMs;

    public static final long DEFAULT_GAP_UNFILLED_PARK_MS = 60_000;

    /** The setting that names the genesis of the core whose money journal this projector follows. */
    public static final String GENESIS_ID_ENV = "PROJECTOR_CORE_GENESIS_ID";
    /**
     * The genesis id of the core whose money journal this projector follows ({@link #GENESIS_ID_ENV}), or
     * {@link ProjectorState.Cursor#NONE} when unset. The money journal's records carry no genesis id, so the projector
     * cannot read it from what it follows: it publishes this value with its cursor
     * ({@code projector_journal_genesis_id}) and a consumer accepts the cursor only under this genesis. Unset is not a
     * default genesis: the cursor is then published with genesis -1, which no consumer accepts.
     */
    public final long genesisId;

    public ProjectorConfig(
            final List<String> journalArchiveEndpoints,
            final int archiveControlStreamId,
            final String postgresUrl,
            final String postgresUser,
            final String postgresPassword,
            final boolean haltOnGap,
            final int metricsPort,
            final String localHost) {
        this(journalArchiveEndpoints, archiveControlStreamId, postgresUrl, postgresUser, postgresPassword, haltOnGap,
                metricsPort, localHost, DEFAULT_GAP_UNFILLED_PARK_MS);
    }

    public ProjectorConfig(
            final List<String> journalArchiveEndpoints,
            final int archiveControlStreamId,
            final String postgresUrl,
            final String postgresUser,
            final String postgresPassword,
            final boolean haltOnGap,
            final int metricsPort,
            final String localHost,
            final long gapUnfilledParkMs) {
        this(journalArchiveEndpoints, archiveControlStreamId, postgresUrl, postgresUser, postgresPassword, haltOnGap,
                metricsPort, localHost, gapUnfilledParkMs, ProjectorState.Cursor.NONE);
    }

    public ProjectorConfig(
            final List<String> journalArchiveEndpoints,
            final int archiveControlStreamId,
            final String postgresUrl,
            final String postgresUser,
            final String postgresPassword,
            final boolean haltOnGap,
            final int metricsPort,
            final String localHost,
            final long gapUnfilledParkMs,
            final long genesisId) {
        requireNoCredentialInUrl(postgresUrl);
        if (genesisId != ProjectorState.Cursor.NONE && genesisId < 1) {
            throw new IllegalArgumentException(GENESIS_ID_ENV + "=" + genesisId + " is not a genesis id (an integer in 1.."
                    + Long.MAX_VALUE + ")");
        }
        if (gapUnfilledParkMs <= 0) {
            throw new IllegalArgumentException("PROJECTOR_GAP_UNFILLED_PARK_MS must be > 0, got " + gapUnfilledParkMs);
        }
        this.journalArchiveEndpoints = journalArchiveEndpoints;
        this.archiveControlStreamId = archiveControlStreamId;
        this.postgresUrl = postgresUrl;
        this.postgresUser = postgresUser;
        this.postgresPassword = postgresPassword;
        this.haltOnGap = haltOnGap;
        this.metricsPort = metricsPort;
        this.localHost = localHost;
        this.gapUnfilledParkMs = gapUnfilledParkMs;
        this.genesisId = genesisId;
    }

    public static ProjectorConfig fromEnv() {
        return new ProjectorConfig(
                List.of(required("PROJECTOR_CORE_JOURNAL_ARCHIVES",
                        "the core members' archive control endpoints, host:port separated by commas").split(",")),
                streamId("PROJECTOR_CORE_ARCHIVE_CONTROL_STREAM_ID", required("PROJECTOR_CORE_ARCHIVE_CONTROL_STREAM_ID",
                        "the core archive's control request stream id, 10 unless the members set another")),
                required("PROJECTOR_POSTGRES_URL", "the JDBC URL of the projection database, no credential in it"),
                required("PROJECTOR_POSTGRES_USER", "the projector's database login"),
                // No default password: unset means Postgres auth fails loudly rather than shipping
                // a baked-in credential. Also accepts PROJECTOR_POSTGRES_PASSWORD_FILE (secret mount).
                secretOr("PROJECTOR_POSTGRES_PASSWORD", ""),
                !"false".equalsIgnoreCase(envOr("PROJECTOR_HALT_ON_GAP", "true")),
                port("PROJECTOR_METRICS_PORT", required("PROJECTOR_METRICS_PORT",
                        "the /metrics and /health port, 0 for an ephemeral one")),
                required("PROJECTOR_LOCAL_HOST", "the host the members' archives reply to"),
                IntegerSetting.parseLong("PROJECTOR_GAP_UNFILLED_PARK_MS",
                        envOr("PROJECTOR_GAP_UNFILLED_PARK_MS", Long.toString(DEFAULT_GAP_UNFILLED_PARK_MS))),
                genesisId(System.getenv(GENESIS_ID_ENV)));
    }

    /**
     * {@link #GENESIS_ID_ENV}: unset or blank is {@link ProjectorState.Cursor#NONE} (no genesis known: the cursor is
     * published under genesis -1); anything else must be an integer in 1..2^63-1, else the start is refused (exit 78).
     */
    static long genesisId(final String raw) {
        if (raw == null || raw.isBlank()) {
            return ProjectorState.Cursor.NONE;
        }
        final long id = IntegerSetting.parseLong(GENESIS_ID_ENV, raw.trim());
        if (id < 1) {
            throw new IllegalArgumentException(GENESIS_ID_ENV + "=" + id + " is not a genesis id (an integer in 1.."
                    + Long.MAX_VALUE + ")");
        }
        return id;
    }

    /** A stream id setting: an integer in 1..2^31-1. */
    static int streamId(final String name, final String raw) {
        final int id = IntegerSetting.parseInt(name, raw);
        if (id < 1) {
            throw new IllegalArgumentException(name + "=" + id + " is not a stream id (an integer in 1.."
                    + Integer.MAX_VALUE + ")");
        }
        return id;
    }

    /** A port setting: an integer in 0..65535 (0 asks the kernel for a free one). */
    static int port(final String name, final String raw) {
        final int port = IntegerSetting.parseInt(name, raw);
        if (port < 0 || port > 65_535) {
            throw new IllegalArgumentException(name + "=" + port + " is not a port (an integer in 0..65535)");
        }
        return port;
    }

    /** The refusal of a PROJECTOR_POSTGRES_URL that may carry a credential; never contains any byte of the URL. */
    static final String URL_CREDENTIAL_REFUSAL = "PROJECTOR_POSTGRES_URL may carry a credential (it contains an @, or"
            + " password after the ?); it is refused before any connection. Set the user in PROJECTOR_POSTGRES_USER"
            + " and the password in PROJECTOR_POSTGRES_PASSWORD or PROJECTOR_POSTGRES_PASSWORD_FILE";

    /**
     * Refuses a PostgreSQL URL that may carry a credential, before any pool or driver sees it (the driver and the
     * pool print the URL as given). Deliberately crude, it over-refuses: an {@code @} anywhere, or {@code password}
     * (any case) anywhere after the first {@code ?}. Masking instead would mean re-implementing the driver's parser.
     * A URL that passes is printed as configured.
     */
    static void requireNoCredentialInUrl(final String url) {
        if (url == null) {
            return;
        }
        final int query = url.indexOf('?');
        if (url.indexOf('@') >= 0
                || (query >= 0 && url.substring(query + 1).toLowerCase(java.util.Locale.ROOT).contains("password"))) {
            throw new IllegalArgumentException(URL_CREDENTIAL_REFUSAL);
        }
    }

    /** A setting with no default: unset or blank refuses the start (exit 78 through the settings phase). */
    static String required(final String key, final String what) {
        final String v = System.getenv(key);
        if (v == null || v.isBlank()) {
            throw new IllegalArgumentException(key + " is required (" + what + ")");
        }
        return v.trim();
    }

    private static String envOr(final String key, final String fallback) {
        final String v = System.getenv(key);
        return v == null || v.isBlank() ? fallback : v;
    }

    /** Like envOr, but also accepts KEY_FILE pointing at a secret file (mirrors OMS OMS_*_FILE). */
    private static String secretOr(final String key, final String fallback) {
        final String direct = System.getenv(key);
        if (direct != null && !direct.isBlank()) {
            return direct;
        }
        final String file = System.getenv(key + "_FILE");
        if (file != null && !file.isBlank()) {
            try {
                return Files.readString(Path.of(file)).trim();
            } catch (IOException e) {
                // the state of the host, not a setting: a startup failure, exit 1
                throw new IllegalStateException("Cannot read " + key + "_FILE " + file + ": "
                        + e.getMessage(), e);
            }
        }
        return fallback;
    }
}
