// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

/**
 * The one PostgreSQL session that may write the money history of a database: it holds the session advisory lock
 * {@link #LOCK_KEY}, and every write runs on this same connection. The lock and the right to write therefore end
 * together: when the connection breaks, PostgreSQL ends the session, rolls its open transaction back and only then
 * frees the lock, so nothing of an old writer can commit after another one took over.
 *
 * <p>The connection is not from the pool: a pooled one could be handed out, or kept open, with the lock on it. A
 * connection pooler that shares server sessions between transactions cannot carry the lock; {@link #lockForTransaction}
 * and {@link #holds} then fail and nothing is written.
 */
final class WriterSession implements AutoCloseable {

    /** The advisory lock of the money history's writer: the eight bytes "oemnywrt" as a big-endian int64. */
    static final long LOCK_KEY = 0x6F656D6E79777274L;

    private static final String HOLDER = """
            SELECT 'PostgreSQL session pid ' || l.pid || ' (' || COALESCE(a.application_name, 'unknown') || ', from '
                   || COALESCE(host(a.client_addr), 'a local socket') || ', since '
                   || COALESCE(to_char(a.backend_start AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'), 'unknown') || ')'
            FROM pg_locks l LEFT JOIN pg_stat_activity a ON a.pid = l.pid
            WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
              AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
              AND ((l.classid::bigint << 32) | l.objid::bigint) = ?
            """;

    private final Connection connection;

    private WriterSession(final Connection connection) {
        this.connection = connection;
    }

    /** What {@link #open} answered: a session that holds the lock, or who holds it. */
    record Attempt(WriterSession session, String holder) {
    }

    /** The server ends a statement of the agent after this. */
    static final String STATEMENT_TIMEOUT = "SET statement_timeout = '30s'";

    /**
     * The driver's limits for every connection the agent waits on. The socket timeout is above the statement timeout: a
     * server that answers ends a blocked statement itself, a network that does not answer ends here instead of holding
     * the agent for ever.
     */
    static Properties limits() {
        final Properties p = new Properties();
        p.setProperty("connectTimeout", "5");
        p.setProperty("tcpKeepAlive", "true");
        p.setProperty("socketTimeout", "60");
        return p;
    }

    /** One attempt to become the writer; never waits for the lock. */
    static Attempt open(final String url, final String user, final String password) throws SQLException {
        final Properties p = limits();
        p.setProperty("user", user);
        if (password != null) {
            p.setProperty("password", password);
        }
        p.setProperty("ApplicationName", "money-projector writer, process " + ProcessHandle.current().pid());
        final Connection c = DriverManager.getConnection(url, p);
        try {
            try (Statement s = c.createStatement()) {
                s.execute(STATEMENT_TIMEOUT);
                // The server drops the session, and with it the lock, about 25 s after this host vanished without
                // closing the connection; its own default is two hours.
                s.execute("SET tcp_keepalives_idle = 10");
                s.execute("SET tcp_keepalives_interval = 5");
                s.execute("SET tcp_keepalives_count = 3");
                s.execute("SET tcp_user_timeout = 25000");
            }
            if (lock(c, "SELECT pg_try_advisory_lock(?)")) {
                return new Attempt(new WriterSession(c), null);
            }
            final String holder = holder(c);
            c.close();
            return new Attempt(null, holder);
        } catch (final SQLException e) {
            closeQuietly(c);
            throw e;
        }
    }

    Connection connection() {
        return connection;
    }

    /**
     * Inside a write transaction: false when another session holds the lock, so this one is not the writer (any more).
     * The writer's own session takes its lock again; the second hold ends with the transaction.
     */
    boolean lockForTransaction() throws SQLException {
        return lock(connection, "SELECT pg_try_advisory_xact_lock(?)");
    }

    /** True while this session still answers and holds the lock. */
    boolean holds() {
        try (PreparedStatement ps = connection.prepareStatement("SELECT EXISTS (SELECT FROM pg_locks l "
                + "WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1 AND l.pid = pg_backend_pid() "
                + "AND ((l.classid::bigint << 32) | l.objid::bigint) = ?)")) {
            ps.setLong(1, LOCK_KEY);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        } catch (final SQLException e) {
            return false;
        }
    }

    @Override
    public void close() {
        closeQuietly(connection);
    }

    private static boolean lock(final Connection c, final String sql) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setLong(1, LOCK_KEY);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    private static String holder(final Connection c) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(HOLDER)) {
            ps.setLong(1, LOCK_KEY);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : "a PostgreSQL session that has just ended";
            }
        }
    }

    private static void closeQuietly(final Connection c) {
        try {
            c.close();
        } catch (final SQLException ignored) {
            // a broken connection: the server ends the session and frees the lock
        }
    }
}
