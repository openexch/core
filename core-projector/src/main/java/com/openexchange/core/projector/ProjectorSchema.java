// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.openexchange.cluster.EngineLifecycle;
import org.postgresql.util.PSQLException;
import org.postgresql.util.ServerErrorMessage;

import java.io.IOException;
import java.io.InputStream;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * The money projection's schema: the packaged migrations ({@code db/migration/V<n>__<name>.sql} of this jar), applied
 * by the projector itself at its start, before anything else touches the database.
 *
 * <p>Under a session advisory lock (two projectors, or a projector and another applier, starting at once take turns;
 * the second finds the work done) the record {@link #RECORD} is read: one row per applied migration, its file name and
 * the sha256 of the file's bytes. The record must be V001 to Vk without a gap, each row naming the file and the sha256
 * this jar carries; then V(k+1) to Vn are applied in order, each in its own transaction together with its record row.
 * Anything else refuses the start ({@link Refused}, exit 78), changing nothing:
 * <ul>
 *   <li>a recorded sha256 or name that differs from the jar's (a file edited after it was applied, or another
 *       build);</li>
 *   <li>a recorded version this jar does not carry (the database is ahead: an older projector over a newer
 *       schema);</li>
 *   <li>a gap in the record;</li>
 *   <li>no record, but relations the migrations create are there (a database migrated by hand: what was run, and
 *       which revision of each file, is unknown, so it is not adopted by guess);</li>
 *   <li>a migration the database refuses (V004 and V005 refuse a history of the previous journal layout or unit): its
 *       transaction rolls back, nothing of it and no record row stays.</li>
 * </ul>
 * A failure a restart can fix (the connection, a lock or statement timeout, a serialization failure) is not a
 * refusal: it propagates as an {@link IllegalStateException} (exit 1) with the same rollback.
 *
 * <p>The record, its columns and the lock key are shared with any other applier of this schema (an installer), so
 * either may apply it and each accepts what the other recorded. The files are run as they are, so their sha256 never changes: a file's own
 * {@code BEGIN;} and {@code COMMIT;} (V004, V005) are left out because the applier holds the transaction; any other
 * transaction control at the top level of a file refuses it.
 */
public final class ProjectorSchema {

    /** The record of the applied migrations. */
    public static final String RECORD = "core_money_schema_migrations";
    /** The advisory lock of every applier of this schema: the eight bytes "oemnysch" as a big-endian int64. */
    public static final long LOCK_KEY = 0x6F656D6E79736368L;

    private static final String RECORD_DDL = "CREATE TABLE IF NOT EXISTS " + RECORD + " (version INTEGER PRIMARY KEY, "
            + "name TEXT NOT NULL, sha256 TEXT NOT NULL, how TEXT NOT NULL CHECK (how IN ('applied', 'adopted')), "
            + "recorded_at TIMESTAMPTZ NOT NULL DEFAULT now())";
    private static final Pattern FILE_NAME = Pattern.compile("V(\\d+)__([A-Za-z0-9_]+)\\.sql");
    private static final Pattern CREATED_RELATION = Pattern.compile(
            "(?i)\\bCREATE\\s+(?:OR\\s+REPLACE\\s+)?(?:UNIQUE\\s+)?(?:TABLE|INDEX|VIEW|MATERIALIZED\\s+VIEW)\\s+"
                    + "(?:IF\\s+NOT\\s+EXISTS\\s+)?([A-Za-z_][A-Za-z0-9_]*)");
    private static final Set<String> TRANSACTION_CONTROL = Set.of("BEGIN", "COMMIT", "END", "ROLLBACK", "ABORT",
            "START", "SAVEPOINT", "RELEASE", "PREPARE");

    /** One packaged migration: its version, its file name, its text and the sha256 of its bytes (lower-case hex). */
    public record Migration(int version, String name, String sql, String sha256) {

        /** The statements the applier runs: the file's top-level statements without its own BEGIN and COMMIT. */
        List<String> statements() {
            return ProjectorSchema.statements(name, sql);
        }
    }

    /** What a run found and did. */
    public record Outcome(List<String> present, List<String> applied) {
    }

    /** A start refused on the schema: a restart does not fix it. */
    public static final class Refused extends RuntimeException {

        Refused(final String reason) {
            super("money schema refused: " + reason);
        }

        /** The lifecycle's exit for a refusal a restart cannot fix. */
        public int exitCode() {
            return EngineLifecycle.EXIT_CONFIG;
        }
    }

    private ProjectorSchema() {
    }

    /**
     * Applies what the database does not record yet, on {@code connection} (left in autocommit, the lock released).
     *
     * @throws Refused               the database and this jar disagree, or the database refused a migration
     * @throws IllegalStateException a failure a restart may fix; nothing of the failed migration stays
     */
    public static Outcome migrate(final Connection connection, final List<Migration> migrations,
                                  final Consumer<String> log) {
        requireContiguous(migrations);
        try {
            connection.setAutoCommit(true);
            try (PreparedStatement lock = connection.prepareStatement("SELECT pg_advisory_lock(?)")) {
                lock.setLong(1, LOCK_KEY);
                lock.execute();
            }
            try {
                return migrateLocked(connection, migrations, log);
            } finally {
                try {
                    if (!connection.getAutoCommit()) {
                        connection.rollback();
                        connection.setAutoCommit(true);
                    }
                    try (PreparedStatement unlock = connection.prepareStatement("SELECT pg_advisory_unlock(?)")) {
                        unlock.setLong(1, LOCK_KEY);
                        unlock.execute();
                    }
                } catch (final SQLException ignored) {
                    // a broken connection releases the session lock with it
                }
            }
        } catch (final SQLException e) {
            throw new IllegalStateException("money schema: " + describe(e), e);
        }
    }

    private static Outcome migrateLocked(final Connection c, final List<Migration> migrations,
                                         final Consumer<String> log) throws SQLException {
        final TreeMap<Integer, String[]> recorded = new TreeMap<>();
        if (recordExists(c)) {
            try (Statement s = c.createStatement();
                 ResultSet rs = s.executeQuery("SELECT version, name, sha256 FROM " + RECORD + " ORDER BY version")) {
                while (rs.next()) {
                    recorded.put(rs.getInt(1), new String[] {rs.getString(2), rs.getString(3)});
                }
            }
        }
        final int carried = migrations.size();
        if (!recorded.isEmpty() && recorded.lastKey() > carried) {
            final int v = recorded.lastKey();
            throw new Refused("the database records version " + v + " (" + recorded.get(v)[0] + "), which this build "
                    + "does not carry (it carries V001 to " + label(carried) + "): the database is ahead of this "
                    + "projector; run the build that applied it, or a newer one");
        }
        int expected = 1;
        for (final int v : recorded.keySet()) {
            if (v != expected) {
                throw new Refused("the record " + RECORD + " has a gap: version " + v + " is recorded, "
                        + label(expected) + " is not; the database holds a schema no build applied in order");
            }
            final Migration m = migrations.get(v - 1);
            final String[] row = recorded.get(v);
            if (!m.name().equals(row[0]) || !m.sha256().equals(row[1])) {
                throw new Refused(label(v) + " is recorded as " + row[0] + " with sha256 " + row[1] + ", this build "
                        + "carries " + m.name() + " with sha256 " + m.sha256() + ": the database holds another schema "
                        + "than the one this build writes");
            }
            expected++;
        }
        if (recorded.isEmpty()) {
            final List<String> found = existingRelations(c, migrations);
            if (!found.isEmpty()) {
                throw new Refused("the database holds relations of the money schema (" + String.join(", ", found)
                        + ") but no record of their migrations (" + RECORD + "): it was migrated by hand, and what ran "
                        + "is unknown. Point PROJECTOR_POSTGRES_URL at an empty database (the projector rebuilds the "
                        + "history from the journal), or drop these relations");
            }
        }
        final List<String> present = new ArrayList<>();
        for (final int v : recorded.keySet()) {
            present.add(migrations.get(v - 1).name());
        }
        final List<String> applied = new ArrayList<>();
        try (Statement s = c.createStatement()) {
            s.execute(RECORD_DDL);
        }
        for (final Migration m : migrations.subList(recorded.size(), carried)) {
            apply(c, m);
            applied.add(m.name());
            log.accept("[PROJECTOR] money schema: applied " + m.name() + " (sha256 " + m.sha256() + ")");
        }
        log.accept("[PROJECTOR] money schema: V001 to " + label(carried) + " recorded in " + RECORD + "; applied "
                + (applied.isEmpty() ? "none" : String.join(", ", applied)));
        return new Outcome(Collections.unmodifiableList(present), Collections.unmodifiableList(applied));
    }

    private static void apply(final Connection c, final Migration m) throws SQLException {
        final List<String> statements = m.statements();
        c.setAutoCommit(false);
        try {
            try (Statement s = c.createStatement()) {
                s.setEscapeProcessing(false);
                for (final String sql : statements) {
                    s.execute(sql);
                }
            }
            try (PreparedStatement insert = c.prepareStatement("INSERT INTO " + RECORD
                    + " (version, name, sha256, how) VALUES (?, ?, ?, 'applied')")) {
                insert.setInt(1, m.version());
                insert.setString(2, m.name());
                insert.setString(3, m.sha256());
                insert.executeUpdate();
            }
            c.commit();
        } catch (final SQLException e) {
            try {
                c.rollback();
            } catch (final SQLException ignored) {
                // the connection is gone: the server rolled the transaction back with it
            }
            if (transientFailure(e)) {
                throw new IllegalStateException("money schema: " + m.name() + " failed, nothing of it was applied: "
                        + describe(e), e);
            }
            throw new Refused(m.name() + " was refused by the database, nothing of it was applied: " + describe(e)
                    + hint(e));
        } finally {
            try {
                c.setAutoCommit(true);
            } catch (final SQLException ignored) {
                // a closed connection
            }
        }
    }

    /** Connection loss, resources, a timeout, a cancel or a serialization failure: a restart may succeed. */
    static boolean transientFailure(final SQLException e) {
        final String state = e.getSQLState();
        if (state == null || state.length() < 2) {
            return true;
        }
        final String cls = state.substring(0, 2);
        return cls.equals("08") || cls.equals("40") || cls.equals("53") || cls.equals("57") || state.equals("55P03");
    }

    private static String hint(final SQLException e) {
        final String message = String.valueOf(e.getMessage()).toLowerCase(Locale.ROOT);
        if (message.contains("permission denied to create role")) {
            return " (the projector's login has no CREATEROLE: create oe_money_reader and oe_history_pruner first, "
                    + "CREATE ROLE <name> NOLOGIN as a superuser)";
        }
        return "";
    }

    private static String describe(final SQLException e) {
        String message = e.getMessage();
        if (e instanceof PSQLException p) {
            final ServerErrorMessage server = p.getServerErrorMessage();
            if (server != null && server.getMessage() != null) {
                message = server.getMessage();
            }
        }
        return String.valueOf(message).replace('\n', ' ') + " (SQLSTATE " + e.getSQLState() + ")";
    }

    private static boolean recordExists(final Connection c) throws SQLException {
        try (PreparedStatement s = c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")) {
            s.setString(1, RECORD);
            try (ResultSet rs = s.executeQuery()) {
                rs.next();
                return rs.getBoolean(1);
            }
        }
    }

    /** The relations any migration creates that exist in the login's search path, in file order. */
    private static List<String> existingRelations(final Connection c, final List<Migration> migrations)
            throws SQLException {
        final Set<String> created = new LinkedHashSet<>();
        for (final Migration m : migrations) {
            created.addAll(createdRelations(m.sql()));
        }
        final List<String> found = new ArrayList<>();
        try (PreparedStatement s = c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")) {
            for (final String name : created) {
                s.setString(1, name);
                try (ResultSet rs = s.executeQuery()) {
                    rs.next();
                    if (rs.getBoolean(1)) {
                        found.add(name);
                    }
                }
            }
        }
        return found;
    }

    static List<String> createdRelations(final String sql) {
        final List<String> out = new ArrayList<>();
        final Matcher m = CREATED_RELATION.matcher(sql.replaceAll("--[^\n]*", ""));
        while (m.find()) {
            out.add(m.group(1).toLowerCase(Locale.ROOT));
        }
        return out;
    }

    static String label(final int version) {
        return String.format(Locale.ROOT, "V%03d", version);
    }

    private static void requireContiguous(final List<Migration> migrations) {
        if (migrations.isEmpty()) {
            throw new Refused("this build carries no db/migration/V<n>__<name>.sql");
        }
        for (int i = 0; i < migrations.size(); i++) {
            if (migrations.get(i).version() != i + 1) {
                throw new Refused("this build's migrations are not V001 to " + label(migrations.size())
                        + " without a gap (found " + migrations.get(i).name() + " at position " + (i + 1) + ")");
            }
        }
    }

    // ---- the packaged migrations ------------------------------------------------------------------------------------

    /** The migrations of this jar (or of the class directory this class was loaded from), in version order. */
    public static List<Migration> packaged() {
        final TreeMap<Integer, Migration> out = new TreeMap<>();
        try {
            final Path source = Path.of(ProjectorSchema.class.getProtectionDomain().getCodeSource().getLocation()
                    .toURI());
            if (Files.isDirectory(source)) {
                final Path dir = source.resolve("db/migration");
                if (Files.isDirectory(dir)) {
                    try (Stream<Path> files = Files.list(dir)) {
                        for (final Path f : files.sorted().toList()) {
                            add(out, f.getFileName().toString(), Files.readAllBytes(f));
                        }
                    }
                }
            } else {
                try (JarFile jar = new JarFile(source.toFile())) {
                    for (final JarEntry e : Collections.list(jar.entries())) {
                        final String n = e.getName();
                        if (!e.isDirectory() && n.startsWith("db/migration/") && n.indexOf('/', 13) < 0) {
                            try (InputStream in = jar.getInputStream(e)) {
                                add(out, n.substring(13), in.readAllBytes());
                            }
                        }
                    }
                }
            }
        } catch (final IOException | URISyntaxException e) {
            throw new IllegalStateException("money schema: reading the packaged migrations: " + e, e);
        }
        final List<Migration> list = List.copyOf(out.values());
        requireContiguous(list);
        return list;
    }

    private static void add(final TreeMap<Integer, Migration> out, final String fileName, final byte[] bytes) {
        final Migration m = migration(fileName, bytes);
        final Migration previous = out.put(m.version(), m);
        if (previous != null) {
            throw new Refused("this build carries version " + m.version() + " twice (" + previous.name() + ", "
                    + fileName + ")");
        }
    }

    /** A migration from its file name ({@code V<n>__<name>.sql}) and bytes (UTF-8). */
    public static Migration migration(final String fileName, final byte[] bytes) {
        final Matcher m = FILE_NAME.matcher(fileName);
        if (!m.matches()) {
            throw new Refused("db/migration/" + fileName + " is not named V<n>__<name>.sql");
        }
        final MessageDigest sha;
        try {
            sha = MessageDigest.getInstance("SHA-256");
        } catch (final NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        return new Migration(Integer.parseInt(m.group(1)), fileName, new String(bytes, StandardCharsets.UTF_8),
                HexFormat.of().formatHex(sha.digest(bytes)));
    }

    // ---- the statements of a file -----------------------------------------------------------------------------------

    /**
     * The top-level statements of {@code sql} (split at semicolons outside comments, quotes and dollar quotes), without
     * a leading {@code BEGIN;} and a trailing {@code COMMIT;}, which must then come as that pair. Statements that are
     * only comments are dropped. Any other top-level transaction control refuses the file.
     */
    static List<String> statements(final String name, final String sql) {
        final List<String> all = new ArrayList<>();
        final int n = sql.length();
        int start = 0;
        int i = 0;
        while (i < n) {
            final char ch = sql.charAt(i);
            if (ch == '-' && i + 1 < n && sql.charAt(i + 1) == '-') {
                final int eol = sql.indexOf('\n', i);
                i = eol < 0 ? n : eol + 1;
            } else if (ch == '/' && i + 1 < n && sql.charAt(i + 1) == '*') {
                int depth = 1;
                i += 2;
                while (i < n && depth > 0) {
                    if (sql.startsWith("/*", i)) {
                        depth++;
                        i += 2;
                    } else if (sql.startsWith("*/", i)) {
                        depth--;
                        i += 2;
                    } else {
                        i++;
                    }
                }
                if (depth > 0) {
                    throw new Refused(name + ": an unterminated comment");
                }
            } else if (ch == '\'' || ch == '"') {
                i++;
                while (true) {
                    if (i >= n) {
                        throw new Refused(name + ": an unterminated quote");
                    }
                    if (sql.charAt(i) == ch) {
                        if (i + 1 < n && sql.charAt(i + 1) == ch) {
                            i += 2;
                            continue;
                        }
                        i++;
                        break;
                    }
                    i++;
                }
            } else if (ch == '$' && (i == 0 || !identifierPart(sql.charAt(i - 1)))) {
                int j = i + 1;
                while (j < n && (j == i + 1 ? identifierStart(sql.charAt(j)) : tagPart(sql.charAt(j)))) {
                    j++;
                }
                if (j < n && sql.charAt(j) == '$') {
                    final String tag = sql.substring(i, j + 1);
                    final int close = sql.indexOf(tag, j + 1);
                    if (close < 0) {
                        throw new Refused(name + ": an unterminated " + tag + " quote");
                    }
                    i = close + tag.length();
                } else {
                    i++;
                }
            } else if (ch == ';') {
                all.add(sql.substring(start, i));
                start = i + 1;
                i++;
            } else {
                i++;
            }
        }
        all.add(sql.substring(start));
        final List<String> statements = new ArrayList<>();
        final List<String> keywords = new ArrayList<>();
        for (final String s : all) {
            final String head = withoutComments(s).strip();
            if (head.isEmpty()) {
                continue;
            }
            statements.add(s);
            keywords.add(head.split("\\s+", 2)[0].toUpperCase(Locale.ROOT));
        }
        final int last = keywords.size() - 1;
        final boolean wrapped = last >= 1 && keywords.get(0).equals("BEGIN") && keywords.get(last).equals("COMMIT")
                && withoutComments(statements.get(0)).strip().equalsIgnoreCase("BEGIN")
                && withoutComments(statements.get(last)).strip().equalsIgnoreCase("COMMIT");
        final List<String> body = wrapped ? statements.subList(1, last) : statements;
        for (final String s : body) {
            final String keyword = withoutComments(s).strip().split("\\s+", 2)[0].toUpperCase(Locale.ROOT);
            if (TRANSACTION_CONTROL.contains(keyword)) {
                throw new Refused(name + " controls its transaction (" + withoutComments(s).strip() + "): the applier "
                        + "holds one transaction per migration, a file may only wrap itself in BEGIN; ... COMMIT;");
            }
        }
        return List.copyOf(body);
    }

    private static String withoutComments(final String s) {
        return s.replaceAll("--[^\n]*", "").replaceAll("(?s)/\\*.*?\\*/", "");
    }

    private static boolean identifierStart(final char c) {
        return Character.isLetter(c) || c == '_';
    }

    private static boolean tagPart(final char c) {
        return Character.isLetterOrDigit(c) || c == '_';
    }

    private static boolean identifierPart(final char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '$';
    }
}
