// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.openexchange.core.config.SettingRefused;
import com.zaxxer.hikari.HikariDataSource;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.CloseHelper;

import java.io.PrintStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The way out when the money history's database is lost, there is no backup of it, and no member's journal holds the
 * first movement any more: an operator records where the history begins, and why. Run with the projector's own settings,
 * while the projector is stopped:
 *
 * <pre>
 * java -cp core-projector.jar com.openexchange.core.projector.MoneyHistoryStart heads
 * ... MoneyHistoryStart begin --first-seq N --reason TEXT [--added-markets id=base:quote,...]
 * ... MoneyHistoryStart accept-totals --seq S --totals asset=amount,... --reason TEXT
 * </pre>
 *
 * <p>{@code heads} writes nothing: from which record on every configured member holds all of them ({@link JournalHeads}).
 *
 * <p>{@code begin} writes the start (migration V009) in one transaction. It is refused unless every configured member
 * answers, the lowest of those records is exactly {@code N} and above 1, no projector writes the database, and the
 * history is empty and has no start. It is a command and not a setting, so no restart can do it. The markets added
 * below {@code N} must be named, since their records are gone; their ids follow on from the stored ones.
 *
 * <p>{@code accept-totals} takes the core's total of every asset (available plus locked, over all users) as of the stored
 * movement {@code S}, once, and stores what the core held right before {@code N}. It proves nothing about the time
 * before {@code S}: see V009. It may run beside the projector.
 *
 * <p>Prints one JSON object. Exit 0 done, 1 a member or the database could not be read, 64 usage, 65 refused with nothing
 * changed, 78 a refused setting.
 */
public final class MoneyHistoryStart {

    static final int EXIT_UNREAD = 1;
    static final int EXIT_USAGE = 64;
    static final int EXIT_REFUSED = 65;
    static final int EXIT_CONFIG = 78;

    private static final String USAGE = "usage: MoneyHistoryStart heads"
            + " | begin --first-seq N --reason TEXT [--added-markets id=base:quote,...]"
            + " | accept-totals --seq S --totals asset=amount,... --reason TEXT";
    private static final Pattern MARKET = Pattern.compile("([1-9][0-9]?)=([0-9]{1,2}):([0-9]{1,2})");
    private static final Pattern TOTAL = Pattern.compile("([0-9]{1,2})=([0-9]{1,38})");

    /** Refused: nothing was changed. */
    static final class Refused extends RuntimeException {
        Refused(final String why) {
            super(why);
        }
    }

    private static final class Usage extends RuntimeException {
        Usage(final String why) {
            super(why);
        }
    }

    record AddedMarket(int id, int base, int quote) {
    }

    private MoneyHistoryStart() {
    }

    public static void main(final String[] args) {
        System.exit(run(args, System.out, System.err));
    }

    static int run(final String[] args, final PrintStream out, final PrintStream err) {
        try {
            if (args.length == 0) {
                throw new Usage("no command");
            }
            final Map<String, String> options = options(args);
            switch (args[0]) {
                case "heads" -> {
                    only(options);
                    final ProjectorCatalog catalog = SettingRefused.read(ProjectorCatalog::fromEnv);
                    out.println(json(readHeads(SettingRefused.read(ProjectorConfig::fromEnv), catalog)));
                }
                case "begin" -> {
                    only(options, "first-seq", "reason", "added-markets");
                    final long firstSeq = number(options, "first-seq");
                    final String reason = reason(options);
                    final List<AddedMarket> added = markets(options.get("added-markets"));
                    final ProjectorCatalog catalog = SettingRefused.read(ProjectorCatalog::fromEnv);
                    final ProjectorConfig config = SettingRefused.read(ProjectorConfig::fromEnv);
                    out.println(begin(config, catalog, readHeads(config, catalog), firstSeq, reason, added));
                }
                case "accept-totals" -> {
                    only(options, "seq", "totals", "reason");
                    final long seq = number(options, "seq");
                    final Map<Integer, BigInteger> totals = totals(options.get("totals"));
                    final String reason = reason(options);
                    final ProjectorCatalog catalog = SettingRefused.read(ProjectorCatalog::fromEnv);
                    final ProjectorConfig config = SettingRefused.read(ProjectorConfig::fromEnv);
                    try (Connection db = ProjectorMain.schemaConnection(config)) {
                        out.println(acceptTotals(db, catalog.genesisId(), seq, totals, reason));
                    }
                }
                default -> throw new Usage("unknown command " + args[0]);
            }
            return 0;
        } catch (final Usage e) {
            err.println(e.getMessage() + "; " + USAGE);
            return EXIT_USAGE;
        } catch (final SettingRefused e) {
            err.println(e.getMessage());
            return EXIT_CONFIG;
        } catch (final Refused | ProjectorSchema.Refused | PostgresMoneyJournalStore.AnotherWriter e) {
            err.println("REFUSED, nothing changed: " + e.getMessage());
            return EXIT_REFUSED;
        } catch (final JournalHeads.Unread e) {
            err.println("NOT DONE: " + e.getMessage() + ". Every configured member must answer: one that does not may hold"
                    + " older records");
            return EXIT_UNREAD;
        } catch (final SQLException | RuntimeException e) {
            err.println("NOT DONE: " + e.getMessage());
            return EXIT_UNREAD;
        }
    }

    // ---- the members ------------------------------------------------------------------------------------------------

    private static List<JournalHeads.Head> readHeads(final ProjectorConfig config, final ProjectorCatalog catalog) {
        final ProjectorDriver settings = SettingRefused.read(ProjectorDriver::fromEnv);
        final boolean external = settings.mode == ProjectorDriver.Mode.EXTERNAL;
        if (external) {
            settings.awaitExternalDriver(() -> false);
        }
        final MediaDriver driver = external ? null : MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName("/dev/shm/aeron-money-history-start-" + ProcessHandle.current().pid())
                .threadingMode(ThreadingMode.SHARED).dirDeleteOnStart(true).dirDeleteOnShutdown(true));
        try {
            return JournalHeads.read(config, catalog.genesisId(),
                    external ? settings.aeronDir : driver.aeronDirectoryName());
        } finally {
            CloseHelper.quietClose(driver);
        }
    }

    // ---- begin ------------------------------------------------------------------------------------------------------

    static String begin(final ProjectorConfig config, final ProjectorCatalog catalog, final List<JournalHeads.Head> heads,
                        final long firstSeq, final String reason, final List<AddedMarket> added) throws SQLException {
        final JournalHeads.Head lowest = lowest(heads);
        if (lowest.firstSeq() == 1) {
            throw new Refused(lowest.endpoint() + " still holds the first movement: the projector rebuilds the whole history"
                    + " from it, start it on this database");
        }
        if (lowest.firstSeq() != firstSeq) {
            throw new Refused("the longest unbroken journal any member holds begins at journalSeq=" + lowest.firstSeq() + " on "
                    + lowest.endpoint() + ", not " + firstSeq);
        }
        if (lowest.firstTimeUs() == 0) {
            throw new Refused("no record of " + lowest.endpoint() + " from journalSeq=" + firstSeq + " on has a time yet, so"
                    + " it cannot be said from when the history is complete; try again after the next movement");
        }
        try (HikariDataSource pool = new HikariDataSource(ProjectorMain.poolConfig(config));
             PostgresMoneyJournalStore writer = new PostgresMoneyJournalStore(pool);
             Connection db = ProjectorMain.schemaConnection(config)) {
            writer.awaitWriter(() -> false); // no projector writes meanwhile
            ProjectorSchema.migrate(db, ProjectorSchema.packaged(), System.err::println);
            catalog.bind(db);
            db.setAutoCommit(false);
            try {
                insertStart(db, catalog.genesisId(), lowest, reason, added);
                if (!writer.holdsWriter()) {
                    throw new SQLException("the writer lock's connection is lost");
                }
                db.commit();
            } catch (final SQLException | RuntimeException e) {
                db.rollback();
                throw e;
            }
        }
        return "{\"firstSeq\":" + firstSeq + ",\"firstTimeUs\":" + lowest.firstTimeUs() + ",\"addedMarkets\":" + added.size()
                + "}";
    }

    private static JournalHeads.Head lowest(final List<JournalHeads.Head> heads) {
        JournalHeads.Head lowest = null;
        for (final JournalHeads.Head head : heads) {
            if (head.firstSeq() > 0 && (lowest == null || head.firstSeq() < lowest.firstSeq())) {
                lowest = head;
            }
        }
        if (lowest == null) {
            throw new Refused("no member's money journal holds a record");
        }
        return lowest;
    }

    private static void insertStart(final Connection db, final long genesisId, final JournalHeads.Head first,
                                    final String reason, final List<AddedMarket> added) throws SQLException {
        try (Statement s = db.createStatement()) {
            s.execute("LOCK TABLE money_journal_leg, money_journal, money_market_asset, money_catalog "
                    + "IN SHARE ROW EXCLUSIVE MODE");
            if (bool(s, "SELECT EXISTS (SELECT FROM money_history_start)")) {
                throw new Refused("this history has a start already; a wrong one is not corrected, begin on a new, empty"
                        + " database");
            }
            if (bool(s, "SELECT EXISTS (SELECT FROM money_journal) OR EXISTS (SELECT FROM money_journal_leg) "
                    + "OR EXISTS (SELECT FROM money_journal_pruned_totals) "
                    + "OR NOT EXISTS (SELECT FROM money_journal_pruned WHERE singleton AND through_seq = 0)")) {
                throw new Refused("this history is not empty; a start is only for a database that lost everything");
            }
            addMarkets(db, s, added);
        }
        try (PreparedStatement ps = db.prepareStatement(
                "INSERT INTO money_history_start (genesis_id, first_seq, first_time_us, reason) VALUES (?, ?, ?, ?)")) {
            ps.setLong(1, genesisId);
            ps.setLong(2, first.firstSeq());
            ps.setLong(3, first.firstTimeUs());
            ps.setString(4, reason);
            ps.executeUpdate();
        }
        // the cutoff is strict, and the last lost movement can share its microsecond with the first one that is left
        try (PreparedStatement ps = db.prepareStatement("UPDATE money_journal_pruned SET through_seq = ?, "
                + "totals_unknown_through = ?, max_before_us = ?, updated_at = clock_timestamp() WHERE singleton")) {
            ps.setLong(1, first.firstSeq() - 1);
            ps.setLong(2, first.firstSeq() - 1);
            ps.setLong(3, first.firstTimeUs() + 1);
            ps.executeUpdate();
        }
    }

    private static void addMarkets(final Connection db, final Statement s, final List<AddedMarket> added)
            throws SQLException {
        int markets = integer(s, "SELECT count(*) FROM money_market_asset");
        int assets = integer(s, "SELECT asset_count FROM money_catalog");
        for (final AddedMarket m : added) {
            if (m.id() != markets + 1 || m.id() > ProjectorCatalog.MAX_MARKETS) {
                throw new Refused("market " + m.id() + " is not the next one after the " + markets + " stored");
            }
            final int high = Math.max(m.base(), m.quote());
            final int low = Math.min(m.base(), m.quote());
            if (high == low || high >= ProjectorCatalog.MAX_ASSETS || high > assets + 1 || high == assets + 1 && low != assets) {
                throw new Refused("market " + m.id() + " cannot have the assets " + m.base() + ":" + m.quote() + " after "
                        + assets + " known ones");
            }
            assets = Math.max(assets, high + 1);
            markets++;
            try (PreparedStatement ps = db.prepareStatement("INSERT INTO money_market_asset (market_id, base_asset_id, "
                    + "quote_asset_id, at_history_start) VALUES (?, ?, ?, TRUE)")) {
                ps.setInt(1, m.id());
                ps.setInt(2, m.base());
                ps.setInt(3, m.quote());
                ps.executeUpdate();
            }
        }
        s.executeUpdate("UPDATE money_catalog SET asset_count = " + assets);
    }

    // ---- accept-totals ----------------------------------------------------------------------------------------------

    /** The core's total per asset as of the stored movement {@code seq}; what it held right before the start is stored. */
    static String acceptTotals(final Connection db, final long genesisId, final long seq,
                               final Map<Integer, BigInteger> totals, final String reason) throws SQLException {
        db.setAutoCommit(false);
        try (Statement s = db.createStatement()) {
            // one snapshot for every read below, and no delete of old movements between them
            s.execute("LOCK TABLE money_journal_pruned, money_history_start IN SHARE ROW EXCLUSIVE MODE");
            final long firstSeq;
            try (ResultSet rs = s.executeQuery("SELECT genesis_id, first_seq, totals_seq FROM money_history_start")) {
                if (!rs.next()) {
                    throw new Refused("this history begins at the first movement: its sums are whole and nothing is accepted"
                            + " in their place");
                }
                if (rs.getLong(1) != genesisId) {
                    throw new Refused("this history is of genesis " + rs.getLong(1) + ", the settings name " + genesisId);
                }
                firstSeq = rs.getLong(2);
                final long accepted = rs.getLong(3);
                if (!rs.wasNull()) {
                    throw new Refused("totals were accepted already, as of journalSeq=" + accepted);
                }
            }
            final int assets = integer(s, "SELECT asset_count FROM money_catalog");
            for (int asset = 0; asset < assets; asset++) {
                if (!totals.containsKey(asset)) {
                    throw new Refused("no total for asset " + asset + " of " + assets);
                }
            }
            if (totals.size() != assets) {
                throw new Refused("totals of " + totals.size() + " assets, the history has " + assets);
            }
            final long pruned;
            try (ResultSet rs = s.executeQuery("SELECT through_seq FROM money_journal_pruned WHERE singleton")) {
                pruned = rs.next() ? rs.getLong(1) : -1;
            }
            if (pruned < 0 || seq <= pruned || seq < firstSeq) {
                throw new Refused("journalSeq=" + seq + " is not a stored movement");
            }
            final long timeUs;
            try (PreparedStatement ps = db.prepareStatement("SELECT count(*), max(journal_seq), max(cluster_time_us) "
                    + "FROM money_journal WHERE journal_seq <= ?")) {
                ps.setLong(1, seq);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    if (rs.getLong(2) != seq) {
                        throw new Refused("journalSeq=" + seq + " is not a stored movement");
                    }
                    if (rs.getLong(1) != seq - pruned) {
                        throw new Refused("movements are missing between journalSeq=" + (pruned + 1) + " and " + seq);
                    }
                    timeUs = rs.getLong(3);
                    if (timeUs == 0) {
                        throw new Refused("no movement up to journalSeq=" + seq + " has a time");
                    }
                }
            }
            final Map<Integer, BigInteger> since = new HashMap<>();
            try (PreparedStatement ps = db.prepareStatement("SELECT asset_id, "
                    + "sum(CASE movement_type WHEN 2 THEN amount ELSE -amount END) FROM ("
                    + "SELECT asset_id, movement_type, amount::numeric AS amount FROM money_journal "
                    + "WHERE journal_seq <= ? AND movement_type IN (2, 3) UNION ALL "
                    + "SELECT asset_id, movement_type, amount FROM money_journal_pruned_totals "
                    + "WHERE movement_type IN (2, 3)) m GROUP BY asset_id")) {
                ps.setLong(1, seq);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        since.put(rs.getInt(1), rs.getBigDecimal(2).toBigIntegerExact());
                    }
                }
            }
            final StringBuilder opening = new StringBuilder();
            try (PreparedStatement ps = db.prepareStatement(
                    "INSERT INTO money_history_start_totals (asset_id, amount) VALUES (?, ?)")) {
                for (final Map.Entry<Integer, BigInteger> total : new TreeMap<>(totals).entrySet()) {
                    final BigInteger before = total.getValue().subtract(since.getOrDefault(total.getKey(), BigInteger.ZERO));
                    if (before.signum() < 0) {
                        throw new Refused("asset " + total.getKey() + ": the core would have held " + before + " before"
                                + " journalSeq=" + firstSeq + ", so this total does not belong to journalSeq=" + seq);
                    }
                    ps.setInt(1, total.getKey());
                    ps.setBigDecimal(2, new BigDecimal(before));
                    ps.addBatch();
                    opening.append(opening.isEmpty() ? "" : ",").append('"').append(total.getKey()).append("\":\"")
                            .append(before).append('"');
                }
                ps.executeBatch();
            }
            try (PreparedStatement ps = db.prepareStatement("UPDATE money_history_start SET totals_seq = ?, "
                    + "totals_time_us = ?, totals_reason = ?, totals_set_at = clock_timestamp() WHERE singleton")) {
                ps.setLong(1, seq);
                ps.setLong(2, timeUs);
                ps.setString(3, reason);
                ps.executeUpdate();
            }
            db.commit();
            return "{\"totalsSeq\":" + seq + ",\"provenFromUs\":" + timeUs + ",\"opening\":{" + opening + "}}";
        } catch (final SQLException | RuntimeException e) {
            db.rollback();
            throw e;
        } finally {
            db.setAutoCommit(true);
        }
    }

    // ---- the command line -------------------------------------------------------------------------------------------

    private static Map<String, String> options(final String[] args) {
        final Map<String, String> out = new HashMap<>();
        for (int i = 1; i < args.length; i += 2) {
            if (!args[i].startsWith("--") || i + 1 == args.length || out.put(args[i].substring(2), args[i + 1]) != null) {
                throw new Usage("options are --name value, each once: " + args[i]);
            }
        }
        return out;
    }

    private static void only(final Map<String, String> options, final String... known) {
        for (final String name : options.keySet()) {
            if (!List.of(known).contains(name)) {
                throw new Usage("unknown option --" + name);
            }
        }
    }

    private static long number(final Map<String, String> options, final String name) {
        final String v = options.get(name);
        if (v == null || !v.matches("[1-9][0-9]{0,17}")) {
            throw new Usage("--" + name + " must be a journalSeq");
        }
        return Long.parseLong(v);
    }

    private static String reason(final Map<String, String> options) {
        final String v = options.get("reason");
        if (v == null || v.isBlank()) {
            throw new Usage("--reason is required: it is kept with the history");
        }
        return v.strip();
    }

    static List<AddedMarket> markets(final String text) {
        final List<AddedMarket> out = new ArrayList<>();
        if (text != null) {
            for (final String one : text.split(",", -1)) {
                final Matcher m = MARKET.matcher(one);
                if (!m.matches()) {
                    throw new Usage("--added-markets is id=base:quote separated by commas, not " + one);
                }
                out.add(new AddedMarket(Integer.parseInt(m.group(1)), Integer.parseInt(m.group(2)),
                        Integer.parseInt(m.group(3))));
            }
        }
        return out;
    }

    private static Map<Integer, BigInteger> totals(final String text) {
        final Map<Integer, BigInteger> out = new HashMap<>();
        for (final String one : String.valueOf(text).split(",", -1)) {
            final Matcher m = TOTAL.matcher(one);
            if (!m.matches() || out.put(Integer.parseInt(m.group(1)), new BigInteger(m.group(2))) != null) {
                throw new Usage("--totals is asset=amount separated by commas, each asset once, not " + one);
            }
        }
        return out;
    }

    private static String json(final List<JournalHeads.Head> heads) {
        final StringBuilder sb = new StringBuilder("{\"heads\":[");
        for (final JournalHeads.Head h : heads) {
            sb.append(sb.charAt(sb.length() - 1) == '[' ? "" : ",").append("{\"endpoint\":\"").append(h.endpoint())
                    .append("\",\"firstSeq\":").append(h.firstSeq()).append(",\"firstTimeUs\":").append(h.firstTimeUs())
                    .append('}');
        }
        return sb.append("]}").toString();
    }

    private static boolean bool(final Statement s, final String sql) throws SQLException {
        try (ResultSet rs = s.executeQuery(sql)) {
            return rs.next() && rs.getBoolean(1);
        }
    }

    private static int integer(final Statement s, final String sql) throws SQLException {
        try (ResultSet rs = s.executeQuery(sql)) {
            if (!rs.next()) {
                throw new Refused("this database has no catalog identity");
            }
            return rs.getInt(1);
        }
    }
}
