// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.zaxxer.hikari.HikariDataSource;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * PostgreSQL-backed money-journal store: one batched, atomic transaction projects a run of
 * {@link MoneyJournalRecord}s into {@code money_journal} (header, one row per journalSeq) and
 * {@code money_journal_leg} (the exploded balance-after facts) with
 * setAutoCommit(false), addBatch, executeBatch and commit or rollback.
 *
 * One writer per database: {@link #project} runs only on the {@link WriterSession}, the connection that holds the
 * writer lock ({@link #awaitWriter}). A stored row is never overwritten and never passed over unread: a journalSeq that
 * is already stored is compared with the record in the same transaction, an equal one passes, a different one is a
 * {@link RowConflict} and nothing of the batch is committed. Postgres is the projector's authoritative high-water:
 * nothing is skipped on a failure, the whole transaction rolls back and is retried from the PG high-water. A record at
 * or below the high-water is not inserted at all: the agent compares it with {@link #load stored rows} and halts on a
 * difference.
 *
 * The requestId columns (migration V004) carry a deposit's or withdrawal's requestId as the journal does; a schema
 * without them parks the agent ({@link #missingColumns}), so V004 is applied before this build projects.
 *
 * Age-based retention (migration V003, {@code money_history_prune_v2}) deletes the oldest movements, never the newest:
 * the high-water stays. {@link #prunedMark} is what that delete recorded, the one fact that lets the agent tell a row
 * retention deleted from a row that is lost.
 *
 * The canonical dump ({@link #CANONICAL_DUMP}, {@link #canonicalDump}) names every column that is a function of the
 * journal bytes, in a fixed order, ordered by primary key; {@link #WALL_CLOCK_COLUMNS} are the only columns it leaves
 * out. Two projections of one journal have equal canonical dumps.
 */
public final class PostgresMoneyJournalStore implements AutoCloseable {

    private static final String INSERT_HEADER = """
            INSERT INTO money_journal
                (journal_seq, log_position, movement_type, cluster_time_us, user_id, asset_id, amount, balance_after,
                 trade_id, market_id, price, quantity, buyer_user_id, seller_user_id, taker_is_buy,
                 request_id_high, request_id_low, base_asset_id, quote_asset_id, asset_count)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private static final String INSERT_LEG = """
            INSERT INTO money_journal_leg
                (journal_seq, leg_no, user_id, asset_id, asset_role, balance_after, delta)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """;

    /** The greatest stored journalSeq; on an empty history the one right below its start, 0 when it begins at 1. */
    private static final String MAX_SEQ = """
            SELECT COALESCE((SELECT MAX(journal_seq) FROM money_journal),
                            (SELECT first_seq - 1 FROM money_history_start), 0)
            """;
    private static final String START = "SELECT first_seq, first_time_us FROM money_history_start";
    private static final String NEWEST_LOG_POSITION =
            "SELECT log_position FROM money_journal ORDER BY journal_seq DESC LIMIT 1";
    /** True when a commit of this session is on the disk, and whole, once it is answered. */
    private static final String COMMITS_DURABLY = "SELECT current_setting('fsync') = 'on' "
            + "AND current_setting('full_page_writes') = 'on' AND current_setting('synchronous_commit') <> 'off'";

    /** The columns of the projection's tables as the login sees them (its search path's first schema). */
    private static final String COLUMNS = """
            SELECT table_name, column_name FROM information_schema.columns
            WHERE table_schema = current_schema() AND table_name IN ('money_journal', 'money_journal_leg')
            """;

    /** Table -> its dumped columns in dump order (the first column, or two, are its primary key). */
    public static final Map<String, List<String>> CANONICAL_DUMP = Map.of(
            "money_journal", List.of("journal_seq", "log_position", "movement_type", "cluster_time_us", "user_id",
                    "asset_id", "amount", "balance_after", "trade_id", "market_id", "price", "quantity",
                    "buyer_user_id", "seller_user_id", "taker_is_buy", "request_id_high", "request_id_low",
                    "base_asset_id", "quote_asset_id", "asset_count"),
            "money_journal_leg", List.of("journal_seq", "leg_no", "user_id", "asset_id", "asset_role",
                    "balance_after", "delta"));
    /** Table -> its primary key, the dump's order. */
    public static final Map<String, String> CANONICAL_ORDER = Map.of(
            "money_journal", "journal_seq",
            "money_journal_leg", "journal_seq, leg_no");
    /** The columns that are not a function of the journal (insert time): never dumped, never compared. */
    public static final Map<String, List<String>> WALL_CLOCK_COLUMNS = Map.of(
            "money_journal", List.of("ingested_at"),
            "money_journal_leg", List.of());

    /** One statement, so one snapshot: a row another session commits meanwhile is never read without its legs. */
    private static final String LOAD = """
            SELECT j.journal_seq, j.log_position, j.movement_type, j.cluster_time_us, j.user_id, j.asset_id, j.amount,
                   j.balance_after, j.trade_id, j.market_id, j.price, j.quantity, j.buyer_user_id, j.seller_user_id,
                   j.taker_is_buy, j.request_id_high, j.request_id_low, j.base_asset_id, j.quote_asset_id, j.asset_count,
                   l.leg_no, l.user_id, l.asset_id, l.asset_role, l.balance_after, l.delta
            FROM money_journal j LEFT JOIN money_journal_leg l ON l.journal_seq = j.journal_seq
            WHERE j.journal_seq = ANY (?) ORDER BY j.journal_seq, l.leg_no
            """;

    private static final String COUNT_ROWS =
            "SELECT count(*) FROM money_journal WHERE journal_seq > ? AND journal_seq <= ?";
    /** The first journalSeq after the first parameter, up to the second, that has no row. */
    private static final String FIRST_MISSING = """
            SELECT min(s.seq) FROM (SELECT ?::bigint + 1 AS seq UNION ALL
                SELECT journal_seq + 1 FROM money_journal WHERE journal_seq > ? AND journal_seq < ?) s
            WHERE NOT EXISTS (SELECT FROM money_journal j WHERE j.journal_seq = s.seq)
            """;

    /**
     * The retention mark, only while the first stored journalSeq is right above it (one statement, one snapshot): that
     * is what every delete leaves behind, and a start before its first row is stored. A mark over a history that was emptied and rebuilt, or over rows that came
     * back below it, answers nothing.
     */
    private static final String PRUNED_MARK = """
            SELECT p.through_seq, p.max_before_us FROM money_journal_pruned p
            WHERE p.singleton AND p.through_seq + 1 = COALESCE((SELECT MIN(j.journal_seq) FROM money_journal j),
                                                               (SELECT first_seq FROM money_history_start))
            """;
    /**
     * For each time, in order: the greatest journalSeq of a stored movement from before it, then the retention mark and
     * the first stored journalSeq. One statement, so one snapshot. Record times never fall along the sequence, so the
     * walk down the key ends at the first row that matches. An opening balance has no time and never matches; the
     * movement that caused it does.
     */
    private static final String HIGHEST_BEFORE = """
            SELECT (SELECT j.journal_seq FROM money_journal j WHERE j.cluster_time_us < t.before_us
                    ORDER BY j.journal_seq DESC LIMIT 1),
                   COALESCE(p.through_seq, 0), COALESCE(p.max_before_us, 0),
                   (SELECT MIN(j.journal_seq) FROM money_journal j)
            FROM unnest(?::bigint[]) WITH ORDINALITY AS t(before_us, n)
            LEFT JOIN money_journal_pruned p ON p.singleton ORDER BY t.n
            """;
    /** {@link #highestBefore}: retention deleted what would answer. */
    static final long CANNOT_TELL = -1;

    /** SQLSTATE undefined_table: a schema older than V003 has no retention mark, so nothing was deleted by it. */
    private static final String UNDEFINED_TABLE = "42P01";
    /** SQLSTATE insufficient_privilege: the mark exists and this login may not read it (V003 applied as another role). */
    public static final String INSUFFICIENT_PRIVILEGE = "42501";

    /**
     * What age-based retention deleted: every journalSeq at or below {@code throughSeq} (a run without a hole from the
     * first stored movement), each with a cluster time below {@code maxBeforeUs}, the greatest cutoff of a delete.
     * {@link #NONE} when nothing was deleted.
     */
    public record PrunedMark(long throughSeq, long maxBeforeUs) {
        public static final PrunedMark NONE = new PrunedMark(0, 0);

        /**
         * True when retention deleted the stored rows of {@code r}: its journalSeq is at or below the mark and its
         * cluster time, when it has one (an opening balance has none), is below the greatest cutoff.
         */
        public boolean covers(final MoneyJournalRecord r) {
            return r.journalSeq() >= 1 && r.journalSeq() <= throughSeq
                    && (r.clusterTimeUs() == null || r.clusterTimeUs() < maxBeforeUs);
        }
    }

    /** SQLSTATE unique_violation: a session without the writer lock stored one of the batch's rows meanwhile. */
    private static final String UNIQUE_VIOLATION = "23505";
    /** Attempts of one batch against rows another session stores meanwhile, before the epoch starts again. */
    private static final int PROJECT_ATTEMPTS = 3;
    /**
     * How long a projector waits for the writer lock before it gives up. Longer than PostgreSQL takes to end the
     * session of a writer whose host vanished ({@link WriterSession#open}), so a takeover succeeds within one wait.
     */
    static final long WRITER_WAIT_MS = 30_000;
    private static final long WRITER_RETRY_MS = 500;

    /** Another projector holds the writer lock of this database, so this one must not run. */
    static final class AnotherWriter extends RuntimeException {
        AnotherWriter(final String message) {
            super(message);
        }
    }

    /** A record whose journalSeq is stored with other contents. Nothing of its batch was committed. */
    static final class RowConflict extends Exception {
        final MoneyJournalRecord record;
        final MoneyJournalRecord stored;

        RowConflict(final MoneyJournalRecord record, final MoneyJournalRecord stored) {
            super("journalSeq " + record.journalSeq() + " is stored with other contents");
            this.record = record;
            this.stored = stored;
        }
    }

    /**
     * A market record that does not fit the stored markets, or a settle of a market the database does not know at that
     * point of the journal. Nothing of its batch was committed.
     */
    static final class MarketRefused extends Exception {
        final MoneyJournalRecord record;

        MarketRefused(final MoneyJournalRecord record, final String why) {
            super(why);
            this.record = record;
        }
    }

    private final HikariDataSource dataSource;
    /** Null before the lock is first taken and after its connection failed. */
    private WriterSession writer;
    /** {@link #WRITER_WAIT_MS}; tests shorten it. */
    long writerWaitMs = WRITER_WAIT_MS;
    /** The greatest journalSeq this store knows to be committed: a lower MAX(journal_seq) means rows disappeared. */
    private long committedThrough;
    /** The writer session that found no missing row; every row since then was written by it, in order. */
    private WriterSession completeFor;
    /** Rows counted by one statement, far below the statement timeout however long the history is; tests shorten it. */
    long countChunk = 1_000_000;

    public PostgresMoneyJournalStore(final HikariDataSource dataSource) {
        this.dataSource = dataSource;
    }

    /**
     * The {@link #CANONICAL_DUMP} columns (every column this build writes) the database lacks, as {@code table.column}
     * in dump order; empty when the schema is complete. A missing migration shows here, never as a failed insert.
     */
    public List<String> missingColumns() throws SQLException {
        final java.util.Set<String> present = new java.util.HashSet<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(COLUMNS);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                present.add(rs.getString(1) + "." + rs.getString(2));
            }
        }
        final List<String> missing = new ArrayList<>();
        for (final String table : new java.util.TreeSet<>(CANONICAL_DUMP.keySet())) {
            for (final String column : CANONICAL_DUMP.get(table)) {
                if (!present.contains(table + "." + column)) {
                    missing.add(table + "." + column);
                }
            }
        }
        return missing;
    }

    /**
     * Where this history begins when that is not the first movement: an operator recorded it ({@link MoneyHistoryStart}).
     * {@link #FIRST} otherwise.
     */
    record HistoryStart(long firstSeq, long firstTimeUs) {
        static final HistoryStart FIRST = new HistoryStart(1, 0);
    }

    HistoryStart historyStart() throws SQLException {
        try (Connection conn = dataSource.getConnection(); PreparedStatement ps = conn.prepareStatement(START);
             ResultSet rs = ps.executeQuery()) {
            return rs.next() ? new HistoryStart(rs.getLong(1), rs.getLong(2)) : HistoryStart.FIRST;
        }
    }

    /** The core log position of the newest stored movement; {@link ProjectorState#UNKNOWN} on an empty history. */
    long newestLogPosition() throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(NEWEST_LOG_POSITION); ResultSet rs = ps.executeQuery()) {
            return rs.next() ? rs.getLong(1) : ProjectorState.UNKNOWN;
        }
    }

    /**
     * Whether what the writer's own session commits survives a power loss of the database's server. Asked on that session:
     * the settings can differ by role and database. Throws while this store is not the writer.
     */
    boolean commitsDurably() throws SQLException {
        if (writer == null) {
            throw new SQLException("not the writer of this database");
        }
        try (PreparedStatement ps = writer.connection().prepareStatement(COMMITS_DURABLY);
             ResultSet rs = ps.executeQuery()) {
            return rs.next() && rs.getBoolean(1);
        }
    }

    /**
     * Resume high-water: MAX(journal_seq) already projected; on an empty ledger 0, or the number right below the start an
     * operator recorded.
     */
    public long highWater() throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            return maxSeq(conn);
        }
    }

    /**
     * Become the writer of this database, or stay it: returns once this store's own session holds the writer lock.
     * While another session holds it, tries again for {@link #writerWaitMs}, then throws {@link AnotherWriter}.
     */
    void awaitWriter(final BooleanSupplier stopRequested) throws SQLException {
        if (writer != null && writer.holds()) {
            return;
        }
        releaseWriter();
        final long startNs = System.nanoTime();
        boolean told = false;
        while (true) {
            final String holder = tryWriter();
            if (holder == null) {
                return;
            }
            if (!told) {
                told = true;
                System.err.println("[PROJECTOR] another money projector writes this database: " + holder
                        + "; waiting up to " + writerWaitMs + " ms for it to end, writing nothing");
            }
            if (System.nanoTime() - startNs >= TimeUnit.MILLISECONDS.toNanos(writerWaitMs)) {
                throw new AnotherWriter("another money projector writes this database: " + holder + " still holds the "
                        + "writer lock after " + writerWaitMs + " ms. One projector writes one database; this one "
                        + "wrote nothing while it waited and stops. Stop one of the two, or give this one its own "
                        + "database (PROJECTOR_POSTGRES_URL)");
            }
            if (stopRequested.getAsBoolean()) {
                throw new IllegalStateException("stop requested while waiting for the writer lock");
            }
            try {
                Thread.sleep(WRITER_RETRY_MS);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while waiting for the writer lock", e);
            }
        }
    }

    /** True while this store's session still answers and holds the writer lock. */
    boolean holdsWriter() {
        return writer != null && writer.holds();
    }

    /** Null when this store is the writer now, else who is. */
    private String tryWriter() throws SQLException {
        final WriterSession.Attempt attempt = WriterSession.open(dataSource.getJdbcUrl(), dataSource.getUsername(),
                dataSource.getPassword());
        writer = attempt.session();
        return attempt.holder();
    }

    private void releaseWriter() {
        if (writer != null) {
            writer.close();
            writer = null;
        }
    }

    /** Ends the writer session, which frees the writer lock. The pool is the caller's to close. */
    @Override
    public void close() {
        releaseWriter();
    }

    /** The high-water an epoch resumes from. Rows at or below it that disappear later stop {@link #project}. */
    long resume() throws SQLException {
        committedThrough = highWater();
        return committedThrough;
    }

    /**
     * The first journalSeq at or below {@code through} that has no row although retention did not delete it, zero when
     * every one is there. Counts the table once per writer session: afterwards only this writer adds rows, in order.
     */
    long firstMissing(final long through) throws SQLException {
        if (writer != null && writer == completeFor) {
            return 0;
        }
        try (Connection conn = dataSource.getConnection()) {
            while (true) {
                final long pruned = prunedMark(conn).throughSeq();
                final long missing = firstMissing(conn, pruned, through);
                // retention that deleted meanwhile moved its mark with the rows: count again above it
                if (missing == 0 || prunedMark(conn).throughSeq() == pruned) {
                    if (missing == 0) {
                        completeFor = writer;
                    }
                    return missing;
                }
            }
        }
    }

    private long firstMissing(final Connection conn, final long from, final long through) throws SQLException {
        for (long at = from; at < through; at += countChunk) {
            final long to = Math.min(through, at + countChunk);
            if (query(conn, COUNT_ROWS, at, to) != to - at) {
                return query(conn, FIRST_MISSING, at, at, to);
            }
        }
        return 0;
    }

    private static long query(final Connection conn, final String sql, final long... args) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) {
                ps.setLong(i + 1, args[i]);
            }
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    /** Throws when the database no longer holds what this store knows to be committed; the epoch starts again. */
    void requireCommitted() throws SQLException {
        requireCommitted(highWater());
    }

    private void requireCommitted(final long max) throws SQLException {
        if (max < committedThrough) {
            throw new SQLException("the database holds journalSeq up to " + max + ", below " + committedThrough
                    + " which was committed: rows disappeared (a restore, a failover to a standby that was behind, "
                    + "or a TRUNCATE); nothing written, reading the high-water again");
        }
    }

    /**
     * Project a run of records in journalSeq order in one transaction of the writer session: all headers, then all legs
     * (headers first so the leg foreign key resolves). Either the whole batch commits or it rolls back and the caller
     * retries; the high-water never advances past an uncommitted record.
     *
     * <p>A record that is already stored (a session without the lock wrote it) is compared: equal, it is left as it is;
     * different, the batch rolls back with {@link RowConflict}.
     *
     * <p>A market record puts its market into {@code money_market_asset} and raises the asset count in the same
     * transaction. One that does not fit the stored markets, and a settle of a market that is not stored, roll the batch
     * back with {@link MarketRefused}.
     */
    public void project(final List<MoneyJournalRecord> records) throws SQLException, RowConflict, MarketRefused {
        if (records.isEmpty()) {
            return;
        }
        if (writer == null) {
            final String holder = tryWriter();
            if (holder != null) {
                throw new SQLException("not the writer of this database: " + holder + " is; nothing written");
            }
        }
        for (int attempt = 1; ; attempt++) {
            try {
                projectOnce(writer.connection(), records);
                committedThrough = Math.max(committedThrough, records.get(records.size() - 1).journalSeq());
                return;
            } catch (final SQLException e) {
                if (!UNIQUE_VIOLATION.equals(e.getSQLState()) || attempt == PROJECT_ATTEMPTS || writer == null) {
                    throw e;
                }
                // the row that got in between is committed now: the next attempt reads and compares it
            }
        }
    }

    private void projectOnce(final Connection conn, final List<MoneyJournalRecord> records)
            throws SQLException, RowConflict, MarketRefused {
        boolean committed = false;
        try {
            conn.setAutoCommit(false);
            if (!writer.lockForTransaction()) {
                throw new SQLException("this session no longer holds the writer lock; nothing written");
            }
            final long max = maxSeq(conn);
            requireCommitted(max);
            List<MoneyJournalRecord> fresh = records;
            if (max >= records.get(0).journalSeq()) {
                fresh = withoutStored(conn, records);
            }
            try (PreparedStatement header = conn.prepareStatement(INSERT_HEADER);
                 PreparedStatement leg = conn.prepareStatement(INSERT_LEG)) {
                for (final MoneyJournalRecord r : fresh) {
                    bindHeader(header, r);
                    header.addBatch();
                }
                header.executeBatch();
                for (final MoneyJournalRecord r : fresh) {
                    for (final MoneyJournalRecord.Leg l : r.legs()) {
                        bindLeg(leg, r.journalSeq(), l);
                        leg.addBatch();
                    }
                }
                leg.executeBatch();
            }
            applyMarkets(conn, fresh);
            conn.commit();
            committed = true;
        } finally {
            endTransaction(conn, committed);
        }
    }

    /** A stored market; {@code journalSeq} is null when it came from the settings of the first start. */
    private record StoredMarket(int base, int quote, Long journalSeq) {
    }

    /**
     * Applies the market records of {@code records} in journal order, and checks that every settle names a market that
     * is stored before it. Reads the markets inside the transaction: nothing is remembered between batches.
     */
    private static void applyMarkets(final Connection conn, final List<MoneyJournalRecord> records)
            throws SQLException, MarketRefused {
        Map<Integer, StoredMarket> markets = null;
        for (final MoneyJournalRecord r : records) {
            final boolean added = r.movementType() == MoneyJournalRecord.TYPE_MARKET_ADDED;
            if (!added && r.movementType() != MoneyJournalRecord.TYPE_SETTLE) {
                continue;
            }
            if (markets == null) {
                markets = storedMarkets(conn);
            }
            if (added) {
                addMarket(conn, markets, r);
            } else if (!markets.containsKey(r.marketId())) {
                throw new MarketRefused(r, "a settle of market " + r.marketId() + ", which the database does not know");
            }
        }
    }

    private static Map<Integer, StoredMarket> storedMarkets(final Connection conn) throws SQLException {
        final Map<Integer, StoredMarket> out = new HashMap<>();
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT market_id, base_asset_id, quote_asset_id, journal_seq FROM money_market_asset");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                out.put(rs.getInt(1), new StoredMarket(rs.getInt(2), rs.getInt(3), nullableLong(rs, 4)));
            }
        }
        return out;
    }

    /**
     * Stores the market of {@code r}: the next id after the stored ones. A market that is stored already (the settings
     * of the first start named it, or the history was emptied and is rebuilt) is accepted only with the same assets and
     * from no other journalSeq.
     */
    private static void addMarket(final Connection conn, final Map<Integer, StoredMarket> markets,
                                  final MoneyJournalRecord r) throws SQLException, MarketRefused {
        final int id = r.marketId();
        final int base = r.baseAssetId();
        final int quote = r.quoteAssetId();
        final int assets = r.assetCount();
        final StoredMarket stored = markets.get(id);
        if (assets > ProjectorCatalog.MAX_ASSETS || base < 0 || quote < 0 || base == quote || base >= assets
                || quote >= assets) {
            throw new MarketRefused(r, "a market with base asset " + base + " and quote asset " + quote + " of " + assets
                    + " assets");
        }
        if (stored != null) {
            if (stored.base() != base || stored.quote() != quote
                    || stored.journalSeq() != null && stored.journalSeq() != r.journalSeq()) {
                throw new MarketRefused(r, "market " + id + " is stored as " + stored);
            }
        } else if (id != markets.size() + 1 || id > ProjectorCatalog.MAX_MARKETS) {
            throw new MarketRefused(r, "market " + id + " is not the next one after the " + markets.size() + " stored");
        }
        final int assetsBefore;
        try (PreparedStatement ps = conn.prepareStatement("SELECT asset_count FROM money_catalog");
             ResultSet rs = ps.executeQuery()) {
            if (!rs.next()) {
                throw new MarketRefused(r, "the database holds no catalog identity (money_catalog is empty)");
            }
            assetsBefore = rs.getInt(1);
        }
        if (stored == null && assets < assetsBefore) {
            throw new MarketRefused(r, "the asset count would fall from " + assetsBefore + " to " + assets);
        }
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO money_market_asset "
                + "(market_id, base_asset_id, quote_asset_id, journal_seq) VALUES (?, ?, ?, ?) "
                + "ON CONFLICT (market_id) DO UPDATE SET journal_seq = EXCLUDED.journal_seq")) {
            ps.setInt(1, id);
            ps.setInt(2, base);
            ps.setInt(3, quote);
            ps.setLong(4, r.journalSeq());
            ps.executeUpdate();
        }
        try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE money_catalog SET asset_count = ? WHERE asset_count < ?")) {
            ps.setInt(1, assets);
            ps.setInt(2, assets);
            ps.executeUpdate();
        }
        markets.put(id, new StoredMarket(base, quote, r.journalSeq()));
    }

    /** The records not stored yet; every stored one equals its record, else {@link RowConflict}. */
    private static List<MoneyJournalRecord> withoutStored(final Connection conn, final List<MoneyJournalRecord> records)
            throws SQLException, RowConflict {
        final List<Long> seqs = new ArrayList<>(records.size());
        for (final MoneyJournalRecord r : records) {
            seqs.add(r.journalSeq());
        }
        final Map<Long, MoneyJournalRecord> stored = load(conn, seqs);
        final List<MoneyJournalRecord> fresh = new ArrayList<>();
        for (final MoneyJournalRecord r : records) {
            final MoneyJournalRecord s = stored.get(r.journalSeq());
            if (s == null) {
                fresh.add(r);
            } else if (!r.equals(s)) {
                throw new RowConflict(r, s);
            }
        }
        if (!stored.isEmpty()) {
            System.err.println("[PROJECTOR] journalSeq " + seqs.get(0) + " to " + seqs.get(seqs.size() - 1) + ": "
                    + stored.size() + " already stored by a session without the writer lock, each equal to the journal; "
                    + "find and stop that writer (a projector of an earlier build takes no lock)");
        }
        return fresh;
    }

    /** Leaves the writer connection in autocommit with nothing open; one that cannot get there is given up. */
    private void endTransaction(final Connection conn, final boolean committed) {
        try {
            if (!committed) {
                conn.rollback();
            }
            conn.setAutoCommit(true);
        } catch (final SQLException e) {
            releaseWriter(); // the lock goes with the connection; the next epoch must take it again
        }
    }

    private static long maxSeq(final Connection conn) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(MAX_SEQ); ResultSet rs = ps.executeQuery()) {
            return rs.next() ? rs.getLong(1) : 0L;
        }
    }

    /**
     * The stored records of {@code journalSeqs}, rebuilt from their header and leg rows; a journalSeq with no header
     * row is absent from the answer.
     */
    public Map<Long, MoneyJournalRecord> load(final List<Long> journalSeqs) throws SQLException {
        if (journalSeqs.isEmpty()) {
            return new HashMap<>();
        }
        try (Connection conn = dataSource.getConnection()) {
            return load(conn, journalSeqs);
        }
    }

    private static Map<Long, MoneyJournalRecord> load(final Connection conn, final List<Long> journalSeqs)
            throws SQLException {
        final Map<Long, MoneyJournalRecord> out = new HashMap<>();
        try (PreparedStatement ps = conn.prepareStatement(LOAD)) {
            ps.setArray(1, conn.createArrayOf("bigint", journalSeqs.toArray()));
            try (ResultSet rs = ps.executeQuery()) {
                boolean row = rs.next();
                while (row) {
                    final long seq = rs.getLong(1);
                    final long logPosition = rs.getLong(2);
                    final short movementType = rs.getShort(3);
                    final Long clusterTimeUs = nullableLong(rs, 4);
                    final Long userId = nullableLong(rs, 5);
                    final Integer assetId = nullableInt(rs, 6);
                    final Long amount = nullableLong(rs, 7);
                    final Long balanceAfter = nullableLong(rs, 8);
                    final Long tradeId = nullableLong(rs, 9);
                    final Integer marketId = nullableInt(rs, 10);
                    final Long price = nullableLong(rs, 11);
                    final Long quantity = nullableLong(rs, 12);
                    final Long buyer = nullableLong(rs, 13);
                    final Long seller = nullableLong(rs, 14);
                    final boolean taker = rs.getBoolean(15);
                    final Boolean takerIsBuy = rs.wasNull() ? null : taker;
                    final Long requestIdHigh = nullableLong(rs, 16);
                    final Long requestIdLow = nullableLong(rs, 17);
                    final Integer baseAssetId = nullableInt(rs, 18);
                    final Integer quoteAssetId = nullableInt(rs, 19);
                    final Integer assetCount = nullableInt(rs, 20);
                    final List<MoneyJournalRecord.Leg> legs = new ArrayList<>(4);
                    do {
                        final short legNo = rs.getShort(21);
                        if (!rs.wasNull()) {
                            legs.add(new MoneyJournalRecord.Leg(legNo, rs.getLong(22), nullableInt(rs, 23),
                                    nullableShort(rs, 24), rs.getLong(25), nullableLong(rs, 26)));
                        }
                        row = rs.next();
                    } while (row && rs.getLong(1) == seq);
                    out.put(seq, MoneyJournalRecord.stored(seq, logPosition, movementType, clusterTimeUs, userId,
                            assetId, amount, balanceAfter, tradeId, marketId, price, quantity, buyer, seller, takerIsBuy,
                            requestIdHigh, requestIdLow, baseAssetId, quoteAssetId, assetCount, legs));
                }
            }
        }
        return out;
    }

    /**
     * For each time: the highest journalSeq this database holds, or held before retention deleted it, of a movement
     * recorded before that time; 0 when there is none, {@link #CANNOT_TELL} when retention deleted movements that may be
     * from after it. Throws when the database cannot be read; it never answers from anything but one read.
     */
    long[] highestBefore(final long[] timesUs) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(HIGHEST_BEFORE)) {
            final Long[] times = new Long[timesUs.length];
            for (int i = 0; i < times.length; i++) {
                times[i] = timesUs[i];
            }
            ps.setArray(1, conn.createArrayOf("bigint", times));
            final long[] out = new long[timesUs.length];
            int n = 0;
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    final long stored = rs.getLong(1); // 0 when NULL: no stored movement is from before the time
                    final long through = rs.getLong(2);
                    final boolean markFits = through == 0 || rs.getLong(4) == through + 1;
                    if (!markFits) {
                        out[n] = CANNOT_TELL; // the mark and the rows do not describe one history
                    } else if (stored > 0 || through == 0) {
                        out[n] = stored;
                    } else {
                        out[n] = rs.getLong(3) <= timesUs[n] ? through : CANNOT_TELL;
                    }
                    n++;
                }
            }
            if (n != out.length) {
                throw new SQLException("asked for " + out.length + " times, " + n + " answered");
            }
            return out;
        }
    }

    /**
     * The retention mark as committed now. Read it AFTER {@link #load}: the delete writes the mark in the transaction
     * that removes the rows, so a row that was gone at the load is covered by a mark read later, and a mark read
     * earlier could miss a delete that ran in between. A schema without the mark answers {@link PrunedMark#NONE}; a
     * mark this login may not read throws ({@link #INSUFFICIENT_PRIVILEGE}), which the agent parks on.
     */
    public PrunedMark prunedMark() throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            return prunedMark(conn);
        }
    }

    private static PrunedMark prunedMark(final Connection conn) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(PRUNED_MARK); ResultSet rs = ps.executeQuery()) {
            return rs.next() ? new PrunedMark(rs.getLong(1), rs.getLong(2)) : PrunedMark.NONE;
        } catch (SQLException e) {
            if (UNDEFINED_TABLE.equals(e.getSQLState())) {
                return PrunedMark.NONE;
            }
            throw e;
        }
    }

    /**
     * The canonical dump: per table in name order, its {@link #CANONICAL_DUMP} columns of every row in primary key
     * order, one line per row, tab separated, {@code \N} for NULL. Equal for two projections of one journal.
     */
    public String canonicalDump() throws SQLException {
        final StringBuilder sb = new StringBuilder();
        try (Connection conn = dataSource.getConnection()) {
            for (final String table : new java.util.TreeSet<>(CANONICAL_DUMP.keySet())) {
                final List<String> columns = CANONICAL_DUMP.get(table);
                sb.append("-- ").append(table).append(' ').append(String.join(",", columns)).append('\n');
                try (PreparedStatement ps = conn.prepareStatement("SELECT " + String.join(", ", columns) + " FROM "
                        + table + " ORDER BY " + CANONICAL_ORDER.get(table));
                     ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        for (int i = 1; i <= columns.size(); i++) {
                            final String v = rs.getString(i);
                            sb.append(i > 1 ? "\t" : "").append(v == null ? "\\N" : v);
                        }
                        sb.append('\n');
                    }
                }
            }
        }
        return sb.toString();
    }

    private static void bindHeader(final PreparedStatement ps, final MoneyJournalRecord r)
            throws SQLException {
        ps.setLong(1, r.journalSeq());
        ps.setLong(2, r.logPosition());
        ps.setShort(3, r.movementType());
        setNullableLong(ps, 4, r.clusterTimeUs());
        setNullableLong(ps, 5, r.userId());
        setNullableInt(ps, 6, r.assetId());
        setNullableLong(ps, 7, r.amount());
        setNullableLong(ps, 8, r.balanceAfter());
        setNullableLong(ps, 9, r.tradeId());
        setNullableInt(ps, 10, r.marketId());
        setNullableLong(ps, 11, r.price());
        setNullableLong(ps, 12, r.quantity());
        setNullableLong(ps, 13, r.buyerUserId());
        setNullableLong(ps, 14, r.sellerUserId());
        if (r.takerIsBuy() == null) {
            ps.setNull(15, Types.BOOLEAN);
        } else {
            ps.setBoolean(15, r.takerIsBuy());
        }
        setNullableLong(ps, 16, r.requestIdHigh());
        setNullableLong(ps, 17, r.requestIdLow());
        setNullableInt(ps, 18, r.baseAssetId());
        setNullableInt(ps, 19, r.quoteAssetId());
        setNullableInt(ps, 20, r.assetCount());
    }

    private static Long nullableLong(final ResultSet rs, final int i) throws SQLException {
        final long v = rs.getLong(i);
        return rs.wasNull() ? null : v;
    }

    private static Integer nullableInt(final ResultSet rs, final int i) throws SQLException {
        final int v = rs.getInt(i);
        return rs.wasNull() ? null : v;
    }

    private static Short nullableShort(final ResultSet rs, final int i) throws SQLException {
        final short v = rs.getShort(i);
        return rs.wasNull() ? null : v;
    }

    private static void bindLeg(final PreparedStatement ps, final long journalSeq,
                                final MoneyJournalRecord.Leg l) throws SQLException {
        ps.setLong(1, journalSeq);
        ps.setShort(2, l.legNo());
        ps.setLong(3, l.userId());
        setNullableInt(ps, 4, l.assetId());
        if (l.assetRole() == null) {
            ps.setNull(5, Types.SMALLINT);
        } else {
            ps.setShort(5, l.assetRole());
        }
        ps.setLong(6, l.balanceAfter());
        setNullableLong(ps, 7, l.delta());
    }

    private static void setNullableLong(final PreparedStatement ps, final int idx, final Long v)
            throws SQLException {
        if (v == null) {
            ps.setNull(idx, Types.BIGINT);
        } else {
            ps.setLong(idx, v);
        }
    }

    private static void setNullableInt(final PreparedStatement ps, final int idx, final Integer v)
            throws SQLException {
        if (v == null) {
            ps.setNull(idx, Types.INTEGER);
        } else {
            ps.setInt(idx, v);
        }
    }
}
