// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.openexchange.core.config.IntegerSetting;
import com.openexchange.core.domain.Market;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;

/**
 * The journal genesis a money history belongs to and its markets, in market ID order from 1; asset IDs are dense from 0.
 * Without PROJECTOR_MARKET_ASSETS the markets are the compiled ones ({@link Market#ALL}). Either way both are stored
 * before the first movement and checked at every start, so a projector never continues another journal's history.
 *
 * <p>A market the running core adds later comes from its money journal, not from these settings: the store writes it with
 * the journalSeq of its record ({@code money_market_asset.journal_seq}). So at a start the markets of the settings are the
 * first stored ones, and every stored market after them must carry a journalSeq.
 */
record ProjectorCatalog(long genesisId, int assetCount, List<Pair> pairs) {
    static final int MAX_MARKETS = 64;
    static final int MAX_ASSETS = 64;

    record Pair(int base, int quote) {}

    static ProjectorCatalog fromEnv() {
        return parse(System.getenv("PROJECTOR_CORE_GENESIS_ID"), System.getenv("PROJECTOR_MARKET_ASSETS"));
    }

    static ProjectorCatalog parse(String id, String mapping) {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("PROJECTOR_CORE_GENESIS_ID is required (the genesis of the core money "
                    + "journal this projector follows)");
        }
        final long genesis = IntegerSetting.parseLong("PROJECTOR_CORE_GENESIS_ID", id);
        if (genesis <= 0) {
            throw new IllegalArgumentException("PROJECTOR_CORE_GENESIS_ID must be positive");
        }
        if (mapping == null) {
            mapping = compiledMarkets();
        }
        List<Pair> pairs = new ArrayList<>();
        BitSet assets = new BitSet();
        for (String row : mapping.split(",", -1)) {
            if (!row.matches("[0-9]{1,2}:[0-9]{1,2}") || pairs.size() == 64) {
                throw new IllegalArgumentException("PROJECTOR_MARKET_ASSETS requires 1..64 base:quote pairs");
            }
            int base = Integer.parseInt(row.substring(0, row.indexOf(':')));
            int quote = Integer.parseInt(row.substring(row.indexOf(':') + 1));
            if (base >= 64 || quote >= 64 || base == quote) {
                throw new IllegalArgumentException("PROJECTOR_MARKET_ASSETS requires distinct asset IDs in 0..63");
            }
            assets.set(base);
            assets.set(quote);
            pairs.add(new Pair(base, quote));
        }
        if (assets.cardinality() != assets.length()) {
            throw new IllegalArgumentException("PROJECTOR_MARKET_ASSETS requires dense asset IDs from zero");
        }
        return new ProjectorCatalog(genesis, assets.length(), List.copyOf(pairs));
    }

    private static String compiledMarkets() {
        final StringBuilder sb = new StringBuilder();
        for (int id = 1; id <= Market.ALL.length; id++) {
            final Market m = Market.fromId(id);
            sb.append(id > 1 ? "," : "").append(m.baseAsset().id()).append(':').append(m.quoteAsset().id());
        }
        return sb.toString();
    }

    // A restart is read-only. Never reinterpret even a single historical settle.
    void bind(Connection db) throws SQLException {
        if (!db.getAutoCommit()) {
            throw new SQLException("catalog binding requires a dedicated connection");
        }
        db.setAutoCommit(false);
        try (var sql = db.createStatement()) {
            sql.execute("LOCK TABLE money_catalog, money_market_asset IN SHARE ROW EXCLUSIVE MODE");
            boolean bound;
            int storedAssets = assetCount;
            try (var rs = sql.executeQuery("SELECT genesis_id, asset_count FROM money_catalog")) {
                bound = rs.next();
                if (bound) {
                    storedAssets = rs.getInt(2);
                    if (genesisId != rs.getLong(1)) {
                        throw otherCatalog(rs.getLong(1), storedAssets);
                    }
                }
            }
            if (!bound) {
                sql.execute("LOCK TABLE money_journal IN SHARE ROW EXCLUSIVE MODE");
                try (var rs = sql.executeQuery("SELECT EXISTS (SELECT FROM money_journal) OR "
                        + "EXISTS (SELECT FROM money_journal_pruned_totals) OR "
                        + "NOT EXISTS (SELECT FROM money_journal_pruned WHERE singleton AND through_seq = 0)")) {
                    if (!rs.next() || rs.getBoolean(1)) {
                        throw new ProjectorSchema.Refused("cannot assign a catalog over existing history: it does "
                                + "not say which journal it came from. Point PROJECTOR_POSTGRES_URL at an empty database "
                                + "(the projector rebuilds the history from the journal)");
                    }
                }
                try (var insert = db.prepareStatement("INSERT INTO money_catalog (genesis_id,asset_count) VALUES (?,?)")) {
                    insert.setLong(1, genesisId);
                    insert.setInt(2, assetCount);
                    insert.executeUpdate();
                }
                sql.executeUpdate("DELETE FROM money_market_asset");
                try (var insert = db.prepareStatement(
                        "INSERT INTO money_market_asset (market_id,base_asset_id,quote_asset_id) VALUES (?,?,?)")) {
                    for (int i = 0; i < pairs.size(); i++) {
                        insert.setInt(1, i + 1);
                        insert.setInt(2, pairs.get(i).base());
                        insert.setInt(3, pairs.get(i).quote());
                        insert.addBatch();
                    }
                    insert.executeBatch();
                }
            }
            try (var rs = sql.executeQuery("SELECT market_id, base_asset_id, quote_asset_id, "
                    + "journal_seq IS NOT NULL OR at_history_start "
                    + "FROM money_market_asset ORDER BY market_id")) {
                for (int i = 0; i < pairs.size(); i++) {
                    if (!rs.next() || rs.getInt(1) != i + 1 || rs.getInt(2) != pairs.get(i).base()
                            || rs.getInt(3) != pairs.get(i).quote()) {
                        throw new ProjectorSchema.Refused("market asset mismatch for market " + (i + 1));
                    }
                }
                int market = pairs.size();
                while (rs.next()) {
                    if (!rs.getBoolean(4)) {
                        throw new ProjectorSchema.Refused("extra market in money history: market " + rs.getInt(1)
                                + " is stored, the settings do not name it and neither a journal record nor the start of the "
                                + "history added it");
                    }
                    if (rs.getInt(1) != ++market) {
                        throw new ProjectorSchema.Refused("market " + market + " is missing in money history");
                    }
                }
            }
            boolean listed;
            try (var rs = sql.executeQuery("SELECT EXISTS (SELECT FROM money_market_asset "
                    + "WHERE journal_seq IS NOT NULL OR at_history_start)")) {
                listed = rs.next() && rs.getBoolean(1);
            }
            // only a market added later raises the count above the settings'
            if (listed ? storedAssets < assetCount : storedAssets != assetCount) {
                throw otherCatalog(genesisId, storedAssets);
            }
            db.commit();
        } catch (SQLException | RuntimeException e) {
            db.rollback();
            throw e;
        } finally {
            db.setAutoCommit(true);
        }
    }

    private ProjectorSchema.Refused otherCatalog(final long storedGenesis, final int storedAssets) {
        return new ProjectorSchema.Refused("money history belongs to a different catalog: the database holds genesis "
                + storedGenesis + " with " + storedAssets + " assets, this projector is set to genesis " + genesisId
                + " with " + assetCount);
    }
}
